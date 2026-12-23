package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (fn roundTrip) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func response(code int, body string) *http.Response {
	return &http.Response{StatusCode: code, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
}

func receipt(id int, price int64) string {
	return fmt.Sprintf(`{"id":%d,"items":[{"sku":"CAP","qty":1}],"total":%d}`, id, price)
}

func TestWrongTotal(t *testing.T) {
	client := localClient()
	client.Transport = roundTrip(func(req *http.Request) (*http.Response, error) {
		defer req.Body.Close()
		return response(201, receipt(1, 150000)), nil
	})
	got := order(context.Background(), client, "rush-1-1", 129900)
	if got.err == nil || !strings.Contains(got.err.Error(), "total") {
		t.Fatalf("wrong total was not identified: %v", got.err)
	}
}

func TestLocalOnly(t *testing.T) {
	client := localClient()
	if client.Transport.(*http.Transport).Proxy != nil {
		t.Fatal("proxy support must be disabled")
	}
	calls := 0
	client.Transport = roundTrip(func(req *http.Request) (*http.Response, error) {
		calls++
		if req.URL.String() != "http://127.0.0.1:8080/v1/products" {
			t.Fatalf("unexpected URL %s", req.URL)
		}
		r := response(307, "[]")
		r.Header.Set("Location", "/wrong-path")
		return r, nil
	})
	if err := run(context.Background(), client, io.Discard); err == nil || calls != 1 {
		t.Fatalf("redirect should have stopped the run: calls=%d err=%v", calls, err)
	}
}

func TestRush(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		initial, final           int
		replayCode, replayOffset int
		conflict, wantErr        string
	}{
		{"fresh inventory", 10, 0, 200, 0, "out_of_stock", ""},
		{"not fresh", 9, 0, 200, 0, "out_of_stock", "no orders sent"},
		{"wrong conflict", 10, 0, 200, 0, "key_reused", "unexpected 409"},
		{"duplicate created", 10, 0, 201, 0, "out_of_stock", "replay expected"},
		{"different replay ID", 10, 0, 200, 1, "out_of_stock", "replay expected"},
		{"stock mismatch", 10, 1, 200, 0, "out_of_stock", "expected 0 CAP"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Deliberately different from the seed to catch hard-coded prices.
			const price = 86125
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			client := localClient()
			var mu sync.Mutex
			var active, peak, reads, replays int
			orders := make(map[string]int)
			// Block the first wave until all worker slots are occupied.
			gate := make(chan struct{})
			client.Transport = roundTrip(func(req *http.Request) (*http.Response, error) {
				if req.Method == http.MethodGet && req.URL.String() == local+"/v1/products" {
					reads++
					n := tc.initial
					if reads > 1 {
						n = tc.final
					}
					return response(200, fmt.Sprintf(`[{"sku":"CAP","available":%d,"price":%d}]`, n, price)), nil
				}
				if req.Method != http.MethodPost || req.URL.String() != local+"/v1/orders" {
					return nil, fmt.Errorf("unexpected request %s %s", req.Method, req.URL)
				}
				defer req.Body.Close()
				payload, err := io.ReadAll(req.Body)
				key := req.Header.Get("Idempotency-Key")
				if err != nil || string(payload) != basket || !strings.HasPrefix(key, "rush-") ||
					req.Header.Get("Content-Type") != "application/json" {
					return nil, fmt.Errorf("invalid order request")
				}

				mu.Lock()
				active++
				if active > peak {
					peak = active
					if peak == workers {
						close(gate)
					}
				}
				mu.Unlock()
				select {
				case <-gate:
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}

				mu.Lock()
				defer mu.Unlock()
				active--
				if id, seen := orders[key]; seen {
					replays++
					return response(tc.replayCode, receipt(id+tc.replayOffset, price)), nil
				}
				id := len(orders) + 1
				orders[key] = id
				if id <= tc.initial {
					return response(201, receipt(id, price)), nil
				}
				return response(409, fmt.Sprintf(`{"error":%q}`, tc.conflict)), nil
			})

			var out bytes.Buffer
			err := run(ctx, client, &out)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) || strings.Contains(out.String(), "PASS") {
					t.Fatalf("want failure containing %q, got %v\n%s", tc.wantErr, err, out.String())
				}
				if tc.initial != units && len(orders) != 0 {
					t.Fatal("submitted orders against dirty inventory")
				}
				return
			}
			if err != nil || !strings.Contains(out.String(), "PASS") {
				t.Fatalf("run failed: %v\n%s", err, out.String())
			}
			if reads != 2 || replays != 1 || peak != workers || len(orders) != buyers {
				t.Fatalf("reads=%d replays=%d peak=%d buyers=%d", reads, replays, peak, len(orders))
			}
		})
	}
}
