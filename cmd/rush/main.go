// Command rush checks Stocktrail's single-SKU inventory invariant over HTTP.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

const (
	local   = "http://127.0.0.1:8080"
	buyers  = 40
	units   = 10
	workers = 16
	basket  = `{"items":[{"sku":"CAP","qty":1}]}`
)

func localClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			Proxy:               nil, // Ignore HTTP_PROXY, even in a developer's shell.
			MaxConnsPerHost:     workers,
			MaxIdleConnsPerHost: workers,
			IdleConnTimeout:     10 * time.Second,
		},
		Timeout: 6 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func exchange(client *http.Client, req *http.Request, result any) (int, error) {
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	const limit = 1 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return resp.StatusCode, err
	}
	if len(body) > limit {
		return resp.StatusCode, fmt.Errorf("response exceeds %d bytes", limit)
	}
	if err := json.Unmarshal(body, result); err != nil {
		return resp.StatusCode, fmt.Errorf("%s returned %d: %w", req.URL.Path, resp.StatusCode, err)
	}
	return resp.StatusCode, nil
}

func stock(ctx context.Context, client *http.Client) (int, int64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, local+"/v1/products", nil)
	if err != nil {
		return 0, 0, err
	}
	var products []struct {
		SKU       string `json:"sku"`
		Available *int   `json:"available"`
		Price     int64  `json:"price"`
	}
	code, err := exchange(client, req, &products)
	if err != nil {
		return 0, 0, err
	}
	if code != http.StatusOK {
		return 0, 0, fmt.Errorf("GET products returned %d", code)
	}
	for _, product := range products {
		if product.SKU == "CAP" && product.Available != nil && product.Price > 0 {
			return *product.Available, product.Price, nil
		}
	}
	return 0, 0, fmt.Errorf("CAP inventory or price missing")
}

type result struct {
	key  string
	code int
	id   int64
	err  error
}

func order(ctx context.Context, client *http.Client, key string, price int64) result {
	r := result{key: key}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, local+"/v1/orders", strings.NewReader(basket))
	if err != nil {
		r.err = err
		return r
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	var body struct {
		ID    int64  `json:"id"`
		Error string `json:"error"`
		Total int64  `json:"total"`
		Items []struct {
			SKU string `json:"sku"`
			Qty int    `json:"qty"`
		} `json:"items"`
	}
	r.code, r.err = exchange(client, req, &body)
	if r.err != nil {
		return r
	}
	switch r.code {
	case http.StatusOK, http.StatusCreated:
		r.id = body.ID
		switch {
		case r.id <= 0:
			r.err = fmt.Errorf("missing order ID")
		case len(body.Items) != 1 || body.Items[0].SKU != "CAP" || body.Items[0].Qty != 1:
			r.err = fmt.Errorf("unexpected items in order #%d", r.id)
		case body.Total != price:
			r.err = fmt.Errorf("order #%d total: expected %d, got %d", r.id, price, body.Total)
		}
	case http.StatusConflict:
		if body.Error != "out_of_stock" {
			r.err = fmt.Errorf("unexpected 409 reason %q", body.Error)
		}
	default:
		r.err = fmt.Errorf("POST orders returned %d", r.code)
	}
	return r
}

func race(ctx context.Context, client *http.Client, runID int64, price int64) <-chan result {
	jobs := make(chan string, buyers)
	for i := 1; i <= buyers; i++ {
		jobs <- fmt.Sprintf("rush-%d-%d", runID, i)
	}
	close(jobs)

	// No request leaves until every worker has arrived at the barrier.
	start := make(chan struct{})
	results := make(chan result, buyers)
	var ready, done sync.WaitGroup
	ready.Add(workers)
	done.Add(workers)
	for range workers {
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			for key := range jobs {
				if ctx.Err() != nil {
					return
				}
				results <- order(ctx, client, key, price)
			}
		}()
	}
	ready.Wait()
	close(start)
	go func() {
		done.Wait()
		close(results)
	}()
	return results
}

func run(ctx context.Context, client *http.Client, out io.Writer) error {
	initial, price, err := stock(ctx, client)
	if err != nil {
		return fmt.Errorf("initial inventory: %w", err)
	}
	if initial != units {
		return fmt.Errorf("expected a fresh demo with %d CAP, found %d; no orders sent", units, initial)
	}
	fmt.Fprintf(out, "Stocktrail / CAP    %d buyers · %d units · %d workers\n", buyers, initial, workers)
	start := time.Now()
	var first result
	var created, rejected int
	var failure error
	ids := make(map[int64]bool)
	for r := range race(ctx, client, start.UnixNano(), price) {
		switch {
		case r.err != nil:
			if failure == nil {
				failure = fmt.Errorf("%s: %w", r.key, r.err)
			}
		case r.code == http.StatusCreated:
			if created == 0 {
				first = r
			}
			created++
			ids[r.id] = true
		case r.code == http.StatusConflict:
			rejected++
		}
	}
	fmt.Fprintf(out, "201 Created         %d orders · %d unique IDs\n", created, len(ids))
	fmt.Fprintf(out, "409 Out of stock    %d buyers\n", rejected)
	if err := ctx.Err(); err != nil {
		return err
	}
	if failure != nil {
		return failure
	}
	if created != units || len(ids) != units || rejected != buyers-units {
		return fmt.Errorf("expected %d distinct new orders and %d stock conflicts", units, buyers-units)
	}
	replayed := order(ctx, client, first.key, price)
	if replayed.err != nil {
		return fmt.Errorf("replay: %w", replayed.err)
	}
	if replayed.code != http.StatusOK || replayed.id != first.id {
		return fmt.Errorf("replay expected 200 for #%d, got %d for #%d", first.id, replayed.code, replayed.id)
	}
	fmt.Fprintf(out, "200 Replay          same order #%d\n", replayed.id)
	remaining, _, err := stock(ctx, client)
	if err != nil {
		return fmt.Errorf("final inventory: %w", err)
	}
	if remaining != 0 {
		return fmt.Errorf("expected 0 CAP remaining, got %d", remaining)
	}
	fmt.Fprintf(out, "PASS                0 remaining · %s\n", time.Since(start).Round(time.Millisecond))
	return nil
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	client := localClient()
	err := run(ctx, client, os.Stdout)
	cancel()
	client.CloseIdleConnections()
	if err != nil {
		fmt.Fprintln(os.Stderr, "FAIL", err)
		os.Exit(1)
	}
}
