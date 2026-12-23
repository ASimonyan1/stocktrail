package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/ASimonyan1/stocktrail/internal/api"
	"github.com/ASimonyan1/stocktrail/internal/model"
)

const single = `{"items":[{"sku":"CAP","qty":1}]}`

func receipt() model.Order {
	return model.Order{ID: 42, Items: []model.Item{{SKU: "CAP", Qty: 1}}, Total: 129900}
}

// Keep exactly one receipt. A retry succeeds only when the handler passes
// the same key and the same canonical lines to the storage boundary.
type fakeStore struct {
	key            string
	items          []model.Item
	err            error
	creates, reads int
}

func (s *fakeStore) Create(_ context.Context, key string, lines []model.Item) (model.Order, bool, error) {
	s.creates++
	if s.err != nil {
		return model.Order{}, false, s.err
	}
	replayed := s.items != nil
	if replayed && (s.key != key || !slices.Equal(s.items, lines)) {
		return model.Order{}, false, model.ErrConflict
	}
	s.key, s.items = key, slices.Clone(lines)
	return model.Order{ID: 42, Items: s.items, Total: 289700}, replayed, nil
}

func (s *fakeStore) Get(_ context.Context, id int64) (model.Order, error) {
	s.reads++
	if id != receipt().ID {
		return model.Order{}, model.ErrNotFound
	}
	return receipt(), s.err
}

func (s *fakeStore) Products(context.Context) ([]model.Product, error) {
	return []model.Product{{SKU: "CAP", Available: 10, Price: 129900}}, s.err
}

type fakeCache struct {
	stored           *model.Order
	loadErr, saveErr error
	loads, saves     int
}

func (c *fakeCache) Load(_ context.Context, id int64) (model.Order, bool, error) {
	c.loads++
	if c.loadErr != nil {
		return model.Order{}, false, c.loadErr
	}
	if c.stored != nil && c.stored.ID == id {
		return *c.stored, true, nil
	}
	return model.Order{}, false, nil
}

func (c *fakeCache) Save(_ context.Context, value model.Order) error {
	c.saves++
	if c.saveErr == nil {
		c.stored = &value
	}
	return c.saveErr
}

func post(h http.Handler, body, contentType string, keys ...string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/orders", strings.NewReader(body))
	req.Header.Set("Content-Type", contentType)
	for _, key := range keys {
		req.Header.Add("Idempotency-Key", key)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func get(h http.Handler, path string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

func checkError(t *testing.T, rec *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	var body map[string]string
	if rec.Code != status || json.Unmarshal(rec.Body.Bytes(), &body) != nil ||
		len(body) != 1 || body["error"] != code {
		t.Fatalf("want %d %q, got %d %s", status, code, rec.Code, rec.Body)
	}
}

func checkOrder(t *testing.T, rec *httptest.ResponseRecorder, status int, want model.Order) {
	t.Helper()
	var got model.Order
	if rec.Code != status || json.Unmarshal(rec.Body.Bytes(), &got) != nil ||
		got.ID != want.ID || got.Total != want.Total || !slices.Equal(got.Items, want.Items) {
		t.Fatalf("want %d %+v, got %d %s", status, want, rec.Code, rec.Body)
	}
}

func TestCanonicalReplay(t *testing.T) {
	store, cache := &fakeStore{}, &fakeCache{}
	h := api.New(store, cache)
	const key = "shop:WEB.sale_2-7"
	const ct = "application/json; charset=utf-8"
	want := model.Order{ID: 42, Total: 289700, Items: []model.Item{
		{SKU: "CAP", Qty: 1}, {SKU: "MUG", Qty: 2},
	}}
	first := post(h, `{"items":[{"sku":"MUG","qty":2},{"sku":"CAP","qty":1}]}`, ct, key)
	checkOrder(t, first, 201, want)
	if store.key != key || !slices.Equal(store.items, want.Items) {
		t.Fatalf("storage received %q %+v", store.key, store.items)
	}
	replay := post(h, `{"items":[{"qty":1,"sku":"CAP"},{"sku":"MUG","qty":2}]}`, ct, key)
	checkOrder(t, replay, 200, want)
	checkError(t, post(h, single, ct, key), 409, "key_conflict")
	if store.creates != 3 || cache.loads != 0 || cache.saves != 0 {
		t.Fatal("POST must pass every request through storage, not the receipt cache")
	}
}

func TestRejectBeforeStorage(t *testing.T) {
	store := &fakeStore{}
	h := api.New(store, nil)
	const ct = "application/json"
	for _, keys := range [][]string{nil, {""}, {"a", "a"}, {"with space"}, {strings.Repeat("x", 129)}} {
		checkError(t, post(h, single, ct, keys...), 400, "invalid_key")
	}
	checkError(t, post(h, single, "text/plain", "key"), 415, "expected_json")
	var lines []string
	for i := range 51 {
		lines = append(lines, fmt.Sprintf(`{"sku":"A%d","qty":1}`, i))
	}
	for name, payload := range map[string]string{
		"empty":                   `{"items":[]}`,
		"missing":                 `{}`,
		"truncated":               `{"items":[`,
		"unknown field":           `{"items":[{"sku":"CAP","qty":1,"price":1}]}`,
		"trailing value":          single + " null",
		"oversize":                single + strings.Repeat(" ", 16<<10),
		"too many lines":          `{"items":[` + strings.Join(lines, ",") + `]}`,
		"duplicate after sorting": `{"items":[{"sku":"MUG","qty":1},{"sku":"CAP","qty":1},{"sku":"MUG","qty":2}]}`,
		"zero":                    `{"items":[{"sku":"CAP","qty":0}]}`,
		"negative":                `{"items":[{"sku":"CAP","qty":-1}]}`,
		"fractional":              `{"items":[{"sku":"CAP","qty":1.5}]}`,
		"over limit":              `{"items":[{"sku":"CAP","qty":10001}]}`,
		"lowercase":               `{"items":[{"sku":"cap","qty":1}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			checkError(t, post(h, payload, ct, "key"), 400, "invalid_items")
		})
	}
	if store.creates != 0 {
		t.Fatalf("%d invalid requests reached storage", store.creates)
	}
}

func TestStorageErrors(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{model.ErrConflict, 409, "key_conflict"},
		{model.ErrStock, 409, "out_of_stock"},
		{model.ErrNotFound, 404, "not_found"},
		{context.DeadlineExceeded, 504, "timeout"},
		{errors.New("internal database details"), 503, "unavailable"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			store := &fakeStore{err: fmt.Errorf("query: %w", tc.err)}
			checkError(t, post(api.New(store, nil), single, "application/json", "key"), tc.status, tc.code)
		})
	}
}

func TestReadThroughCache(t *testing.T) {
	store, cache := &fakeStore{}, &fakeCache{}
	h := api.New(store, cache)
	for _, want := range []string{"MISS", "HIT"} {
		rec := get(h, "/v1/orders/42")
		checkOrder(t, rec, 200, receipt())
		if got := rec.Header().Get("X-Cache"); got != want {
			t.Fatalf("want %s, got %s", want, got)
		}
	}
	if store.reads != 1 || cache.loads != 2 || cache.saves != 1 {
		t.Fatalf("DB reads=%d loads=%d saves=%d", store.reads, cache.loads, cache.saves)
	}
}

func TestCacheFailureDoesNotHideReceipt(t *testing.T) {
	down := errors.New("offline")
	for _, tc := range []struct {
		name  string
		cache *fakeCache
		saves int
	}{
		{"disabled", nil, 0},
		{"load failed", &fakeCache{loadErr: down}, 0},
		{"save failed", &fakeCache{saveErr: down}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeStore{}
			var cache api.Cache
			if tc.cache != nil {
				cache = tc.cache
			}
			rec := get(api.New(store, cache), "/v1/orders/42")
			checkOrder(t, rec, 200, receipt())
			if rec.Header().Get("X-Cache") != "BYPASS" || store.reads != 1 {
				t.Fatal("expected a direct database read")
			}
			if tc.cache != nil && (tc.cache.loads != 1 || tc.cache.saves != tc.saves) {
				t.Fatalf("unexpected cache calls: %+v", tc.cache)
			}
		})
	}
}

func TestInvalidIDsAndMissingOrdersAreNotCached(t *testing.T) {
	store, cache := &fakeStore{}, &fakeCache{}
	h := api.New(store, cache)
	for _, id := range []string{"-1", "0", "missing", "9223372036854775808"} {
		checkError(t, get(h, "/v1/orders/"+id), 400, "invalid_id")
	}
	checkError(t, get(h, "/v1/orders/41"), 404, "not_found")
	if store.reads != 1 || cache.loads != 1 || cache.saves != 0 {
		t.Fatalf("DB reads=%d loads=%d saves=%d", store.reads, cache.loads, cache.saves)
	}
}

func TestProductsBypassCache(t *testing.T) {
	cache := &fakeCache{}
	rec := get(api.New(&fakeStore{}, cache), "/v1/products")
	var products []model.Product
	want := model.Product{SKU: "CAP", Available: 10, Price: 129900}
	if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &products) != nil || len(products) != 1 || products[0] != want {
		t.Fatalf("products: %d %s", rec.Code, rec.Body)
	}
	if cache.loads != 0 || cache.saves != 0 || rec.Header().Get("X-Cache") != "" {
		t.Fatal("inventory used the receipt cache")
	}
}
