package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/ASimonyan1/stocktrail/internal/model"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Each pool uses its own schema so concurrent clients can commit for real.
func setup(t *testing.T) (context.Context, *Store) {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL to run the PostgreSQL integration tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := pgx.ConnectConfig(ctx, cfg.ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close(context.Background()) })
	schema := fmt.Sprintf("stocktrail_test_%d_%d", admin.PgConn().PID(), time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := admin.Exec(cleanup, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	store := New(pool)
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return ctx, store
}

func checkStock(t *testing.T, ctx context.Context, store *Store, capQty, mugs, tees int) {
	t.Helper()
	products, err := store.Products(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(products) != 3 || products[0].Available != capQty ||
		products[1].Available != mugs || products[2].Available != tees {
		t.Fatalf("unexpected stock: %+v", products)
	}
}

func TestOrderPreservesPriceAndRejectsChangedPayload(t *testing.T) {
	ctx, store := setup(t)
	items := []model.Item{{SKU: "CAP", Qty: 2}, {SKU: "MUG", Qty: 1}}
	order, replayed, err := store.Create(ctx, "key", items)
	if err != nil || replayed || order.Total != 2*129900+79900 || !slices.Equal(order.Items, items) {
		t.Fatalf("create: %+v replayed=%t err=%v", order, replayed, err)
	}
	if _, err := store.pool.Exec(ctx, "UPDATE products SET price = 100 WHERE sku = 'CAP'"); err != nil {
		t.Fatal(err)
	}
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	got, err := store.Get(ctx, order.ID)
	if err != nil || got.Total != order.Total || !slices.Equal(got.Items, items) {
		t.Fatalf("get: %+v err=%v", got, err)
	}
	again, replayed, err := store.Create(ctx, "key", items)
	if err != nil || !replayed || again.ID != order.ID || again.Total != order.Total {
		t.Fatalf("replay: %+v replayed=%t err=%v", again, replayed, err)
	}
	items[1].Qty++
	if _, _, err := store.Create(ctx, "key", items); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("changed quantity: %v", err)
	}
	checkStock(t, ctx, store, 8, 4, 20)
}

func TestFailedBasketDoesNotConsumeKeyOrStock(t *testing.T) {
	ctx, store := setup(t)
	if _, err := store.Get(ctx, 1); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("missing order: %v", err)
	}
	items := []model.Item{{SKU: "CAP", Qty: 1}, {SKU: "UNKNOWN", Qty: 1}}
	if _, _, err := store.Create(ctx, "retry", items); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("missing SKU: %v", err)
	}
	items[1] = model.Item{SKU: "MUG", Qty: 6}
	if _, _, err := store.Create(ctx, "retry", items); !errors.Is(err, model.ErrStock) {
		t.Fatalf("short stock: %v", err)
	}
	checkStock(t, ctx, store, 10, 5, 20)
	items[1].Qty = 5
	if _, replayed, err := store.Create(ctx, "retry", items); err != nil || replayed {
		t.Fatalf("retry: replayed=%t err=%v", replayed, err)
	}
	checkStock(t, ctx, store, 9, 0, 20)
}

func TestTotalOverflowRollsBackWholeBasket(t *testing.T) {
	ctx, store := setup(t)
	if _, err := store.pool.Exec(ctx, "UPDATE products SET price = 9223372036854775807 WHERE sku = 'MUG'"); err != nil {
		t.Fatal(err)
	}
	for _, items := range [][]model.Item{
		{{SKU: "MUG", Qty: 2}},
		{{SKU: "CAP", Qty: 1}, {SKU: "MUG", Qty: 1}},
	} {
		if _, _, err := store.Create(ctx, "large", items); !errors.Is(err, errTotalOverflow) {
			t.Fatalf("overflow for %+v: %v", items, err)
		}
		checkStock(t, ctx, store, 10, 5, 20)
	}
}

func TestLineFailureRollsBackStockAndKey(t *testing.T) {
	ctx, store := setup(t)
	items := []model.Item{{SKU: "CAP", Qty: 1}, {SKU: "TEE", Qty: 3}}
	// Fail while inserting line items, after the stock UPDATE.
	if _, err := store.pool.Exec(ctx, `
        ALTER TABLE order_items ADD CONSTRAINT fail_tee CHECK (sku <> 'TEE')`); err != nil {
		t.Fatal(err)
	}
	_, _, err := store.Create(ctx, "fault", items)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.ConstraintName != "fail_tee" {
		t.Fatalf("expected injected constraint failure, got %v", err)
	}
	checkStock(t, ctx, store, 10, 5, 20)
	if _, err := store.pool.Exec(ctx, "ALTER TABLE order_items DROP CONSTRAINT fail_tee"); err != nil {
		t.Fatal(err)
	}
	if _, replayed, err := store.Create(ctx, "fault", items); err != nil || replayed {
		t.Fatalf("retry: replayed=%t err=%v", replayed, err)
	}
	checkStock(t, ctx, store, 9, 5, 17)
}

type result struct {
	order    model.Order
	replayed bool
	err      error
}

func race(ctx context.Context, store *Store, sameKey bool) []result {
	const clients = 12
	start := make(chan struct{})
	results := make(chan result, clients)
	for i := 0; i < clients; i++ {
		key := "shared"
		if !sameKey {
			key = fmt.Sprintf("buyer-%d", i)
		}
		go func(key string) {
			<-start
			items := []model.Item{{SKU: "CAP", Qty: 1}, {SKU: "MUG", Qty: 1}}
			order, replayed, err := store.Create(ctx, key, items)
			results <- result{order, replayed, err}
		}(key)
	}
	close(start)
	out := make([]result, clients)
	for i := range out {
		out[i] = <-results
	}
	return out
}

func TestConcurrentRetriesDeductOnce(t *testing.T) {
	ctx, store := setup(t)
	results := race(ctx, store, true)
	created := 0
	for _, r := range results {
		if r.err != nil || r.order.ID != results[0].order.ID || r.order.Total != 209800 {
			t.Fatalf("inconsistent retry: %+v", r)
		}
		if !r.replayed {
			created++
		}
	}
	if created != 1 {
		t.Fatalf("created %d orders, want 1", created)
	}
	checkStock(t, ctx, store, 9, 4, 20)
}

func TestConcurrentBuyersRespectScarcestItem(t *testing.T) {
	ctx, store := setup(t)
	sold := 0
	for _, r := range race(ctx, store, false) {
		if r.err == nil && !r.replayed {
			sold++
		} else if !errors.Is(r.err, model.ErrStock) {
			t.Fatalf("unexpected outcome: %+v", r)
		}
	}
	if sold != 5 {
		t.Fatalf("sold %d baskets, want 5", sold)
	}
	checkStock(t, ctx, store, 5, 0, 20)
}
