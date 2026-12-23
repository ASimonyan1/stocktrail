package receipts

import (
	"context"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/ASimonyan1/stocktrail/internal/model"
)

func TestReceiptRoundTrip(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set TEST_REDIS_ADDR to test with a disposable Redis instance")
	}
	cache := New(addr)
	defer cache.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := time.Now().UnixNano()
	defer cache.client.Del(ctx, key(id))
	order := model.Order{ID: id, Items: []model.Item{{SKU: "CAP", Qty: 2}}, Total: 259800}
	if _, ok, err := cache.Load(ctx, id); ok || err != nil {
		t.Fatalf("expected a miss, got %v, %v", ok, err)
	}
	if err := cache.Save(ctx, order); err != nil {
		t.Fatal(err)
	}
	got, ok, err := cache.Load(ctx, id)
	if err != nil || !ok || !reflect.DeepEqual(got, order) {
		t.Fatalf("receipt mismatch: %v, %v, %v", got, ok, err)
	}
	ttl, err := cache.client.TTL(ctx, key(id)).Result()
	if err != nil || ttl <= 0 || ttl > 5*time.Minute {
		t.Fatalf("unexpected TTL: %s (%v)", ttl, err)
	}
	for _, bad := range []string{"{", `{"id":42,"items":[{"sku":"CAP","qty":1}],"total":129900}`} {
		if err := cache.client.Set(ctx, key(id), bad, time.Minute).Err(); err != nil {
			t.Fatal(err)
		}
		if _, ok, err := cache.Load(ctx, id); ok || err != nil {
			t.Fatalf("invalid receipt should be a miss, got %v, %v", ok, err)
		}
	}
}
