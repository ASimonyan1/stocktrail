// Package receipts stores immutable order snapshots in Redis.
package receipts

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/ASimonyan1/stocktrail/internal/model"
	"github.com/redis/go-redis/v9"
)

type Cache struct {
	client *redis.Client
}

func New(addr string) *Cache {
	return &Cache{redis.NewClient(&redis.Options{
		Addr: addr, MaxRetries: -1,
		DialTimeout: 75 * time.Millisecond, DialerRetries: 1,
		ReadTimeout: 75 * time.Millisecond, WriteTimeout: 75 * time.Millisecond,
		PoolTimeout: 75 * time.Millisecond, ContextTimeoutEnabled: true,
	})}
}

func (c *Cache) Close() error { return c.client.Close() }

func key(id int64) string { return "stocktrail:v1:order:" + strconv.FormatInt(id, 10) }

func (c *Cache) Load(ctx context.Context, id int64) (model.Order, bool, error) {
	raw, err := c.client.Get(ctx, key(id)).Bytes()
	if errors.Is(err, redis.Nil) {
		return model.Order{}, false, nil
	}
	if err != nil {
		return model.Order{}, false, err
	}
	var order model.Order
	if json.Unmarshal(raw, &order) != nil || order.ID != id || len(order.Items) == 0 || order.Total < 1 {
		// Treat invalid entries as misses so a database read can repair them.
		return model.Order{}, false, nil
	}
	return order, true, nil
}

func (c *Cache) Save(ctx context.Context, order model.Order) error {
	data, err := json.Marshal(order)
	if err != nil {
		return err
	}
	return c.client.Set(ctx, key(order.ID), data, 5*time.Minute).Err()
}
