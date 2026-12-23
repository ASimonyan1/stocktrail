package postgres

import (
	"context"
	_ "embed"
	"errors"
	"math"
	"slices"

	"github.com/ASimonyan1/stocktrail/internal/model"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schema string

var errTotalOverflow = errors.New("order total exceeds int64 kopecks")

type Store struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

func (s *Store) Migrate(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, schema)
	return err
}

func (s *Store) Products(ctx context.Context) ([]model.Product, error) {
	rows, err := s.pool.Query(ctx, "SELECT sku, available, price FROM products ORDER BY sku")
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[model.Product])
}

// Create accepts a validated list of items, sorted by SKU with no duplicates.
func (s *Store) Create(ctx context.Context, key string, items []model.Item) (model.Order, bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return model.Order{}, false, err
	}
	defer tx.Rollback(ctx)

	// A competing insert waits for the winner to commit or roll back. After a
	// commit the following statement gets a fresh READ COMMITTED snapshot.
	var id int64
	err = tx.QueryRow(ctx, `
        INSERT INTO orders (request_key) VALUES ($1)
        ON CONFLICT (request_key) DO NOTHING RETURNING id`, key).Scan(&id)
	replayed := errors.Is(err, pgx.ErrNoRows)
	if replayed {
		err = tx.QueryRow(ctx, "SELECT id FROM orders WHERE request_key = $1", key).Scan(&id)
	} else if err == nil {
		err = reserve(ctx, tx, id, items)
	}
	if err != nil {
		return model.Order{}, false, err
	}

	order, err := readOrder(ctx, tx, id)
	if err != nil {
		return model.Order{}, false, err
	}
	// Compare canonical lines directly. Price changes never affect retries.
	if replayed && !slices.Equal(items, order.Items) {
		return model.Order{}, false, model.ErrConflict
	}
	if err := tx.Commit(ctx); err != nil {
		return model.Order{}, false, err
	}
	return order, replayed, nil
}

func reserve(ctx context.Context, tx pgx.Tx, id int64, items []model.Item) error {
	skus := make([]string, len(items))
	for i, item := range items {
		skus[i] = item.SKU
	}
	// Lock overlapping baskets in one order before touching any balances.
	rows, err := tx.Query(ctx, `
        SELECT sku, available, price FROM products
        WHERE sku = ANY($1::text[]) ORDER BY sku FOR UPDATE`, skus)
	if err != nil {
		return err
	}
	products, err := pgx.CollectRows(rows, pgx.RowToStructByPos[model.Product])
	if err != nil {
		return err
	}
	if len(products) != len(items) {
		return model.ErrNotFound
	}
	quantities := make([]int32, len(items))
	for i, item := range items {
		if products[i].Available < item.Qty {
			return model.ErrStock
		}
		quantities[i] = int32(item.Qty)
	}

	// Snapshot the unit price alongside the actual stock deduction.
	_, err = tx.Exec(ctx, `
        WITH sold AS (
            UPDATE products AS p SET available = p.available - line.qty
            FROM unnest($1::text[], $2::integer[]) AS line(sku, qty)
            WHERE p.sku = line.sku
            RETURNING p.sku, line.qty, p.price
        )
        INSERT INTO order_items (order_id, sku, qty, unit_price)
        SELECT $3, sku, qty, price FROM sold`, skus, quantities, id)
	return err
}

type querier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func (s *Store) Get(ctx context.Context, id int64) (model.Order, error) {
	return readOrder(ctx, s.pool, id)
}

func readOrder(ctx context.Context, db querier, id int64) (model.Order, error) {
	rows, err := db.Query(ctx, `
        SELECT i.sku, i.qty, i.unit_price
        FROM orders AS o JOIN order_items AS i ON i.order_id = o.id
        WHERE o.id = $1 ORDER BY i.sku`, id)
	if err != nil {
		return model.Order{}, err
	}
	defer rows.Close()
	order := model.Order{ID: id}
	for rows.Next() {
		var item model.Item
		var price int64
		if err := rows.Scan(&item.SKU, &item.Qty, &price); err != nil {
			return model.Order{}, err
		}
		// Unit prices and quantities are positive by constraint. Check before
		// both multiplication and addition, including the last line of a basket.
		if int64(item.Qty) > (math.MaxInt64-order.Total)/price {
			return model.Order{}, errTotalOverflow
		}
		order.Items = append(order.Items, item)
		order.Total += int64(item.Qty) * price
	}
	if err := rows.Err(); err != nil {
		return model.Order{}, err
	}
	if len(order.Items) == 0 {
		return model.Order{}, model.ErrNotFound
	}
	return order, nil
}
