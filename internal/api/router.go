// Package api exposes the order and stock HTTP endpoints.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ASimonyan1/stocktrail/internal/model"
	"github.com/gin-gonic/gin"
)

type Store interface {
	Products(context.Context) ([]model.Product, error)
	Create(context.Context, string, []model.Item) (model.Order, bool, error)
	Get(context.Context, int64) (model.Order, error)
}

type Cache interface {
	Load(context.Context, int64) (model.Order, bool, error)
	Save(context.Context, model.Order) error
}

type server struct {
	store Store
	cache Cache
}

func New(store Store, cache Cache) *gin.Engine {
	s := server{store, cache}
	r := gin.New()
	r.Use(gin.Recovery())
	r.SetTrustedProxies(nil)
	r.GET("/healthz", func(c *gin.Context) { c.Status(http.StatusNoContent) })
	r.GET("/v1/products", s.products)
	r.POST("/v1/orders", s.create)
	r.GET("/v1/orders/:id", s.get)
	return r
}

var (
	keyPattern = regexp.MustCompile(`^[a-zA-Z0-9._:-]{1,128}$`)
	skuPattern = regexp.MustCompile(`^[A-Z0-9_-]{1,32}$`)
)

func parseItems(c *gin.Context) ([]model.Item, bool) {
	var payload struct {
		Items []model.Item `json:"items"`
	}
	reader := http.MaxBytesReader(c.Writer, c.Request.Body, 16<<10)
	d := json.NewDecoder(reader)
	d.DisallowUnknownFields()
	if d.Decode(&payload) != nil || d.Decode(new(any)) != io.EOF {
		return nil, false
	}
	items := payload.Items
	if len(items) == 0 || len(items) > 50 {
		return nil, false
	}
	slices.SortFunc(items, func(a, b model.Item) int { return strings.Compare(a.SKU, b.SKU) })
	for i, item := range items {
		if !skuPattern.MatchString(item.SKU) || item.Qty < 1 || item.Qty > 10000 ||
			(i > 0 && items[i-1].SKU == item.SKU) {
			return nil, false
		}
	}
	return items, true
}

func (s server) create(c *gin.Context) {
	keys := c.Request.Header.Values("Idempotency-Key")
	if len(keys) != 1 || !keyPattern.MatchString(keys[0]) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid_key"})
		return
	}
	if c.ContentType() != "application/json" {
		c.JSON(http.StatusUnsupportedMediaType, gin.H{"error": "expected_json"})
		return
	}
	items, ok := parseItems(c)
	if !ok {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid_items"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 4*time.Second)
	defer cancel()
	order, replayed, err := s.store.Create(ctx, keys[0], items)
	if err != nil {
		fail(c, err)
		return
	}
	if replayed {
		c.JSON(http.StatusOK, order)
		return
	}
	c.JSON(http.StatusCreated, order)
}

func (s server) products(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 4*time.Second)
	defer cancel()
	products, err := s.store.Products(ctx)
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, products)
}

func (s server) get(c *gin.Context) {
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil || id < 1 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid_id"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 4*time.Second)
	defer cancel()

	// Only immutable receipts are cached. Never consult Redis for availability.
	c.Header("X-Cache", "BYPASS")
	populate := false
	if s.cache != nil {
		short, done := context.WithTimeout(ctx, 100*time.Millisecond)
		order, ok, err := s.cache.Load(short, id)
		done()
		if err == nil && ok {
			c.Header("X-Cache", "HIT")
			c.JSON(http.StatusOK, order)
			return
		}
		populate = err == nil
	}
	order, err := s.store.Get(ctx, id)
	if err != nil {
		fail(c, err)
		return
	}
	if populate {
		short, done := context.WithTimeout(ctx, 100*time.Millisecond)
		if s.cache.Save(short, order) == nil {
			c.Header("X-Cache", "MISS")
		}
		done()
	}
	c.JSON(http.StatusOK, order)
}

func fail(c *gin.Context, err error) {
	status, code := http.StatusServiceUnavailable, "unavailable"
	switch {
	case errors.Is(err, model.ErrConflict):
		status, code = http.StatusConflict, "key_conflict"
	case errors.Is(err, model.ErrStock):
		status, code = http.StatusConflict, "out_of_stock"
	case errors.Is(err, model.ErrNotFound):
		status, code = http.StatusNotFound, "not_found"
	case errors.Is(err, context.DeadlineExceeded):
		status, code = http.StatusGatewayTimeout, "timeout"
	}
	c.JSON(status, gin.H{"error": code})
}
