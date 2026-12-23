package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ASimonyan1/stocktrail/internal/api"
	"github.com/ASimonyan1/stocktrail/internal/postgres"
	"github.com/ASimonyan1/stocktrail/internal/receipts"
	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("DATABASE_URL is required")
	}
	initCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	pool, err := pgxpool.New(initCtx, dsn)
	if err != nil {
		return errors.New("invalid database configuration")
	}
	defer pool.Close()
	store := postgres.New(pool)
	if err := store.Migrate(initCtx); err != nil {
		return fmt.Errorf("initialize store: %w", err)
	}
	cancel()

	var cache api.Cache
	if addr := os.Getenv("REDIS_ADDR"); addr != "" {
		client := receipts.New(addr)
		defer client.Close()
		cache = client
	}
	addr := os.Getenv("ADDR")
	if addr == "" {
		addr = "127.0.0.1:8080"
	}
	gin.SetMode(gin.ReleaseMode)
	srv := &http.Server{
		Addr: addr, Handler: api.New(store, cache),
		ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second,
	}
	result := make(chan error, 1)
	go func() { result <- srv.ListenAndServe() }()
	log.Printf("stocktrail listening on %s", addr)
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		end, done := context.WithTimeout(context.Background(), 6*time.Second)
		defer done()
		return srv.Shutdown(end)
	}
}
