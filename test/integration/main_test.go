//go:build integration

// Package integration runs the queue against real Postgres and Redis.
//
// By default it starts both with testcontainers-go (needs Docker; this is what
// CI does). To use servers you already run, set TQ_TEST_DATABASE_URL and
// TQ_TEST_REDIS_ADDR.
package integration

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/kushalk47/go-taskqueue/internal/migrate"
)

var (
	pool      *pgxpool.Pool
	redisAddr string
	pgURL     string
)

func TestMain(m *testing.M) { os.Exit(run(m)) }

func run(m *testing.M) int {
	ctx := context.Background()
	pgURL = os.Getenv("TQ_TEST_DATABASE_URL")
	redisAddr = os.Getenv("TQ_TEST_REDIS_ADDR")

	if pgURL == "" {
		c, err := tcpostgres.Run(ctx, "postgres:16-alpine",
			tcpostgres.WithDatabase("taskqueue"), tcpostgres.WithUsername("tq"), tcpostgres.WithPassword("tq"),
			testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).WithStartupTimeout(60*time.Second)))
		if err != nil {
			fmt.Fprintln(os.Stderr, "start postgres:", err)
			return 1
		}
		defer func() { _ = testcontainers.TerminateContainer(c) }()
		if pgURL, err = c.ConnectionString(ctx, "sslmode=disable"); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
	}
	if redisAddr == "" {
		c, err := tcredis.Run(ctx, "redis:7-alpine")
		if err != nil {
			fmt.Fprintln(os.Stderr, "start redis:", err)
			return 1
		}
		defer func() { _ = testcontainers.TerminateContainer(c) }()
		uri, err := c.ConnectionString(ctx)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		redisAddr = uri[len("redis://"):]
	}

	var err error
	if pool, err = pgxpool.New(ctx, pgURL); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer pool.Close()
	if err := migrate.Up(ctx, pool); err != nil {
		fmt.Fprintln(os.Stderr, "migrate:", err)
		return 1
	}
	return m.Run()
}

func truncate(t *testing.T) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `TRUNCATE jobs`); err != nil {
		t.Fatal(err)
	}
}
