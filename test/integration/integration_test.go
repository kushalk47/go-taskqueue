//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"github.com/kushalk47/go-taskqueue/internal/delayed"
	"github.com/kushalk47/go-taskqueue/internal/job"
	"github.com/kushalk47/go-taskqueue/internal/leader"
	"github.com/kushalk47/go-taskqueue/internal/metrics"
	"github.com/kushalk47/go-taskqueue/internal/migrate"
	"github.com/kushalk47/go-taskqueue/internal/queue"
	"github.com/kushalk47/go-taskqueue/internal/ratelimit"
	"github.com/kushalk47/go-taskqueue/internal/store"
	"github.com/kushalk47/go-taskqueue/internal/store/storetest"
)

func TestPostgresStoreConformance(t *testing.T) {
	storetest.Run(t, func(t *testing.T) store.Store {
		truncate(t)
		return store.NewPostgres(pool)
	})
}

func TestMigrateIsIdempotent(t *testing.T) {
	for i := 0; i < 2; i++ {
		if err := migrate.Up(context.Background(), pool); err != nil {
			t.Fatalf("run %d: %v", i, err)
		}
	}
}

func TestAdvisoryLockLeaderElection(t *testing.T) {
	ctx := context.Background()
	a := &leader.PostgresLocker{Pool: pool, Key: 424242, PingInterval: 50 * time.Millisecond}
	b := &leader.PostgresLocker{Pool: pool, Key: 424242, PingInterval: 50 * time.Millisecond}

	hold, ok, err := a.TryAcquire(ctx)
	if err != nil || !ok {
		t.Fatalf("first acquire ok=%v err=%v", ok, err)
	}
	if _, ok, err := b.TryAcquire(ctx); err != nil || ok {
		t.Fatalf("second instance must not become leader (ok=%v err=%v)", ok, err)
	}
	hold.Release(ctx)
	hold2, ok, err := b.TryAcquire(ctx)
	if err != nil || !ok {
		t.Fatalf("lock not released: ok=%v err=%v", ok, err)
	}
	hold2.Release(ctx)
}

func TestLeaderLostWhenSessionIsKilled(t *testing.T) {
	ctx := context.Background()
	l := &leader.PostgresLocker{Pool: pool, Key: 424243, PingInterval: 50 * time.Millisecond}
	hold, ok, err := l.TryAcquire(ctx)
	if err != nil || !ok {
		t.Fatalf("acquire ok=%v err=%v", ok, err)
	}
	defer hold.Release(ctx)
	if _, err := pool.Exec(ctx, `SELECT pg_terminate_backend(pid) FROM pg_locks
		WHERE locktype = 'advisory' AND objid = 424243 AND granted`); err != nil {
		t.Fatal(err)
	}
	select {
	case <-hold.Lost():
	case <-time.After(5 * time.Second):
		t.Fatal("leader did not notice the lost session")
	}
}

func newService(t *testing.T, cfg queue.Config) (*queue.Service, *redis.Client) {
	t.Helper()
	truncate(t)
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	t.Cleanup(func() { _ = rdb.Close() })
	if err := rdb.FlushAll(context.Background()).Err(); err != nil {
		t.Fatal(err)
	}
	return queue.NewService(cfg, queue.Deps{
		Store: store.NewPostgres(pool), Delayed: delayed.NewRedis(rdb, "tq:delayed"),
		Limiter: ratelimit.NewRedis(rdb, "tq:rl:"), Metrics: metrics.New(prometheus.NewRegistry()),
	}), rdb
}

func TestDelayedJobsThroughRedis(t *testing.T) {
	cfg := queue.DefaultConfig()
	svc, rdb := newService(t, cfg)
	ctx := context.Background()

	j, _, err := svc.Enqueue(ctx, queue.EnqueueRequest{Queue: "q", Type: "t", Delay: 300 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := rdb.ZCard(ctx, "tq:delayed").Result(); n != 1 {
		t.Fatalf("delayed set size = %d", n)
	}
	if n, _ := svc.PromoteDue(ctx, 10); n != 0 {
		t.Fatal("promoted too early")
	}
	time.Sleep(400 * time.Millisecond)
	if n, err := svc.PromoteDue(ctx, 10); err != nil || n != 1 {
		t.Fatalf("promoted %d err %v", n, err)
	}
	got, err := svc.Lease(ctx, queue.LeaseRequest{Queue: "q", Max: 1})
	if err != nil || len(got) != 1 || got[0].ID != j.ID {
		t.Fatalf("lease = %+v err %v", got, err)
	}
}

func TestReconcileAfterRedisLoss(t *testing.T) {
	svc, rdb := newService(t, queue.DefaultConfig())
	ctx := context.Background()
	if _, _, err := svc.Enqueue(ctx, queue.EnqueueRequest{Queue: "q", Type: "t", Delay: 100 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if err := rdb.FlushAll(ctx).Err(); err != nil { // Redis loses its data
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if n, _ := svc.PromoteDue(ctx, 10); n != 0 {
		t.Fatal("redis is empty; nothing to promote from it")
	}
	if n, err := svc.Reconcile(ctx, 0, 10); err != nil || n != 1 {
		t.Fatalf("reconcile promoted %d err %v", n, err)
	}
}

func TestReaperAndRetriesAgainstPostgres(t *testing.T) {
	cfg := queue.DefaultConfig()
	cfg.DefaultMaxAttempts = 2
	cfg.Backoff = job.Backoff{Base: 10 * time.Millisecond, Max: 20 * time.Millisecond}
	svc, _ := newService(t, cfg)
	ctx := context.Background()
	j, _, _ := svc.Enqueue(ctx, queue.EnqueueRequest{Queue: "q", Type: "t"})

	for attempt := 1; attempt <= 2; attempt++ {
		got, err := svc.Lease(ctx, queue.LeaseRequest{Queue: "q", Max: 1, Duration: 50 * time.Millisecond})
		if err != nil || len(got) != 1 || got[0].Attempts != int32(attempt) {
			t.Fatalf("attempt %d: %+v err %v", attempt, got, err)
		}
		time.Sleep(100 * time.Millisecond) // lease expires: the worker "crashed"
		if n, err := svc.ReapExpired(ctx, 10); err != nil || n != 1 {
			t.Fatalf("reaped %d err %v", n, err)
		}
		time.Sleep(50 * time.Millisecond)
		if _, err := svc.PromoteDue(ctx, 10); err != nil {
			t.Fatal(err)
		}
	}
	final, _ := svc.Get(ctx, j.ID)
	if final.Status != job.Dead {
		t.Fatalf("status = %s, want dead", final.Status)
	}
}

func TestIdempotentEnqueueUnderConcurrency(t *testing.T) {
	svc, _ := newService(t, queue.DefaultConfig())
	ctx := context.Background()
	const n = 20
	ids := make(chan string, n)
	for i := 0; i < n; i++ {
		go func() {
			j, _, err := svc.Enqueue(ctx, queue.EnqueueRequest{Queue: "q", Type: "t", IdempotencyKey: "same"})
			if err != nil {
				t.Error(err)
				ids <- ""
				return
			}
			ids <- j.ID
		}()
	}
	first := <-ids
	for i := 1; i < n; i++ {
		if id := <-ids; id != first {
			t.Fatalf("concurrent enqueues created different jobs: %s vs %s", first, id)
		}
	}
	stats, _ := svc.Stats(ctx, "q")
	if stats[0].Pending != 1 {
		t.Fatalf("pending = %d, want 1", stats[0].Pending)
	}
}
