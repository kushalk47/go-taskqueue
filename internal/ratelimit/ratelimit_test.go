package ratelimit

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestMemoryBucket(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	l := NewMemory(func() time.Time { return now })
	ctx := context.Background()

	if n, _ := l.Take(ctx, "k", 10, 5, 8); n != 5 {
		t.Fatalf("burst grant = %d, want 5", n)
	}
	if n, _ := l.Take(ctx, "k", 10, 5, 1); n != 0 {
		t.Fatalf("empty bucket granted %d", n)
	}
	now = now.Add(300 * time.Millisecond) // +3 tokens
	if n, _ := l.Take(ctx, "k", 10, 5, 10); n != 3 {
		t.Fatalf("refill grant = %d, want 3", n)
	}
	_ = l.Refund(ctx, "k", 5, 100)
	if n, _ := l.Take(ctx, "k", 10, 5, 10); n != 5 {
		t.Fatalf("refund must cap at burst, granted %d", n)
	}
	if n, _ := l.Take(ctx, "other", 10, 5, 2); n != 2 {
		t.Fatalf("keys are independent, granted %d", n)
	}
}

func TestRedisBucket(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = rdb.Close() }()
	l := NewRedis(rdb, "tq:rl:")
	ctx := context.Background()

	n, err := l.Take(ctx, "q", 1000, 5, 8)
	if err != nil || n != 5 {
		t.Fatalf("burst grant = %d err %v, want 5", n, err)
	}
	if err := l.Refund(ctx, "q", 5, 2); err != nil {
		t.Fatal(err)
	}
	if n, _ := l.Take(ctx, "q", 0.001, 5, 10); n < 2 || n > 3 {
		t.Fatalf("after refund of 2 granted %d", n)
	}
	if err := l.Refund(ctx, "never-used", 5, 2); err != nil {
		t.Fatalf("refund on missing key: %v", err)
	}
}
