package delayed

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func suites(t *testing.T) map[string]Scheduler {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return map[string]Scheduler{"memory": NewMemory(), "redis": NewRedis(rdb, "tq:test")}
}

func TestSchedulers(t *testing.T) {
	ctx := context.Background()
	base := time.Unix(1_800_000_000, 0)
	for name, s := range suites(t) {
		t.Run(name, func(t *testing.T) {
			_ = s.Add(ctx, "late", base.Add(time.Hour))
			_ = s.Add(ctx, "b", base.Add(2*time.Second))
			_ = s.Add(ctx, "a", base.Add(time.Second))

			if ids, _ := s.Due(ctx, base, 10); len(ids) != 0 {
				t.Fatalf("nothing due yet, got %v", ids)
			}
			ids, err := s.Due(ctx, base.Add(5*time.Second), 10)
			if err != nil || len(ids) != 2 || ids[0] != "a" || ids[1] != "b" {
				t.Fatalf("due = %v err %v, want [a b] oldest first", ids, err)
			}
			if ids, _ := s.Due(ctx, base.Add(5*time.Second), 1); len(ids) != 1 {
				t.Fatalf("limit ignored: %v", ids)
			}
			// Due does not remove.
			if ids, _ := s.Due(ctx, base.Add(5*time.Second), 10); len(ids) != 2 {
				t.Fatal("Due must not consume ids")
			}
			if err := s.Remove(ctx, "a", "b"); err != nil {
				t.Fatal(err)
			}
			if ids, _ := s.Due(ctx, base.Add(5*time.Second), 10); len(ids) != 0 {
				t.Fatalf("after remove: %v", ids)
			}
			if err := s.Remove(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}
