// Package delayed schedules jobs that become ready in the future. Redis holds
// them in a sorted set keyed by run time; Postgres stays the source of truth,
// so losing Redis only delays jobs until the next reconcile sweep.
package delayed

import (
	"context"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Scheduler is a time-ordered set of job ids.
type Scheduler interface {
	Add(ctx context.Context, id string, at time.Time) error
	// Due returns up to limit ids scheduled at or before now, oldest first.
	// It does not remove them: call Remove after the jobs were promoted, so a
	// crash in between only causes a harmless re-promotion.
	Due(ctx context.Context, now time.Time, limit int) ([]string, error)
	Remove(ctx context.Context, ids ...string) error
}

// Redis implements Scheduler on a sorted set.
type Redis struct {
	rdb *redis.Client
	key string
}

// NewRedis returns a Redis-backed Scheduler storing ids under key.
func NewRedis(rdb *redis.Client, key string) *Redis { return &Redis{rdb: rdb, key: key} }

// Add implements Scheduler.
func (r *Redis) Add(ctx context.Context, id string, at time.Time) error {
	return r.rdb.ZAdd(ctx, r.key, redis.Z{Score: float64(at.UnixMilli()), Member: id}).Err()
}

// Due implements Scheduler.
func (r *Redis) Due(ctx context.Context, now time.Time, limit int) ([]string, error) {
	return r.rdb.ZRangeArgs(ctx, redis.ZRangeArgs{
		Key: r.key, ByScore: true, Start: "-inf", Stop: formatMillis(now), Count: int64(limit),
	}).Result()
}

// Remove implements Scheduler.
func (r *Redis) Remove(ctx context.Context, ids ...string) error {
	if len(ids) == 0 {
		return nil
	}
	members := make([]any, len(ids))
	for i, id := range ids {
		members[i] = id
	}
	return r.rdb.ZRem(ctx, r.key, members...).Err()
}

func formatMillis(t time.Time) string { return strconv.FormatInt(t.UnixMilli(), 10) }

// Memory is an in-memory Scheduler for tests.
type Memory struct {
	mu sync.Mutex
	at map[string]time.Time
}

// NewMemory returns an empty in-memory Scheduler.
func NewMemory() *Memory { return &Memory{at: map[string]time.Time{}} }

// Add implements Scheduler.
func (m *Memory) Add(_ context.Context, id string, at time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.at[id] = at
	return nil
}

// Due implements Scheduler.
func (m *Memory) Due(_ context.Context, now time.Time, limit int) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var ids []string
	for id, t := range m.at {
		if !t.After(now) {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, k int) bool {
		if !m.at[ids[i]].Equal(m.at[ids[k]]) {
			return m.at[ids[i]].Before(m.at[ids[k]])
		}
		return ids[i] < ids[k]
	})
	if len(ids) > limit {
		ids = ids[:limit]
	}
	return ids, nil
}

// Remove implements Scheduler.
func (m *Memory) Remove(_ context.Context, ids ...string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range ids {
		delete(m.at, id)
	}
	return nil
}

// Len reports how many ids are scheduled (tests).
func (m *Memory) Len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.at)
}
