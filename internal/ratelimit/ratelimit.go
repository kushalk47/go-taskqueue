// Package ratelimit implements a token-bucket limiter shared across server
// instances through Redis, with an in-memory twin for tests.
package ratelimit

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Limiter hands out tokens from a bucket that refills at rate tokens/second up
// to burst.
type Limiter interface {
	// Take grants up to n tokens and returns how many were granted.
	Take(ctx context.Context, key string, rate float64, burst, n int) (int, error)
	// Refund returns unused tokens (never exceeding burst).
	Refund(ctx context.Context, key string, burst, n int) error
}

const takeScript = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local want = tonumber(ARGV[3])
local d = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(d[1])
local ts = tonumber(d[2])
if tokens == nil then tokens = burst; ts = now end
tokens = math.min(burst, tokens + math.max(0, now - ts) / 1000 * rate)
local granted = math.min(want, math.floor(tokens))
tokens = tokens - granted
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', now)
redis.call('PEXPIRE', KEYS[1], math.ceil(burst / rate * 1000) * 2 + 1000)
return granted
`

const refundScript = `
local burst = tonumber(ARGV[1])
local n = tonumber(ARGV[2])
local tokens = tonumber(redis.call('HGET', KEYS[1], 'tokens'))
if tokens == nil then return 0 end
redis.call('HSET', KEYS[1], 'tokens', tostring(math.min(burst, tokens + n)))
return 1
`

// Redis is a Limiter whose state lives in Redis; the clock is Redis' own, so
// instances with skewed clocks still agree.
type Redis struct {
	rdb    *redis.Client
	prefix string
	take   *redis.Script
	refund *redis.Script
}

// NewRedis returns a Redis-backed Limiter.
func NewRedis(rdb *redis.Client, prefix string) *Redis {
	return &Redis{rdb: rdb, prefix: prefix, take: redis.NewScript(takeScript), refund: redis.NewScript(refundScript)}
}

// Take implements Limiter.
func (r *Redis) Take(ctx context.Context, key string, rate float64, burst, n int) (int, error) {
	return r.take.Run(ctx, r.rdb, []string{r.prefix + key}, rate, burst, n).Int()
}

// Refund implements Limiter.
func (r *Redis) Refund(ctx context.Context, key string, burst, n int) error {
	return r.refund.Run(ctx, r.rdb, []string{r.prefix + key}, burst, n).Err()
}

// Memory is an in-process Limiter.
type Memory struct {
	mu      sync.Mutex
	now     func() time.Time
	buckets map[string]*bucket
}

type bucket struct {
	tokens float64
	at     time.Time
}

// NewMemory returns an in-memory Limiter. now may be nil.
func NewMemory(now func() time.Time) *Memory {
	if now == nil {
		now = time.Now
	}
	return &Memory{now: now, buckets: map[string]*bucket{}}
}

// Take implements Limiter.
func (m *Memory) Take(_ context.Context, key string, rate float64, burst, n int) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	b := m.buckets[key]
	if b == nil {
		b = &bucket{tokens: float64(burst), at: now}
		m.buckets[key] = b
	}
	b.tokens = math.Min(float64(burst), b.tokens+now.Sub(b.at).Seconds()*rate)
	b.at = now
	granted := int(math.Min(float64(n), math.Floor(b.tokens)))
	b.tokens -= float64(granted)
	return granted, nil
}

// Refund implements Limiter.
func (m *Memory) Refund(_ context.Context, key string, burst, n int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if b := m.buckets[key]; b != nil {
		b.tokens = math.Min(float64(burst), b.tokens+float64(n))
	}
	return nil
}
