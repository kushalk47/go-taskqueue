package config

import (
	"testing"
	"time"
)

func TestFromEnvDefaultsAndOverrides(t *testing.T) {
	t.Setenv("TQ_DATABASE_URL", "postgres://x")
	t.Setenv("TQ_REDIS_URL", "redis://y")
	t.Setenv("TQ_MAX_ATTEMPTS", "7")
	t.Setenv("TQ_BACKOFF_BASE", "250ms")
	t.Setenv("TQ_QUEUE_RATES", "emails=50, reports=2.5")
	c, err := FromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if c.Queue.DefaultMaxAttempts != 7 || c.Queue.Backoff.Base != 250*time.Millisecond {
		t.Errorf("overrides not applied: %+v", c.Queue)
	}
	if c.Queue.Rate.PerQueue["emails"] != 50 || c.Queue.Rate.PerQueue["reports"] != 2.5 {
		t.Errorf("queue rates = %v", c.Queue.Rate.PerQueue)
	}
	if c.GRPCAddr != ":50051" || c.Queue.DefaultLease != 30*time.Second {
		t.Errorf("defaults wrong: %+v", c)
	}
}

func TestFromEnvValidation(t *testing.T) {
	t.Setenv("TQ_DATABASE_URL", "")
	t.Setenv("TQ_REDIS_URL", "")
	if _, err := FromEnv(); err == nil {
		t.Error("missing database/redis URLs must be an error")
	}
	t.Setenv("TQ_STORAGE", "memory")
	t.Setenv("TQ_BACKOFF_BASE", "not-a-duration")
	t.Setenv("TQ_QUEUE_RATES", "broken")
	if _, err := FromEnv(); err == nil {
		t.Error("bad duration and bad rate entry must be errors")
	}
}
