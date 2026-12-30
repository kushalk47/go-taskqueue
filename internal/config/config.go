// Package config reads the server configuration from TQ_* environment variables.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/kushalk47/go-taskqueue/internal/job"
	"github.com/kushalk47/go-taskqueue/internal/queue"
)

// Config is the full server configuration.
type Config struct {
	GRPCAddr    string
	HTTPAddr    string
	DatabaseURL string
	RedisURL    string
	// Memory runs everything in-process (no Postgres/Redis): local demos only.
	Memory          bool
	LogLevel        string
	Queue           queue.Config
	Maintenance     queue.MaintenanceConfig
	LeaderKey       int64
	ShutdownTimeout time.Duration
}

// FromEnv loads the configuration, applying defaults.
func FromEnv() (Config, error) {
	var errs []string
	c := Config{
		GRPCAddr:        str("TQ_GRPC_ADDR", ":50051"),
		HTTPAddr:        str("TQ_HTTP_ADDR", ":9090"),
		DatabaseURL:     os.Getenv("TQ_DATABASE_URL"),
		RedisURL:        os.Getenv("TQ_REDIS_URL"),
		Memory:          str("TQ_STORAGE", "postgres") == "memory",
		LogLevel:        str("TQ_LOG_LEVEL", "info"),
		Queue:           queue.DefaultConfig(),
		Maintenance:     queue.DefaultMaintenance(),
		LeaderKey:       0x7471_6c65_6164, // "tqlead"
		ShutdownTimeout: 20 * time.Second,
	}
	get := func(name string, def time.Duration) time.Duration {
		v := os.Getenv(name)
		if v == "" {
			return def
		}
		d, err := time.ParseDuration(v)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", name, err))
			return def
		}
		return d
	}
	num := func(name string, def float64) float64 {
		v := os.Getenv(name)
		if v == "" {
			return def
		}
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", name, err))
			return def
		}
		return f
	}

	c.Queue.DefaultMaxAttempts = int32(num("TQ_MAX_ATTEMPTS", float64(c.Queue.DefaultMaxAttempts)))
	c.Queue.DefaultLease = get("TQ_DEFAULT_LEASE", c.Queue.DefaultLease)
	c.Queue.MaxWait = get("TQ_MAX_WAIT", c.Queue.MaxWait)
	c.Queue.Backoff = job.Backoff{Base: get("TQ_BACKOFF_BASE", c.Queue.Backoff.Base), Max: get("TQ_BACKOFF_MAX", c.Queue.Backoff.Max)}
	c.Queue.Rate.Default = num("TQ_LEASE_RATE", 0)
	c.Queue.Rate.Burst = int(num("TQ_LEASE_BURST", float64(c.Queue.Rate.Burst)))
	c.Queue.Rate.PerQueue = map[string]float64{}
	for _, kv := range strings.Split(os.Getenv("TQ_QUEUE_RATES"), ",") {
		if kv = strings.TrimSpace(kv); kv == "" {
			continue
		}
		name, val, ok := strings.Cut(kv, "=")
		f, err := strconv.ParseFloat(val, 64)
		if !ok || err != nil {
			errs = append(errs, fmt.Sprintf("TQ_QUEUE_RATES: bad entry %q (want name=rate)", kv))
			continue
		}
		c.Queue.Rate.PerQueue[name] = f
	}
	c.Maintenance.ReapInterval = get("TQ_REAP_INTERVAL", c.Maintenance.ReapInterval)
	c.Maintenance.PromoteInterval = get("TQ_PROMOTE_INTERVAL", c.Maintenance.PromoteInterval)
	c.ShutdownTimeout = get("TQ_SHUTDOWN_TIMEOUT", c.ShutdownTimeout)

	if !c.Memory {
		if c.DatabaseURL == "" {
			errs = append(errs, "TQ_DATABASE_URL is required (or set TQ_STORAGE=memory for a throwaway demo)")
		}
		if c.RedisURL == "" {
			errs = append(errs, "TQ_REDIS_URL is required")
		}
	}
	if c.Queue.DefaultMaxAttempts < 1 {
		errs = append(errs, "TQ_MAX_ATTEMPTS must be at least 1")
	}
	if len(errs) > 0 {
		return c, fmt.Errorf("invalid configuration: %s", strings.Join(errs, "; "))
	}
	return c, nil
}

func str(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}
