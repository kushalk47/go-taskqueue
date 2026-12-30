// Package metrics defines the Prometheus metrics exported by the server.
package metrics

import (
	"context"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/kushalk47/go-taskqueue/internal/store"
)

// Metrics groups every collector. Create it with New.
type Metrics struct {
	Enqueued      *prometheus.CounterVec
	Deduplicated  *prometheus.CounterVec
	Leased        *prometheus.CounterVec
	Acked         *prometheus.CounterVec
	Retries       *prometheus.CounterVec
	DeadLettered  *prometheus.CounterVec
	LeaseExpired  *prometheus.CounterVec
	RateLimited   *prometheus.CounterVec
	LeaseLatency  *prometheus.HistogramVec
	QueueWait     *prometheus.HistogramVec
	Leader        prometheus.Gauge
	MaintenanceOp *prometheus.CounterVec
}

// New registers all metrics on reg.
func New(reg prometheus.Registerer) *Metrics {
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "tq", Name: name, Help: help}, labels)
	}
	m := &Metrics{
		Enqueued:     counter("jobs_enqueued_total", "Jobs accepted by Enqueue.", "queue"),
		Deduplicated: counter("jobs_deduplicated_total", "Enqueue calls answered from an idempotency key.", "queue"),
		Leased:       counter("jobs_leased_total", "Jobs handed to workers.", "queue"),
		Acked:        counter("jobs_acked_total", "Jobs completed successfully.", "queue"),
		Retries:      counter("job_retries_total", "Failed attempts that were scheduled for retry.", "queue", "reason"),
		DeadLettered: counter("jobs_dead_lettered_total", "Jobs moved to the dead-letter queue.", "queue", "reason"),
		LeaseExpired: counter("lease_expirations_total", "Leases that expired without ack or nack.", "queue"),
		RateLimited:  counter("lease_rate_limited_total", "Lease attempts that found the queue rate limit exhausted.", "queue"),
		LeaseLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "tq", Name: "lease_duration_seconds",
			Help:    "Time spent in the store claiming jobs for one Lease attempt (excludes long-poll waiting).",
			Buckets: prometheus.ExponentialBuckets(0.0005, 2, 14),
		}, []string{"queue"}),
		QueueWait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "tq", Name: "job_queue_wait_seconds",
			Help:    "Time between a job becoming ready and a worker leasing it.",
			Buckets: prometheus.ExponentialBuckets(0.005, 2.5, 12),
		}, []string{"queue"}),
		Leader: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "tq", Name: "leader",
			Help: "1 while this instance runs the scheduler and reaper.",
		}),
		MaintenanceOp: counter("maintenance_total", "Scheduler and reaper work.", "op"),
	}
	reg.MustRegister(m.Enqueued, m.Deduplicated, m.Leased, m.Acked, m.Retries, m.DeadLettered,
		m.LeaseExpired, m.RateLimited, m.LeaseLatency, m.QueueWait, m.Leader, m.MaintenanceOp)
	return m
}

// StatsFunc loads per-queue job counts.
type StatsFunc func(ctx context.Context) ([]store.QueueStats, error)

// RegisterQueueDepth exposes tq_queue_depth{queue,status} and
// tq_dead_letter_jobs{queue}, computed from the store at scrape time and
// cached briefly so frequent scrapes do not hammer the database.
func RegisterQueueDepth(reg prometheus.Registerer, fn StatsFunc, ttl time.Duration) {
	reg.MustRegister(&depthCollector{
		fn: fn, ttl: ttl,
		depth: prometheus.NewDesc("tq_queue_depth", "Jobs per queue and status.", []string{"queue", "status"}, nil),
		dead:  prometheus.NewDesc("tq_dead_letter_jobs", "Jobs currently in the dead-letter queue.", []string{"queue"}, nil),
	})
}

type depthCollector struct {
	fn          StatsFunc
	ttl         time.Duration
	depth, dead *prometheus.Desc

	mu     sync.Mutex
	loaded time.Time
	cache  []store.QueueStats
}

func (c *depthCollector) Describe(ch chan<- *prometheus.Desc) { ch <- c.depth; ch <- c.dead }

func (c *depthCollector) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	if time.Since(c.loaded) > c.ttl {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		if stats, err := c.fn(ctx); err == nil {
			c.cache, c.loaded = stats, time.Now()
		}
		cancel()
	}
	stats := c.cache
	c.mu.Unlock()
	for _, s := range stats {
		for status, n := range map[string]int64{
			"scheduled": s.Scheduled, "pending": s.Pending, "leased": s.Leased,
			"succeeded": s.Succeeded, "dead": s.Dead,
		} {
			ch <- prometheus.MustNewConstMetric(c.depth, prometheus.GaugeValue, float64(n), s.Queue, status)
		}
		ch <- prometheus.MustNewConstMetric(c.dead, prometheus.GaugeValue, float64(s.Dead), s.Queue)
	}
}
