// Package queue holds the queue semantics: enqueue, long-poll lease, ack,
// nack with backoff, dead-lettering, and the scheduler/reaper maintenance.
package queue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	"github.com/kushalk47/go-taskqueue/internal/delayed"
	"github.com/kushalk47/go-taskqueue/internal/job"
	"github.com/kushalk47/go-taskqueue/internal/metrics"
	"github.com/kushalk47/go-taskqueue/internal/ratelimit"
	"github.com/kushalk47/go-taskqueue/internal/store"
)

// RateConfig limits how fast jobs are handed out of a queue. Rate is jobs per
// second; zero disables limiting.
type RateConfig struct {
	Default  float64
	Burst    int
	PerQueue map[string]float64
}

// Config tunes queue behaviour.
type Config struct {
	DefaultMaxAttempts int32
	DefaultLease       time.Duration
	MaxLease           time.Duration
	MaxWait            time.Duration
	MaxBatch           int
	MaxPayloadBytes    int
	PollInterval       time.Duration // how often a waiting Lease re-checks the store
	Backoff            job.Backoff
	Rate               RateConfig
}

// DefaultConfig returns production-leaning defaults.
func DefaultConfig() Config {
	return Config{
		DefaultMaxAttempts: 5,
		DefaultLease:       30 * time.Second,
		MaxLease:           time.Hour,
		MaxWait:            30 * time.Second,
		MaxBatch:           100,
		MaxPayloadBytes:    1 << 20,
		PollInterval:       500 * time.Millisecond,
		Backoff:            job.Backoff{Base: 2 * time.Second, Max: time.Hour},
		Rate:               RateConfig{Burst: 100},
	}
}

// Service implements the queue operations on top of the storage interfaces.
type Service struct {
	cfg     Config
	store   store.Store
	delayed delayed.Scheduler
	limiter ratelimit.Limiter // optional
	metrics *metrics.Metrics
	log     *slog.Logger
	now     func() time.Time
	notify  *notifier
	closing chan struct{}
	closeMu sync.Once
}

// Deps are the collaborators of a Service. Limiter, Log and Now are optional.
type Deps struct {
	Store   store.Store
	Delayed delayed.Scheduler
	Limiter ratelimit.Limiter
	Metrics *metrics.Metrics
	Log     *slog.Logger
	Now     func() time.Time
}

// NewService builds a Service.
func NewService(cfg Config, d Deps) *Service {
	if d.Log == nil {
		d.Log = slog.Default()
	}
	if d.Now == nil {
		d.Now = time.Now
	}
	return &Service{
		cfg: cfg, store: d.Store, delayed: d.Delayed, limiter: d.Limiter,
		metrics: d.Metrics, log: d.Log, now: d.Now, notify: newNotifier(), closing: make(chan struct{}),
	}
}

var queueName = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,128}$`)

// EnqueueRequest describes a new job.
type EnqueueRequest struct {
	Queue          string
	Type           string
	Payload        []byte
	Priority       int32
	Delay          time.Duration
	MaxAttempts    int32
	IdempotencyKey string
}

// Enqueue stores a job and, when it is delayed, schedules its promotion.
func (s *Service) Enqueue(ctx context.Context, r EnqueueRequest) (*job.Job, bool, error) {
	switch {
	case !queueName.MatchString(r.Queue):
		return nil, false, fmt.Errorf("%w: queue must match %s", job.ErrInvalid, queueName)
	case r.Type == "":
		return nil, false, fmt.Errorf("%w: type is required", job.ErrInvalid)
	case len(r.Payload) > s.cfg.MaxPayloadBytes:
		return nil, false, fmt.Errorf("%w: payload exceeds %d bytes", job.ErrInvalid, s.cfg.MaxPayloadBytes)
	case r.Delay < 0:
		return nil, false, fmt.Errorf("%w: delay must not be negative", job.ErrInvalid)
	case r.MaxAttempts < 0:
		return nil, false, fmt.Errorf("%w: max_attempts must not be negative", job.ErrInvalid)
	case len(r.IdempotencyKey) > 256:
		return nil, false, fmt.Errorf("%w: idempotency_key too long", job.ErrInvalid)
	}
	now := s.now()
	maxAttempts := r.MaxAttempts
	if maxAttempts == 0 {
		maxAttempts = s.cfg.DefaultMaxAttempts
	}
	j := &job.Job{
		ID: uuid.NewString(), Queue: r.Queue, Type: r.Type, Payload: r.Payload,
		Priority: r.Priority, Status: job.Pending, MaxAttempts: maxAttempts,
		RunAt: now.Add(r.Delay), CreatedAt: now, UpdatedAt: now,
		IdempotencyKey: r.IdempotencyKey,
	}
	if r.Delay > 0 {
		j.Status = job.Scheduled
	}
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	if len(carrier) > 0 {
		j.TraceContext = carrier
	}

	stored, created, err := s.store.Insert(ctx, j)
	if err != nil {
		return nil, false, err
	}
	if !created {
		s.metrics.Deduplicated.WithLabelValues(r.Queue).Inc()
		return stored, false, nil
	}
	s.metrics.Enqueued.WithLabelValues(r.Queue).Inc()
	if stored.Status == job.Scheduled {
		// Postgres already has the job. If Redis is down, the reconcile sweep
		// promotes it later, so a failed Add is not a failed Enqueue.
		if err := s.delayed.Add(ctx, stored.ID, stored.RunAt); err != nil {
			s.log.WarnContext(ctx, "delayed schedule failed; reconcile will promote", "job_id", stored.ID, "err", err)
		}
	} else {
		s.notify.notify(stored.Queue)
	}
	return stored, true, nil
}

// LeaseRequest asks for ready jobs.
type LeaseRequest struct {
	Queue    string
	WorkerID string
	Max      int
	Duration time.Duration
	Wait     time.Duration
}

// Lease returns up to Max ready jobs, waiting up to Wait for the first one.
// An empty result without an error means the wait elapsed.
func (s *Service) Lease(ctx context.Context, r LeaseRequest) ([]*job.Job, error) {
	if !queueName.MatchString(r.Queue) {
		return nil, fmt.Errorf("%w: queue must match %s", job.ErrInvalid, queueName)
	}
	if r.Max <= 0 {
		r.Max = 1
	}
	r.Max = min(r.Max, s.cfg.MaxBatch)
	if r.Duration <= 0 {
		r.Duration = s.cfg.DefaultLease
	}
	r.Duration = min(r.Duration, s.cfg.MaxLease)
	r.Wait = max(0, min(r.Wait, s.cfg.MaxWait))
	deadline := s.now().Add(r.Wait)

	for {
		wake := s.notify.wait(r.Queue)
		jobs, err := s.leaseOnce(ctx, r)
		if err != nil || len(jobs) > 0 {
			return jobs, err
		}
		remaining := deadline.Sub(s.now())
		if remaining <= 0 {
			return nil, nil
		}
		timer := time.NewTimer(min(remaining, s.cfg.PollInterval))
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-wake:
		case <-s.closing:
			timer.Stop()
			return nil, nil
		case <-timer.C:
		}
		timer.Stop()
	}
}

func (s *Service) leaseOnce(ctx context.Context, r LeaseRequest) ([]*job.Job, error) {
	limit := r.Max
	rate, burst := s.rateFor(r.Queue)
	limited := s.limiter != nil && rate > 0
	if limited {
		granted, err := s.limiter.Take(ctx, "lease:"+r.Queue, rate, burst, limit)
		switch {
		case err != nil:
			// Fail open: a Redis outage should not stop job processing.
			s.log.WarnContext(ctx, "rate limiter unavailable; not limiting", "err", err)
			limited = false
		case granted == 0:
			s.metrics.RateLimited.WithLabelValues(r.Queue).Inc()
			return nil, nil
		default:
			limit = granted
		}
	}
	start := time.Now()
	now := s.now()
	jobs, err := s.store.Lease(ctx, store.LeaseParams{
		Queue: r.Queue, WorkerID: r.WorkerID, Now: now, Duration: r.Duration, Limit: limit,
	})
	s.metrics.LeaseLatency.WithLabelValues(r.Queue).Observe(time.Since(start).Seconds())
	if limited && len(jobs) < limit {
		if rerr := s.limiter.Refund(ctx, "lease:"+r.Queue, burst, limit-len(jobs)); rerr != nil {
			s.log.WarnContext(ctx, "rate limit refund failed", "err", rerr)
		}
	}
	if err != nil {
		return nil, err
	}
	for _, j := range jobs {
		s.metrics.Leased.WithLabelValues(j.Queue).Inc()
		s.metrics.QueueWait.WithLabelValues(j.Queue).Observe(max(0, now.Sub(j.RunAt)).Seconds())
	}
	return jobs, nil
}

func (s *Service) rateFor(queue string) (float64, int) {
	rate := s.cfg.Rate.Default
	if r, ok := s.cfg.Rate.PerQueue[queue]; ok {
		rate = r
	}
	burst := s.cfg.Rate.Burst
	if burst < 1 {
		burst = max(1, int(rate))
	}
	return rate, burst
}

// Ack completes a leased job. Acking twice with the same token succeeds.
func (s *Service) Ack(ctx context.Context, id, token string) error {
	j, err := s.store.Get(ctx, id)
	if err != nil {
		return err
	}
	if j.Status == job.Succeeded && j.LeaseToken == token {
		return nil
	}
	err = s.store.Settle(ctx, store.Settlement{ID: id, Token: token, Now: s.now(), Outcome: store.Succeed})
	if err != nil {
		return err
	}
	s.metrics.Acked.WithLabelValues(j.Queue).Inc()
	return nil
}

// Nack records a failed attempt: retry with backoff, or dead-letter.
func (s *Service) Nack(ctx context.Context, id, token, errMsg string, permanent bool) (job.Status, time.Time, error) {
	j, err := s.store.Get(ctx, id)
	if err != nil {
		return "", time.Time{}, err
	}
	if j.Status != job.Leased || j.LeaseToken != token {
		return "", time.Time{}, job.ErrLeaseMismatch
	}
	reason := "nack"
	if permanent {
		reason = "permanent"
	}
	return s.fail(ctx, j, errMsg, permanent, reason)
}

// fail settles a leased attempt as failed. The token check inside Settle
// makes it safe against a concurrent ack, nack or reaper pass.
func (s *Service) fail(ctx context.Context, j *job.Job, errMsg string, permanent bool, reason string) (job.Status, time.Time, error) {
	now := s.now()
	set := store.Settlement{ID: j.ID, Token: j.LeaseToken, Now: now, Error: errMsg}
	if permanent || j.Attempts >= j.MaxAttempts {
		set.Outcome = store.Kill
		if err := s.store.Settle(ctx, set); err != nil {
			return "", time.Time{}, err
		}
		s.metrics.DeadLettered.WithLabelValues(j.Queue, reason).Inc()
		s.log.WarnContext(ctx, "job dead-lettered", "job_id", j.ID, "queue", j.Queue, "attempts", j.Attempts, "reason", reason)
		return job.Dead, time.Time{}, nil
	}
	set.Outcome = store.Retry
	set.RunAt = now.Add(s.cfg.Backoff.Delay(j.Attempts))
	if err := s.store.Settle(ctx, set); err != nil {
		return "", time.Time{}, err
	}
	s.metrics.Retries.WithLabelValues(j.Queue, reason).Inc()
	if err := s.delayed.Add(ctx, j.ID, set.RunAt); err != nil {
		s.log.WarnContext(ctx, "delayed schedule failed; reconcile will promote", "job_id", j.ID, "err", err)
	}
	return job.Scheduled, set.RunAt, nil
}

// Get returns a job by id.
func (s *Service) Get(ctx context.Context, id string) (*job.Job, error) {
	if id == "" {
		return nil, fmt.Errorf("%w: id is required", job.ErrInvalid)
	}
	return s.store.Get(ctx, id)
}

// Stats returns per-queue counts, optionally for one queue.
func (s *Service) Stats(ctx context.Context, queue string) ([]store.QueueStats, error) {
	all, err := s.store.Stats(ctx)
	if err != nil || queue == "" {
		return all, err
	}
	for _, q := range all {
		if q.Queue == queue {
			return []store.QueueStats{q}, nil
		}
	}
	return []store.QueueStats{{Queue: queue}}, nil
}

// StoreStats exposes store counts for the metrics collector.
func (s *Service) StoreStats(ctx context.Context) ([]store.QueueStats, error) {
	return s.store.Stats(ctx)
}

// Shutdown ends in-progress long polls so the gRPC server can drain quickly.
func (s *Service) Shutdown() { s.closeMu.Do(func() { close(s.closing) }) }

// Ready checks the source of truth is reachable.
func (s *Service) Ready(ctx context.Context) error {
	_, err := s.store.ScheduledBefore(ctx, time.Time{}, 1)
	return err
}

func isLeaseLost(err error) bool { return errors.Is(err, job.ErrLeaseMismatch) }
