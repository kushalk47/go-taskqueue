// Package store defines the persistence interface for jobs. Postgres is the
// source of truth in production; the in-memory implementation backs unit tests.
package store

import (
	"context"
	"time"

	"github.com/kushalk47/go-taskqueue/internal/job"
)

// Outcome is how a leased attempt ended.
type Outcome int

const (
	// Succeed marks the job done.
	Succeed Outcome = iota + 1
	// Retry reschedules the job for Settlement.RunAt.
	Retry
	// Kill moves the job to the dead-letter queue.
	Kill
)

// LeaseParams selects and locks ready jobs.
type LeaseParams struct {
	Queue    string
	WorkerID string
	Now      time.Time
	Duration time.Duration
	Limit    int
}

// Settlement finishes a leased attempt. It only applies while Token still
// matches the job's current lease, which fences off stale workers.
type Settlement struct {
	ID      string
	Token   string
	Now     time.Time
	Outcome Outcome
	RunAt   time.Time // Retry only
	Error   string
}

// QueueStats is the number of jobs per status in one queue.
type QueueStats struct {
	Queue     string
	Scheduled int64
	Pending   int64
	Leased    int64
	Succeeded int64
	Dead      int64
}

// Store persists jobs.
type Store interface {
	// Insert stores j. When j.IdempotencyKey collides with an existing job in
	// the same queue it returns that job and created=false.
	Insert(ctx context.Context, j *job.Job) (stored *job.Job, created bool, err error)
	Get(ctx context.Context, id string) (*job.Job, error)
	// Lease atomically moves up to Limit ready jobs (highest priority first,
	// then oldest) to leased, incrementing Attempts and assigning lease tokens.
	Lease(ctx context.Context, p LeaseParams) ([]*job.Job, error)
	// Settle ends a leased attempt. It returns job.ErrLeaseMismatch when the
	// token is stale or the job is no longer leased.
	Settle(ctx context.Context, s Settlement) error
	// ExpiredLeases lists leased jobs whose lease ended before now.
	ExpiredLeases(ctx context.Context, now time.Time, limit int) ([]*job.Job, error)
	// ScheduledBefore lists ids of scheduled jobs with RunAt <= cutoff.
	ScheduledBefore(ctx context.Context, cutoff time.Time, limit int) ([]string, error)
	// Promote moves the given scheduled jobs that are due to pending and
	// returns the queue of each promoted job.
	Promote(ctx context.Context, ids []string, now time.Time) ([]string, error)
	Stats(ctx context.Context) ([]QueueStats, error)
}
