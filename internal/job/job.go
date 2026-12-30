// Package job defines the job model shared by every layer.
package job

import (
	"errors"
	"time"
)

// Status is the lifecycle state of a job.
type Status string

const (
	// Scheduled jobs wait for RunAt: delayed enqueues and retries backing off.
	Scheduled Status = "scheduled"
	// Pending jobs are ready to be leased.
	Pending Status = "pending"
	// Leased jobs are owned by a worker until LeaseExpiresAt.
	Leased Status = "leased"
	// Succeeded jobs were acked.
	Succeeded Status = "succeeded"
	// Dead jobs ran out of attempts (or were nacked permanently): the DLQ.
	Dead Status = "dead"
)

var (
	ErrNotFound      = errors.New("job not found")
	ErrLeaseMismatch = errors.New("lease token does not match the current lease")
	ErrInvalid       = errors.New("invalid argument")
)

// Job is a unit of work.
type Job struct {
	ID             string
	Queue          string
	Type           string
	Payload        []byte
	Priority       int32
	Status         Status
	Attempts       int32
	MaxAttempts    int32
	RunAt          time.Time
	CreatedAt      time.Time
	UpdatedAt      time.Time
	LeaseToken     string
	LeaseExpiresAt time.Time
	WorkerID       string
	LastError      string
	IdempotencyKey string
	TraceContext   map[string]string
}

// Clone returns a deep copy so stores never leak internal state.
func (j *Job) Clone() *Job {
	c := *j
	c.Payload = append([]byte(nil), j.Payload...)
	if j.TraceContext != nil {
		c.TraceContext = make(map[string]string, len(j.TraceContext))
		for k, v := range j.TraceContext {
			c.TraceContext[k] = v
		}
	}
	return &c
}
