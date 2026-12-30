package store

import (
	"container/heap"
	"context"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/kushalk47/go-taskqueue/internal/job"
)

// Memory is an in-memory Store for unit tests, benchmarks and the
// single-process demo mode. Ready jobs sit in a per-queue heap, so leasing is
// O(log n) per job.
type Memory struct {
	mu        sync.Mutex
	jobs      map[string]*job.Job
	idem      map[string]string // queue + "\x00" + key -> job id
	ready     map[string]*readyHeap
	leased    map[string]struct{}
	scheduled map[string]struct{}
}

// NewMemory returns an empty in-memory store.
func NewMemory() *Memory {
	return &Memory{
		jobs:      map[string]*job.Job{},
		idem:      map[string]string{},
		ready:     map[string]*readyHeap{},
		leased:    map[string]struct{}{},
		scheduled: map[string]struct{}{},
	}
}

var _ Store = (*Memory)(nil)

// readyHeap orders by priority (high first), then RunAt, then CreatedAt.
type readyHeap []*job.Job

func (h readyHeap) Len() int { return len(h) }
func (h readyHeap) Less(i, k int) bool {
	a, b := h[i], h[k]
	if a.Priority != b.Priority {
		return a.Priority > b.Priority
	}
	if !a.RunAt.Equal(b.RunAt) {
		return a.RunAt.Before(b.RunAt)
	}
	return a.CreatedAt.Before(b.CreatedAt)
}
func (h readyHeap) Swap(i, k int) { h[i], h[k] = h[k], h[i] }
func (h *readyHeap) Push(x any)   { *h = append(*h, x.(*job.Job)) }
func (h *readyHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return x
}

func (m *Memory) push(j *job.Job) {
	h := m.ready[j.Queue]
	if h == nil {
		h = &readyHeap{}
		m.ready[j.Queue] = h
	}
	heap.Push(h, j)
}

// Insert implements Store.
func (m *Memory) Insert(_ context.Context, j *job.Job) (*job.Job, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if j.IdempotencyKey != "" {
		if id, ok := m.idem[j.Queue+"\x00"+j.IdempotencyKey]; ok {
			return m.jobs[id].Clone(), false, nil
		}
		m.idem[j.Queue+"\x00"+j.IdempotencyKey] = j.ID
	}
	c := j.Clone()
	m.jobs[c.ID] = c
	switch c.Status {
	case job.Pending:
		m.push(c)
	case job.Scheduled:
		m.scheduled[c.ID] = struct{}{}
	}
	return c.Clone(), true, nil
}

// Get implements Store.
func (m *Memory) Get(_ context.Context, id string) (*job.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok {
		return nil, job.ErrNotFound
	}
	return j.Clone(), nil
}

// Lease implements Store.
func (m *Memory) Lease(_ context.Context, p LeaseParams) ([]*job.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	h := m.ready[p.Queue]
	var out []*job.Job
	for h != nil && h.Len() > 0 && len(out) < p.Limit {
		j := heap.Pop(h).(*job.Job)
		j.Status = job.Leased
		j.Attempts++
		j.LeaseToken = uuid.NewString()
		j.LeaseExpiresAt = p.Now.Add(p.Duration)
		j.WorkerID = p.WorkerID
		j.UpdatedAt = p.Now
		m.leased[j.ID] = struct{}{}
		out = append(out, j.Clone())
	}
	return out, nil
}

// Settle implements Store.
func (m *Memory) Settle(_ context.Context, s Settlement) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[s.ID]
	if !ok {
		return job.ErrNotFound
	}
	if j.Status != job.Leased || j.LeaseToken != s.Token {
		return job.ErrLeaseMismatch
	}
	delete(m.leased, j.ID)
	j.LeaseExpiresAt = time.Time{}
	j.UpdatedAt = s.Now
	if s.Error != "" {
		j.LastError = s.Error
	}
	switch s.Outcome {
	case Succeed:
		j.Status = job.Succeeded // token kept so a repeated Ack stays idempotent
	case Retry:
		j.Status = job.Scheduled
		j.RunAt = s.RunAt
		j.LeaseToken = ""
		m.scheduled[j.ID] = struct{}{}
	case Kill:
		j.Status = job.Dead
		j.LeaseToken = ""
	}
	return nil
}

// ExpiredLeases implements Store.
func (m *Memory) ExpiredLeases(_ context.Context, now time.Time, limit int) ([]*job.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*job.Job
	for id := range m.leased {
		if j := m.jobs[id]; !j.LeaseExpiresAt.After(now) {
			out = append(out, j.Clone())
		}
	}
	sort.Slice(out, func(i, k int) bool { return out[i].LeaseExpiresAt.Before(out[k].LeaseExpiresAt) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// ScheduledBefore implements Store.
func (m *Memory) ScheduledBefore(_ context.Context, cutoff time.Time, limit int) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var ids []string
	for id := range m.scheduled {
		if !m.jobs[id].RunAt.After(cutoff) {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	if len(ids) > limit {
		ids = ids[:limit]
	}
	return ids, nil
}

// Promote implements Store.
func (m *Memory) Promote(_ context.Context, ids []string, now time.Time) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var queues []string
	for _, id := range ids {
		j, ok := m.jobs[id]
		if !ok || j.Status != job.Scheduled || j.RunAt.After(now) {
			continue
		}
		delete(m.scheduled, id)
		j.Status = job.Pending
		j.UpdatedAt = now
		m.push(j)
		queues = append(queues, j.Queue)
	}
	return queues, nil
}

// Stats implements Store.
func (m *Memory) Stats(_ context.Context) ([]QueueStats, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	by := map[string]*QueueStats{}
	for _, j := range m.jobs {
		s := by[j.Queue]
		if s == nil {
			s = &QueueStats{Queue: j.Queue}
			by[j.Queue] = s
		}
		switch j.Status {
		case job.Scheduled:
			s.Scheduled++
		case job.Pending:
			s.Pending++
		case job.Leased:
			s.Leased++
		case job.Succeeded:
			s.Succeeded++
		case job.Dead:
			s.Dead++
		}
	}
	out := make([]QueueStats, 0, len(by))
	for _, s := range by {
		out = append(out, *s)
	}
	sort.Slice(out, func(i, k int) bool { return out[i].Queue < out[k].Queue })
	return out, nil
}
