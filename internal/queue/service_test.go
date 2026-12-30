package queue_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/kushalk47/go-taskqueue/internal/delayed"
	"github.com/kushalk47/go-taskqueue/internal/job"
	"github.com/kushalk47/go-taskqueue/internal/metrics"
	"github.com/kushalk47/go-taskqueue/internal/queue"
	"github.com/kushalk47/go-taskqueue/internal/ratelimit"
	"github.com/kushalk47/go-taskqueue/internal/store"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

type env struct {
	svc   *queue.Service
	clock *fakeClock
	store *store.Memory
	dl    *delayed.Memory
	cfg   queue.Config
}

func newEnv(t *testing.T, mutate func(*queue.Config)) *env {
	t.Helper()
	clock := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	cfg := queue.DefaultConfig()
	cfg.DefaultMaxAttempts = 3
	cfg.DefaultLease = 10 * time.Second
	cfg.PollInterval = 5 * time.Millisecond
	cfg.Backoff = job.Backoff{Base: time.Second, Max: time.Minute, Rand: func() float64 { return 1 - 1e-9 }}
	if mutate != nil {
		mutate(&cfg)
	}
	st, dl := store.NewMemory(), delayed.NewMemory()
	svc := queue.NewService(cfg, queue.Deps{
		Store: st, Delayed: dl, Limiter: ratelimit.NewMemory(clock.Now),
		Metrics: metrics.New(prometheus.NewRegistry()), Now: clock.Now,
	})
	return &env{svc: svc, clock: clock, store: st, dl: dl, cfg: cfg}
}

func (e *env) lease(t *testing.T, queueName string, n int) []*job.Job {
	t.Helper()
	jobs, err := e.svc.Lease(context.Background(), queue.LeaseRequest{Queue: queueName, WorkerID: "w", Max: n})
	if err != nil {
		t.Fatal(err)
	}
	return jobs
}

func mustEnqueue(t *testing.T, e *env, r queue.EnqueueRequest) *job.Job {
	t.Helper()
	if r.Queue == "" {
		r.Queue = "q"
	}
	if r.Type == "" {
		r.Type = "t"
	}
	j, _, err := e.svc.Enqueue(context.Background(), r)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func TestEnqueueLeaseAck(t *testing.T) {
	e := newEnv(t, nil)
	enq := mustEnqueue(t, e, queue.EnqueueRequest{Payload: []byte("hi")})
	got := e.lease(t, "q", 1)
	if len(got) != 1 || got[0].ID != enq.ID || got[0].Attempts != 1 || got[0].LeaseToken == "" {
		t.Fatalf("unexpected lease: %+v", got)
	}
	if string(got[0].Payload) != "hi" {
		t.Errorf("payload = %q", got[0].Payload)
	}
	if more := e.lease(t, "q", 1); len(more) != 0 {
		t.Fatal("a leased job must not be leased again")
	}
	if err := e.svc.Ack(context.Background(), enq.ID, got[0].LeaseToken); err != nil {
		t.Fatal(err)
	}
	// A repeated ack is idempotent.
	if err := e.svc.Ack(context.Background(), enq.ID, got[0].LeaseToken); err != nil {
		t.Fatalf("second ack: %v", err)
	}
	j, _ := e.svc.Get(context.Background(), enq.ID)
	if j.Status != job.Succeeded {
		t.Errorf("status = %s", j.Status)
	}
}

func TestEnqueueValidation(t *testing.T) {
	e := newEnv(t, nil)
	for name, r := range map[string]queue.EnqueueRequest{
		"bad queue":    {Queue: "has space", Type: "t"},
		"no type":      {Queue: "q"},
		"neg delay":    {Queue: "q", Type: "t", Delay: -1},
		"neg attempts": {Queue: "q", Type: "t", MaxAttempts: -1},
	} {
		if _, _, err := e.svc.Enqueue(context.Background(), r); !errors.Is(err, job.ErrInvalid) {
			t.Errorf("%s: err = %v, want ErrInvalid", name, err)
		}
	}
}

func TestIdempotencyKey(t *testing.T) {
	e := newEnv(t, nil)
	a, created, _ := e.svc.Enqueue(context.Background(), queue.EnqueueRequest{Queue: "q", Type: "t", IdempotencyKey: "k"})
	b, created2, _ := e.svc.Enqueue(context.Background(), queue.EnqueueRequest{Queue: "q", Type: "t", IdempotencyKey: "k"})
	if !created || created2 || a.ID != b.ID {
		t.Fatalf("created=%v/%v ids %s/%s", created, created2, a.ID, b.ID)
	}
	// Same key in another queue is a different job.
	c, created3, _ := e.svc.Enqueue(context.Background(), queue.EnqueueRequest{Queue: "other", Type: "t", IdempotencyKey: "k"})
	if !created3 || c.ID == a.ID {
		t.Fatal("keys are scoped per queue")
	}
	if got := e.lease(t, "q", 10); len(got) != 1 {
		t.Fatalf("leased %d jobs, want 1", len(got))
	}
}

func TestPriorityThenFIFO(t *testing.T) {
	e := newEnv(t, nil)
	low1 := mustEnqueue(t, e, queue.EnqueueRequest{Priority: 0})
	e.clock.Advance(time.Millisecond)
	low2 := mustEnqueue(t, e, queue.EnqueueRequest{Priority: 0})
	e.clock.Advance(time.Millisecond)
	high := mustEnqueue(t, e, queue.EnqueueRequest{Priority: 9})
	got := e.lease(t, "q", 3)
	order := []string{got[0].ID, got[1].ID, got[2].ID}
	want := []string{high.ID, low1.ID, low2.ID}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order = %v, want %v", order, want)
		}
	}
}

func TestDelayedJobWaitsForScheduler(t *testing.T) {
	e := newEnv(t, nil)
	j := mustEnqueue(t, e, queue.EnqueueRequest{Delay: time.Minute})
	if j.Status != job.Scheduled || e.dl.Len() != 1 {
		t.Fatalf("status=%s scheduled=%d", j.Status, e.dl.Len())
	}
	if n, _ := e.svc.PromoteDue(context.Background(), 10); n != 0 || len(e.lease(t, "q", 1)) != 0 {
		t.Fatal("job must not be ready yet")
	}
	e.clock.Advance(time.Minute)
	if n, err := e.svc.PromoteDue(context.Background(), 10); err != nil || n != 1 {
		t.Fatalf("promoted %d, err %v", n, err)
	}
	if e.dl.Len() != 0 {
		t.Error("promoted ids must leave the delayed set")
	}
	if got := e.lease(t, "q", 1); len(got) != 1 || got[0].ID != j.ID {
		t.Fatalf("got %+v", got)
	}
}

func TestNackRetriesWithBackoffThenDeadLetters(t *testing.T) {
	e := newEnv(t, nil) // 3 attempts, backoff ~1s,2s
	ctx := context.Background()
	j := mustEnqueue(t, e, queue.EnqueueRequest{})

	for attempt := 1; attempt <= 3; attempt++ {
		got := e.lease(t, "q", 1)
		if len(got) != 1 || got[0].Attempts != int32(attempt) {
			t.Fatalf("attempt %d: leased %+v", attempt, got)
		}
		status, retryAt, err := e.svc.Nack(ctx, j.ID, got[0].LeaseToken, "boom", false)
		if err != nil {
			t.Fatal(err)
		}
		if attempt < 3 {
			if status != job.Scheduled {
				t.Fatalf("attempt %d: status %s", attempt, status)
			}
			wait := retryAt.Sub(e.clock.Now())
			if want := time.Second << (attempt - 1); wait < want/2 || wait > want {
				t.Errorf("attempt %d: backoff %v outside [%v,%v]", attempt, wait, want/2, want)
			}
			if len(e.lease(t, "q", 1)) != 0 {
				t.Fatal("job leased before its backoff elapsed")
			}
			e.clock.Advance(time.Minute)
			if _, err := e.svc.PromoteDue(ctx, 10); err != nil {
				t.Fatal(err)
			}
		} else if status != job.Dead {
			t.Fatalf("final status %s, want dead", status)
		}
	}
	dead, _ := e.svc.Get(ctx, j.ID)
	if dead.Status != job.Dead || dead.LastError != "boom" {
		t.Errorf("dead job: %+v", dead)
	}
	stats, _ := e.svc.Stats(ctx, "q")
	if stats[0].Dead != 1 {
		t.Errorf("dead count = %d", stats[0].Dead)
	}
}

func TestPermanentNackDeadLettersImmediately(t *testing.T) {
	e := newEnv(t, nil)
	j := mustEnqueue(t, e, queue.EnqueueRequest{})
	got := e.lease(t, "q", 1)
	status, _, err := e.svc.Nack(context.Background(), j.ID, got[0].LeaseToken, "bad payload", true)
	if err != nil || status != job.Dead {
		t.Fatalf("status=%s err=%v", status, err)
	}
}

func TestStaleTokenIsRejected(t *testing.T) {
	e := newEnv(t, nil)
	j := mustEnqueue(t, e, queue.EnqueueRequest{})
	first := e.lease(t, "q", 1)[0]
	e.clock.Advance(time.Minute)
	if n, err := e.svc.ReapExpired(context.Background(), 10); err != nil || n != 1 {
		t.Fatalf("reaped %d err %v", n, err)
	}
	e.clock.Advance(time.Minute)
	_, _ = e.svc.PromoteDue(context.Background(), 10)
	second := e.lease(t, "q", 1)[0]

	if err := e.svc.Ack(context.Background(), j.ID, first.LeaseToken); !errors.Is(err, job.ErrLeaseMismatch) {
		t.Fatalf("stale ack err = %v", err)
	}
	if _, _, err := e.svc.Nack(context.Background(), j.ID, first.LeaseToken, "x", false); !errors.Is(err, job.ErrLeaseMismatch) {
		t.Fatalf("stale nack err = %v", err)
	}
	if err := e.svc.Ack(context.Background(), j.ID, second.LeaseToken); err != nil {
		t.Fatalf("current ack: %v", err)
	}
}

func TestReaperRedeliversThenDeadLetters(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	j := mustEnqueue(t, e, queue.EnqueueRequest{MaxAttempts: 2})
	for i := 0; i < 2; i++ {
		if len(e.lease(t, "q", 1)) != 1 {
			t.Fatalf("round %d: no job", i)
		}
		e.clock.Advance(e.cfg.DefaultLease + time.Second) // worker vanished
		if n, _ := e.svc.ReapExpired(ctx, 10); n != 1 {
			t.Fatalf("round %d: reaped %d", i, n)
		}
		e.clock.Advance(time.Minute)
		_, _ = e.svc.PromoteDue(ctx, 10)
	}
	got, _ := e.svc.Get(ctx, j.ID)
	if got.Status != job.Dead || got.LastError != "lease expired" {
		t.Fatalf("job = %+v", got)
	}
}

func TestReaperLeavesLiveLeases(t *testing.T) {
	e := newEnv(t, nil)
	mustEnqueue(t, e, queue.EnqueueRequest{})
	e.lease(t, "q", 1)
	e.clock.Advance(e.cfg.DefaultLease / 2)
	if n, _ := e.svc.ReapExpired(context.Background(), 10); n != 0 {
		t.Fatalf("reaped %d live leases", n)
	}
}

func TestReconcilePromotesJobsMissingFromRedis(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	j := mustEnqueue(t, e, queue.EnqueueRequest{Delay: time.Second})
	_ = e.dl.Remove(ctx, j.ID) // simulate a Redis flush
	e.clock.Advance(time.Second)
	if n, _ := e.svc.Reconcile(ctx, 10*time.Second, 10); n != 0 {
		t.Fatal("grace period not respected")
	}
	e.clock.Advance(15 * time.Second)
	if n, err := e.svc.Reconcile(ctx, 10*time.Second, 10); err != nil || n != 1 {
		t.Fatalf("reconciled %d err %v", n, err)
	}
	if len(e.lease(t, "q", 1)) != 1 {
		t.Fatal("job should be leasable")
	}
}

func TestLongPollWakesOnEnqueue(t *testing.T) {
	e := newEnv(t, func(c *queue.Config) { c.PollInterval = time.Hour })
	done := make(chan []*job.Job, 1)
	go func() {
		jobs, _ := e.svc.Lease(context.Background(), queue.LeaseRequest{Queue: "q", Wait: 10 * time.Second})
		done <- jobs
	}()
	time.Sleep(50 * time.Millisecond)
	j := mustEnqueue(t, e, queue.EnqueueRequest{})
	select {
	case jobs := <-done:
		if len(jobs) != 1 || jobs[0].ID != j.ID {
			t.Fatalf("got %+v", jobs)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("long poll did not wake")
	}
}

func TestLongPollTimesOutEmpty(t *testing.T) {
	e := newEnv(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Fake clock never advances, so use context cancellation to end the wait.
	go func() { time.Sleep(50 * time.Millisecond); cancel() }()
	jobs, err := e.svc.Lease(ctx, queue.LeaseRequest{Queue: "q", Wait: time.Hour})
	if len(jobs) != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("jobs=%v err=%v", jobs, err)
	}
}

func TestLeaseRateLimit(t *testing.T) {
	e := newEnv(t, func(c *queue.Config) { c.Rate = queue.RateConfig{Default: 1, Burst: 2} })
	for i := 0; i < 5; i++ {
		mustEnqueue(t, e, queue.EnqueueRequest{})
	}
	if got := e.lease(t, "q", 10); len(got) != 2 {
		t.Fatalf("first lease got %d, want burst of 2", len(got))
	}
	if got := e.lease(t, "q", 10); len(got) != 0 {
		t.Fatalf("limited lease got %d", len(got))
	}
	e.clock.Advance(1500 * time.Millisecond)
	if got := e.lease(t, "q", 10); len(got) != 1 {
		t.Fatalf("after refill got %d, want 1", len(got))
	}
}

func TestConcurrentLeasesNeverShareAJob(t *testing.T) {
	e := newEnv(t, nil)
	const total = 200
	for i := 0; i < total; i++ {
		mustEnqueue(t, e, queue.EnqueueRequest{})
	}
	var mu sync.Mutex
	seen := map[string]int{}
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				jobs, _ := e.svc.Lease(context.Background(), queue.LeaseRequest{Queue: "q", Max: 3})
				if len(jobs) == 0 {
					return
				}
				mu.Lock()
				for _, j := range jobs {
					seen[j.ID]++
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(seen) != total {
		t.Fatalf("leased %d distinct jobs, want %d", len(seen), total)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("job %s leased %d times", id, n)
		}
	}
}
