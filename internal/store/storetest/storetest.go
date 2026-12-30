// Package storetest is a conformance suite every store.Store must pass. The
// in-memory store runs it as a unit test and Postgres runs it in CI.
package storetest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/kushalk47/go-taskqueue/internal/job"
	"github.com/kushalk47/go-taskqueue/internal/store"
)

// Factory returns a fresh, empty store for each call.
type Factory func(t *testing.T) store.Store

var t0 = time.Now().UTC().Truncate(time.Second)

func newJob(queue string, mutate func(*job.Job)) *job.Job {
	j := &job.Job{
		ID: uuid.NewString(), Queue: queue, Type: "t", Payload: []byte("x"), Status: job.Pending,
		MaxAttempts: 3, RunAt: t0, CreatedAt: t0, UpdatedAt: t0,
	}
	if mutate != nil {
		mutate(j)
	}
	return j
}

func mustInsert(t *testing.T, s store.Store, j *job.Job) *job.Job {
	t.Helper()
	got, created, err := s.Insert(context.Background(), j)
	if err != nil || !created {
		t.Fatalf("insert: created=%v err=%v", created, err)
	}
	return got
}

func lease(t *testing.T, s store.Store, queue string, now time.Time, limit int) []*job.Job {
	t.Helper()
	jobs, err := s.Lease(context.Background(), store.LeaseParams{
		Queue: queue, WorkerID: "w1", Now: now, Duration: 30 * time.Second, Limit: limit,
	})
	if err != nil {
		t.Fatal(err)
	}
	return jobs
}

// Run executes the whole suite.
func Run(t *testing.T, f Factory) {
	t.Run("InsertGet", func(t *testing.T) {
		s := f(t)
		in := newJob("q", func(j *job.Job) {
			j.Priority = 7
			j.IdempotencyKey = "k1"
			j.TraceContext = map[string]string{"traceparent": "00-abc-def-01"}
		})
		got := mustInsert(t, s, in)
		again, err := s.Get(context.Background(), in.ID)
		if err != nil {
			t.Fatal(err)
		}
		for _, j := range []*job.Job{got, again} {
			if j.Queue != "q" || j.Priority != 7 || j.Status != job.Pending || string(j.Payload) != "x" ||
				j.MaxAttempts != 3 || j.TraceContext["traceparent"] != "00-abc-def-01" || j.IdempotencyKey != "k1" {
				t.Fatalf("round trip lost data: %+v", j)
			}
		}
		if _, err := s.Get(context.Background(), "missing"); !errors.Is(err, job.ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
	})

	t.Run("IdempotencyKeyPerQueue", func(t *testing.T) {
		s := f(t)
		first := mustInsert(t, s, newJob("q", func(j *job.Job) { j.IdempotencyKey = "dup" }))
		got, created, err := s.Insert(context.Background(), newJob("q", func(j *job.Job) { j.IdempotencyKey = "dup" }))
		if err != nil || created || got.ID != first.ID {
			t.Fatalf("created=%v err=%v id=%s want %s", created, err, got.ID, first.ID)
		}
		if _, created, _ := s.Insert(context.Background(), newJob("other", func(j *job.Job) { j.IdempotencyKey = "dup" })); !created {
			t.Fatal("same key in another queue must be allowed")
		}
		// Empty keys never collide.
		mustInsert(t, s, newJob("q", nil))
		mustInsert(t, s, newJob("q", nil))
	})

	t.Run("LeaseOrderAndFields", func(t *testing.T) {
		s := f(t)
		old := mustInsert(t, s, newJob("q", func(j *job.Job) { j.RunAt = t0.Add(-time.Hour) }))
		mustInsert(t, s, newJob("q", func(j *job.Job) { j.RunAt = t0.Add(-time.Minute) }))
		high := mustInsert(t, s, newJob("q", func(j *job.Job) { j.Priority = 5 }))
		mustInsert(t, s, newJob("other", nil))

		got := lease(t, s, "q", t0, 2)
		if len(got) != 2 {
			t.Fatalf("leased %d", len(got))
		}
		ids := map[string]bool{got[0].ID: true, got[1].ID: true}
		if !ids[high.ID] || !ids[old.ID] {
			t.Fatalf("expected the high-priority and the oldest job, got %v", ids)
		}
		for _, j := range got {
			if j.Status != job.Leased || j.Attempts != 1 || j.LeaseToken == "" || j.WorkerID != "w1" ||
				!j.LeaseExpiresAt.After(t0) {
				t.Fatalf("bad leased job: %+v", j)
			}
		}
		if got[0].LeaseToken == got[1].LeaseToken {
			t.Fatal("lease tokens must be unique")
		}
		if rest := lease(t, s, "q", t0, 10); len(rest) != 1 {
			t.Fatalf("remaining leased = %d, want 1", len(rest))
		}
		if none := lease(t, s, "q", t0, 10); len(none) != 0 {
			t.Fatal("queue should be drained")
		}
	})

	t.Run("LeaseIgnoresFutureAndScheduled", func(t *testing.T) {
		s := f(t)
		mustInsert(t, s, newJob("q", func(j *job.Job) { j.Status = job.Scheduled; j.RunAt = t0.Add(time.Minute) }))
		if got := lease(t, s, "q", t0.Add(time.Hour), 5); len(got) != 0 {
			t.Fatal("scheduled jobs are not leasable until promoted")
		}
	})

	t.Run("SettleFencing", func(t *testing.T) {
		s := f(t)
		ctx := context.Background()
		j := mustInsert(t, s, newJob("q", nil))
		l := lease(t, s, "q", t0, 1)[0]

		err := s.Settle(ctx, store.Settlement{ID: j.ID, Token: "stale", Now: t0, Outcome: store.Succeed})
		if !errors.Is(err, job.ErrLeaseMismatch) {
			t.Fatalf("stale token err = %v", err)
		}
		retryAt := t0.Add(time.Minute)
		if err := s.Settle(ctx, store.Settlement{ID: j.ID, Token: l.LeaseToken, Now: t0, Outcome: store.Retry, RunAt: retryAt, Error: "boom"}); err != nil {
			t.Fatal(err)
		}
		got, _ := s.Get(ctx, j.ID)
		if got.Status != job.Scheduled || got.LastError != "boom" || got.LeaseToken != "" || got.RunAt.Sub(retryAt).Abs() > time.Millisecond {
			t.Fatalf("after retry: %+v", got)
		}
		// The same token cannot settle twice.
		if err := s.Settle(ctx, store.Settlement{ID: j.ID, Token: l.LeaseToken, Now: t0, Outcome: store.Succeed}); !errors.Is(err, job.ErrLeaseMismatch) {
			t.Fatalf("reused token err = %v", err)
		}
	})

	t.Run("SettleSucceedAndKill", func(t *testing.T) {
		s := f(t)
		ctx := context.Background()
		a := mustInsert(t, s, newJob("q", nil))
		b := mustInsert(t, s, newJob("q", nil))
		for _, l := range lease(t, s, "q", t0, 2) {
			outcome := store.Succeed
			if l.ID == b.ID {
				outcome = store.Kill
			}
			if err := s.Settle(ctx, store.Settlement{ID: l.ID, Token: l.LeaseToken, Now: t0, Outcome: outcome, Error: "e"}); err != nil {
				t.Fatal(err)
			}
		}
		ga, _ := s.Get(ctx, a.ID)
		gb, _ := s.Get(ctx, b.ID)
		if ga.Status != job.Succeeded || ga.LeaseToken == "" || gb.Status != job.Dead {
			t.Fatalf("succeeded=%+v dead=%+v", ga, gb)
		}
	})

	t.Run("ExpiredLeases", func(t *testing.T) {
		s := f(t)
		mustInsert(t, s, newJob("q", nil))
		l := lease(t, s, "q", t0, 1)[0]
		if got, _ := s.ExpiredLeases(context.Background(), t0.Add(10*time.Second), 10); len(got) != 0 {
			t.Fatal("lease is still live")
		}
		got, err := s.ExpiredLeases(context.Background(), t0.Add(31*time.Second), 10)
		if err != nil || len(got) != 1 || got[0].ID != l.ID || got[0].LeaseToken != l.LeaseToken {
			t.Fatalf("expired = %+v err %v", got, err)
		}
	})

	t.Run("ScheduledPromote", func(t *testing.T) {
		s := f(t)
		ctx := context.Background()
		due := mustInsert(t, s, newJob("a", func(j *job.Job) { j.Status = job.Scheduled; j.RunAt = t0.Add(time.Second) }))
		later := mustInsert(t, s, newJob("b", func(j *job.Job) { j.Status = job.Scheduled; j.RunAt = t0.Add(time.Hour) }))

		ids, err := s.ScheduledBefore(ctx, t0.Add(time.Minute), 10)
		if err != nil || len(ids) != 1 || ids[0] != due.ID {
			t.Fatalf("scheduled before = %v err %v", ids, err)
		}
		// Promote only moves jobs that are actually due.
		queues, err := s.Promote(ctx, []string{due.ID, later.ID, "ghost"}, t0.Add(time.Minute))
		if err != nil || len(queues) != 1 || queues[0] != "a" {
			t.Fatalf("promoted queues = %v err %v", queues, err)
		}
		if again, _ := s.Promote(ctx, []string{due.ID}, t0.Add(time.Minute)); len(again) != 0 {
			t.Fatal("promote must be idempotent")
		}
		if got := lease(t, s, "a", t0.Add(time.Minute), 1); len(got) != 1 || got[0].ID != due.ID {
			t.Fatalf("promoted job not leasable: %+v", got)
		}
	})

	t.Run("Stats", func(t *testing.T) {
		s := f(t)
		ctx := context.Background()
		mustInsert(t, s, newJob("q", nil))
		mustInsert(t, s, newJob("q", nil))
		mustInsert(t, s, newJob("q", func(j *job.Job) { j.Status = job.Scheduled; j.RunAt = t0.Add(time.Hour) }))
		mustInsert(t, s, newJob("z", nil))
		l := lease(t, s, "q", t0, 1)[0]
		_ = s.Settle(ctx, store.Settlement{ID: l.ID, Token: l.LeaseToken, Now: t0, Outcome: store.Kill})
		stats, err := s.Stats(ctx)
		if err != nil || len(stats) != 2 {
			t.Fatalf("stats = %+v err %v", stats, err)
		}
		q := stats[0]
		if q.Queue != "q" || q.Pending != 1 || q.Scheduled != 1 || q.Dead != 1 || q.Leased != 0 {
			t.Fatalf("q stats = %+v", q)
		}
	})

	t.Run("ConcurrentLeasesNeverOverlap", func(t *testing.T) {
		s := f(t)
		const total, workers = 120, 8
		for i := 0; i < total; i++ {
			mustInsert(t, s, newJob("q", nil))
		}
		var mu sync.Mutex
		seen := map[string]int{}
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					jobs, err := s.Lease(context.Background(), store.LeaseParams{
						Queue: "q", WorkerID: "w", Now: t0, Duration: time.Minute, Limit: 5,
					})
					if err != nil {
						t.Error(err)
						return
					}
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
	})
}
