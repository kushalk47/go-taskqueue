package leader

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestOnlyOneLeaderAtATime(t *testing.T) {
	locker := &MemoryLocker{}
	ctx, cancel := context.WithCancel(context.Background())
	var active, maxActive atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			(&Elector{Locker: locker, RetryInterval: time.Millisecond}).Run(ctx, func(ctx context.Context) {
				n := active.Add(1)
				for {
					m := maxActive.Load()
					if n <= m || maxActive.CompareAndSwap(m, n) {
						break
					}
				}
				<-ctx.Done()
				active.Add(-1)
			})
		}()
	}
	time.Sleep(100 * time.Millisecond)
	if got := active.Load(); got != 1 {
		t.Fatalf("active leaders = %d, want 1", got)
	}
	cancel()
	wg.Wait()
	if maxActive.Load() != 1 {
		t.Fatalf("saw %d concurrent leaders", maxActive.Load())
	}
}

func TestFailoverAfterLockLoss(t *testing.T) {
	locker := &MemoryLocker{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var starts atomic.Int32
	for i := 0; i < 2; i++ {
		go (&Elector{Locker: locker, RetryInterval: time.Millisecond}).Run(ctx, func(ctx context.Context) {
			starts.Add(1)
			<-ctx.Done()
		})
	}
	waitFor(t, func() bool { return starts.Load() == 1 })
	locker.Break() // leader's lock vanishes; its fn is cancelled, another instance takes over
	waitFor(t, func() bool { return starts.Load() == 2 })
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition not reached")
}
