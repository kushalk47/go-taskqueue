// Package leader elects one instance to run the scheduler and reaper. The
// production Locker is a Postgres session-level advisory lock, so a crashed
// leader releases the lock the moment its connection drops.
package leader

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Hold is a held lock. Lost is closed when the lock may no longer be held.
type Hold interface {
	Lost() <-chan struct{}
	Release(ctx context.Context)
}

// Locker tries to take a cluster-wide lock without blocking.
type Locker interface {
	TryAcquire(ctx context.Context) (Hold, bool, error)
}

// Elector runs a function only while this instance holds the lock.
type Elector struct {
	Locker        Locker
	RetryInterval time.Duration
	Log           *slog.Logger
	// OnChange is called with true when leadership is gained and false when it ends.
	OnChange func(leader bool)
}

// Run blocks until ctx ends. Whenever the lock is acquired it calls fn with a
// context that is cancelled when leadership is lost or ctx ends.
func (e *Elector) Run(ctx context.Context, fn func(ctx context.Context)) {
	log := e.Log
	if log == nil {
		log = slog.Default()
	}
	for ctx.Err() == nil {
		hold, ok, err := e.Locker.TryAcquire(ctx)
		if err != nil {
			log.WarnContext(ctx, "leader election failed", "err", err)
		}
		if !ok {
			sleep(ctx, e.RetryInterval)
			continue
		}
		log.InfoContext(ctx, "became leader")
		if e.OnChange != nil {
			e.OnChange(true)
		}
		runCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); fn(runCtx) }()
		select {
		case <-hold.Lost():
			log.WarnContext(ctx, "lost leadership")
		case <-done:
		case <-ctx.Done():
		}
		cancel()
		<-done
		hold.Release(context.WithoutCancel(ctx))
		if e.OnChange != nil {
			e.OnChange(false)
		}
	}
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// PostgresLocker takes pg_try_advisory_lock(Key) on a dedicated connection.
type PostgresLocker struct {
	Pool         *pgxpool.Pool
	Key          int64
	PingInterval time.Duration
}

// TryAcquire implements Locker.
func (l *PostgresLocker) TryAcquire(ctx context.Context) (Hold, bool, error) {
	pc, err := l.Pool.Acquire(ctx)
	if err != nil {
		return nil, false, err
	}
	// Hijack so the pool never hands this session to someone else while it
	// holds the lock; Release closes the connection, which also frees the lock.
	conn := pc.Hijack()
	var got bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, l.Key).Scan(&got); err != nil {
		_ = conn.Close(context.WithoutCancel(ctx))
		return nil, false, err
	}
	if !got {
		_ = conn.Close(context.WithoutCancel(ctx))
		return nil, false, nil
	}
	h := &pgHold{conn: conn, lost: make(chan struct{}), stop: make(chan struct{})}
	interval := l.PingInterval
	if interval <= 0 {
		interval = 2 * time.Second
	}
	h.wg.Add(1)
	go h.watch(interval)
	return h, true, nil
}

type pgHold struct {
	conn *pgx.Conn
	lost chan struct{}
	stop chan struct{}
	once sync.Once
	wg   sync.WaitGroup
}

func (h *pgHold) Lost() <-chan struct{} { return h.lost }

// watch pings the session; if it breaks, Postgres has dropped the lock.
func (h *pgHold) watch(interval time.Duration) {
	defer h.wg.Done()
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-h.stop:
			return
		case <-t.C:
			ctx, cancel := context.WithTimeout(context.Background(), interval)
			err := h.conn.Ping(ctx)
			cancel()
			if err != nil {
				close(h.lost)
				return
			}
		}
	}
}

func (h *pgHold) Release(ctx context.Context) {
	h.once.Do(func() {
		close(h.stop)
		h.wg.Wait()
		_ = h.conn.Close(ctx)
	})
}

// MemoryLocker is a process-local Locker for tests; share one value between
// several Electors to simulate several instances.
type MemoryLocker struct {
	mu   sync.Mutex
	held *memHold
}

// TryAcquire implements Locker.
func (l *MemoryLocker) TryAcquire(context.Context) (Hold, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.held != nil {
		return nil, false, nil
	}
	l.held = &memHold{l: l, lost: make(chan struct{})}
	return l.held, true, nil
}

// Break simulates the holder losing its lock (for example a network partition).
func (l *MemoryLocker) Break() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.held != nil {
		l.held.loseOnce.Do(func() { close(l.held.lost) })
		l.held = nil
	}
}

type memHold struct {
	l        *MemoryLocker
	lost     chan struct{}
	loseOnce sync.Once
}

func (h *memHold) Lost() <-chan struct{} { return h.lost }

func (h *memHold) Release(context.Context) {
	h.l.mu.Lock()
	defer h.l.mu.Unlock()
	if h.l.held == h {
		h.l.held = nil
	}
}
