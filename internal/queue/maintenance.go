package queue

import (
	"context"
	"time"
)

// MaintenanceConfig sets how often the leader-only loops run.
type MaintenanceConfig struct {
	PromoteInterval   time.Duration // Redis delayed set -> pending
	ReapInterval      time.Duration // expired leases -> retry / DLQ
	ReconcileInterval time.Duration // Postgres sweep for scheduled jobs Redis lost
	ReconcileGrace    time.Duration // only sweep jobs overdue by this much
	BatchSize         int
}

// DefaultMaintenance returns the default intervals.
func DefaultMaintenance() MaintenanceConfig {
	return MaintenanceConfig{
		PromoteInterval: 500 * time.Millisecond, ReapInterval: 5 * time.Second,
		ReconcileInterval: 30 * time.Second, ReconcileGrace: 10 * time.Second, BatchSize: 500,
	}
}

// PromoteDue moves delayed jobs whose time has come to pending.
func (s *Service) PromoteDue(ctx context.Context, batch int) (int, error) {
	total := 0
	for {
		now := s.now()
		ids, err := s.delayed.Due(ctx, now, batch)
		if err != nil || len(ids) == 0 {
			return total, err
		}
		queues, err := s.store.Promote(ctx, ids, now)
		if err != nil {
			return total, err
		}
		// Stale ids (already promoted, or retried since) are dropped too.
		if err := s.delayed.Remove(ctx, ids...); err != nil {
			return total, err
		}
		for _, q := range queues {
			s.notify.notify(q)
		}
		total += len(queues)
		s.metrics.MaintenanceOp.WithLabelValues("promote").Add(float64(len(queues)))
		if len(ids) < batch {
			return total, nil
		}
	}
}

// Reconcile promotes scheduled jobs that are overdue in Postgres but were
// never promoted from Redis (for example after a Redis flush).
func (s *Service) Reconcile(ctx context.Context, grace time.Duration, batch int) (int, error) {
	total := 0
	for {
		now := s.now()
		ids, err := s.store.ScheduledBefore(ctx, now.Add(-grace), batch)
		if err != nil || len(ids) == 0 {
			return total, err
		}
		queues, err := s.store.Promote(ctx, ids, now)
		if err != nil {
			return total, err
		}
		for _, q := range queues {
			s.notify.notify(q)
		}
		total += len(queues)
		s.metrics.MaintenanceOp.WithLabelValues("reconcile").Add(float64(len(queues)))
		if len(ids) < batch || len(queues) == 0 {
			return total, nil
		}
	}
}

// ReapExpired finds leases that ran out and either schedules a retry or
// dead-letters the job when its attempts are used up.
func (s *Service) ReapExpired(ctx context.Context, batch int) (int, error) {
	jobs, err := s.store.ExpiredLeases(ctx, s.now(), batch)
	if err != nil {
		return 0, err
	}
	reaped := 0
	for _, j := range jobs {
		_, _, err := s.fail(ctx, j, "lease expired", false, "lease_expired")
		switch {
		case err == nil:
			reaped++
			s.metrics.LeaseExpired.WithLabelValues(j.Queue).Inc()
		case isLeaseLost(err):
			// The worker settled it just before us.
		default:
			return reaped, err
		}
	}
	s.metrics.MaintenanceOp.WithLabelValues("reap").Add(float64(reaped))
	return reaped, nil
}

// RunMaintenance runs the scheduler and reaper until ctx ends. Only one
// instance should run it at a time: see the leader package.
func (s *Service) RunMaintenance(ctx context.Context, c MaintenanceConfig) {
	promote := time.NewTicker(c.PromoteInterval)
	reap := time.NewTicker(c.ReapInterval)
	reconcile := time.NewTicker(c.ReconcileInterval)
	defer promote.Stop()
	defer reap.Stop()
	defer reconcile.Stop()
	for {
		var err error
		var op string
		select {
		case <-ctx.Done():
			return
		case <-promote.C:
			op = "promote"
			_, err = s.PromoteDue(ctx, c.BatchSize)
		case <-reap.C:
			op = "reap"
			_, err = s.ReapExpired(ctx, c.BatchSize)
		case <-reconcile.C:
			op = "reconcile"
			_, err = s.Reconcile(ctx, c.ReconcileGrace, c.BatchSize)
		}
		if err != nil && ctx.Err() == nil {
			s.log.ErrorContext(ctx, "maintenance failed", "op", op, "err", err)
		}
	}
}
