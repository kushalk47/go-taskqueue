package queue_test

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/kushalk47/go-taskqueue/internal/delayed"
	"github.com/kushalk47/go-taskqueue/internal/metrics"
	"github.com/kushalk47/go-taskqueue/internal/queue"
	"github.com/kushalk47/go-taskqueue/internal/store"
)

func benchService() *queue.Service {
	return queue.NewService(queue.DefaultConfig(), queue.Deps{
		Store: store.NewMemory(), Delayed: delayed.NewMemory(),
		Metrics: metrics.New(prometheus.NewRegistry()),
	})
}

// BenchmarkLeaseAck measures lease + ack of one job through the full service
// path on the in-memory store, against a queue that already holds 10k jobs.
func BenchmarkLeaseAck(b *testing.B) {
	svc := benchService()
	ctx := context.Background()
	for i := 0; i < 10_000; i++ {
		if _, _, err := svc.Enqueue(ctx, queue.EnqueueRequest{Queue: "bench", Type: "t", Priority: int32(i % 10)}); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		jobs, err := svc.Lease(ctx, queue.LeaseRequest{Queue: "bench", Max: 1})
		if err != nil || len(jobs) != 1 {
			b.Fatalf("lease: %v %d", err, len(jobs))
		}
		if err := svc.Ack(ctx, jobs[0].ID, jobs[0].LeaseToken); err != nil {
			b.Fatal(err)
		}
		// Keep the backlog steady so every iteration leases from a full heap.
		if _, _, err := svc.Enqueue(ctx, queue.EnqueueRequest{Queue: "bench", Type: "t", Priority: int32(i % 10)}); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkLeaseParallel measures concurrent lease throughput.
func BenchmarkLeaseParallel(b *testing.B) {
	svc := benchService()
	ctx := context.Background()
	for i := 0; i < b.N+1000; i++ {
		if _, _, err := svc.Enqueue(ctx, queue.EnqueueRequest{Queue: "bench", Type: "t"}); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := svc.Lease(ctx, queue.LeaseRequest{Queue: "bench", Max: 1}); err != nil {
				b.Error(err)
				return
			}
		}
	})
}
