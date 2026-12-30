package server_test

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/kushalk47/go-taskqueue/gen/taskqueue/v1"
	"github.com/kushalk47/go-taskqueue/internal/delayed"
	"github.com/kushalk47/go-taskqueue/internal/job"
	"github.com/kushalk47/go-taskqueue/internal/metrics"
	"github.com/kushalk47/go-taskqueue/internal/queue"
	"github.com/kushalk47/go-taskqueue/internal/server"
	"github.com/kushalk47/go-taskqueue/internal/store"
	"github.com/kushalk47/go-taskqueue/pkg/worker"
)

func start(t *testing.T) (pb.TaskQueueServiceClient, *queue.Service) {
	t.Helper()
	cfg := queue.DefaultConfig()
	cfg.DefaultMaxAttempts = 2
	cfg.PollInterval = 10 * time.Millisecond
	cfg.Backoff = job.Backoff{Base: 10 * time.Millisecond, Max: 20 * time.Millisecond}
	svc := queue.NewService(cfg, queue.Deps{
		Store: store.NewMemory(), Delayed: delayed.NewMemory(), Metrics: metrics.New(prometheus.NewRegistry()),
	})
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(grpc.StatsHandler(otelgrpc.NewServerHandler()))
	pb.RegisterTaskQueueServiceServer(srv, server.New(svc))
	go func() { _ = srv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { svc.Shutdown(); _ = conn.Close(); srv.Stop() })

	// Maintenance (promotion of retries) runs in the background like the leader would.
	mctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	mc := queue.DefaultMaintenance()
	mc.PromoteInterval, mc.ReapInterval = 10*time.Millisecond, 20*time.Millisecond
	go svc.RunMaintenance(mctx, mc)
	return pb.NewTaskQueueServiceClient(conn), svc
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestGRPCRoundTrip(t *testing.T) {
	c, _ := start(t)
	ctx := context.Background()
	enq, err := c.Enqueue(ctx, &pb.EnqueueRequest{Queue: "q", Type: "t", Payload: []byte("p"), IdempotencyKey: "k"})
	if err != nil {
		t.Fatal(err)
	}
	dup, _ := c.Enqueue(ctx, &pb.EnqueueRequest{Queue: "q", Type: "t", IdempotencyKey: "k"})
	if !dup.Deduplicated || dup.Job.Id != enq.Job.Id {
		t.Fatalf("expected dedup, got %+v", dup)
	}
	lr, err := c.Lease(ctx, &pb.LeaseRequest{Queue: "q", WorkerId: "w", LeaseDuration: durationpb.New(time.Minute)})
	if err != nil || len(lr.Jobs) != 1 || lr.Jobs[0].LeaseToken == "" {
		t.Fatalf("lease: %v %+v", err, lr)
	}
	got, _ := c.GetJob(ctx, &pb.GetJobRequest{Id: enq.Job.Id})
	if got.Job.Status != pb.JobStatus_JOB_STATUS_LEASED || got.Job.LeaseToken != "" {
		t.Fatalf("GetJob must not leak the lease token: %+v", got.Job)
	}
	if _, err := c.Ack(ctx, &pb.AckRequest{JobId: enq.Job.Id, LeaseToken: "wrong"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("wrong token code = %v", status.Code(err))
	}
	if _, err := c.Ack(ctx, &pb.AckRequest{JobId: enq.Job.Id, LeaseToken: lr.Jobs[0].LeaseToken}); err != nil {
		t.Fatal(err)
	}
	st, _ := c.GetQueueStats(ctx, &pb.GetQueueStatsRequest{Queue: "q"})
	if st.Queues[0].Succeeded != 1 {
		t.Fatalf("stats = %+v", st)
	}
	if _, err := c.GetJob(ctx, &pb.GetJobRequest{Id: "nope"}); status.Code(err) != codes.NotFound {
		t.Fatalf("code = %v", status.Code(err))
	}
	if _, err := c.Enqueue(ctx, &pb.EnqueueRequest{Queue: "bad queue", Type: "t"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("code = %v", status.Code(err))
	}
}

func TestWorkerProcessesRetriesAndDeadLetters(t *testing.T) {
	c, _ := start(t)
	ctx := context.Background()
	var flakyCalls atomic.Int32
	w := worker.New(c, worker.Config{Queue: "q", Concurrency: 3, PollWait: 200 * time.Millisecond, ShutdownTimeout: 2 * time.Second})
	w.Handle("ok", func(context.Context, worker.Job) error { return nil })
	w.Handle("flaky", func(_ context.Context, j worker.Job) error {
		if flakyCalls.Add(1) < 2 {
			return errors.New("transient")
		}
		return nil
	})
	w.Handle("bad", func(context.Context, worker.Job) error { return worker.Permanent(errors.New("invalid input")) })
	w.Handle("panics", func(context.Context, worker.Job) error { panic("boom") })

	wctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w.Run(wctx) }()

	ids := map[string]string{}
	for _, typ := range []string{"ok", "flaky", "bad", "panics", "unknown"} {
		r, err := c.Enqueue(ctx, &pb.EnqueueRequest{Queue: "q", Type: typ})
		if err != nil {
			t.Fatal(err)
		}
		ids[typ] = r.Job.Id
	}
	want := map[string]pb.JobStatus{
		"ok": pb.JobStatus_JOB_STATUS_SUCCEEDED, "flaky": pb.JobStatus_JOB_STATUS_SUCCEEDED,
		"bad": pb.JobStatus_JOB_STATUS_DEAD, "panics": pb.JobStatus_JOB_STATUS_DEAD, "unknown": pb.JobStatus_JOB_STATUS_DEAD,
	}
	for typ, st := range want {
		eventually(t, typ+" -> "+st.String(), func() bool {
			r, _ := c.GetJob(ctx, &pb.GetJobRequest{Id: ids[typ]})
			return r.GetJob().GetStatus() == st
		})
	}
	if n := flakyCalls.Load(); n != 2 {
		t.Errorf("flaky handler ran %d times, want 2", n)
	}
	if r, _ := c.GetJob(ctx, &pb.GetJobRequest{Id: ids["bad"]}); r.Job.Attempts != 1 {
		t.Errorf("permanent failure retried: attempts=%d", r.Job.Attempts)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
}

func TestWorkerConcurrencyLimitAndGracefulDrain(t *testing.T) {
	c, _ := start(t)
	ctx := context.Background()
	const limit = 3
	var running, peak, finished atomic.Int32
	release := make(chan struct{})
	w := worker.New(c, worker.Config{Queue: "q", Concurrency: limit, PollWait: 100 * time.Millisecond, ShutdownTimeout: 5 * time.Second})
	w.Handle("slow", func(context.Context, worker.Job) error {
		n := running.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		<-release
		running.Add(-1)
		finished.Add(1)
		return nil
	})
	for i := 0; i < 8; i++ {
		if _, err := c.Enqueue(ctx, &pb.EnqueueRequest{Queue: "q", Type: "slow"}); err != nil {
			t.Fatal(err)
		}
	}
	wctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w.Run(wctx) }()
	eventually(t, "pool saturated", func() bool { return running.Load() == limit })
	time.Sleep(50 * time.Millisecond)
	if peak.Load() != limit {
		t.Fatalf("peak concurrency %d, want %d", peak.Load(), limit)
	}

	cancel() // SIGTERM equivalent: stop leasing, let the 3 running jobs finish
	select {
	case <-done:
		t.Fatal("Run returned before in-flight jobs finished")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
	if finished.Load() != limit {
		t.Fatalf("finished %d jobs, want exactly the %d in flight", finished.Load(), limit)
	}
	st, _ := c.GetQueueStats(ctx, &pb.GetQueueStatsRequest{Queue: "q"})
	if st.Queues[0].Succeeded != limit || st.Queues[0].Pending != 8-limit {
		t.Fatalf("stats = %+v", st.Queues[0])
	}
}

func TestTraceContextReachesWorkerSpan(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(sdktrace.NewTracerProvider())
	})

	c, _ := start(t)
	ctx, span := tp.Tracer("test").Start(context.Background(), "producer")
	if _, err := c.Enqueue(ctx, &pb.EnqueueRequest{Queue: "q", Type: "t"}); err != nil {
		t.Fatal(err)
	}
	span.End()

	w := worker.New(c, worker.Config{Queue: "q", PollWait: 100 * time.Millisecond})
	handled := make(chan struct{})
	w.Handle("t", func(context.Context, worker.Job) error { close(handled); return nil })
	wctx, cancel := context.WithCancel(context.Background())
	go func() { _ = w.Run(wctx) }()
	<-handled
	cancel()

	eventually(t, "worker span", func() bool {
		for _, s := range rec.Ended() {
			if s.Name() == "process t" {
				return s.Parent().TraceID() == span.SpanContext().TraceID()
			}
		}
		return false
	})
}
