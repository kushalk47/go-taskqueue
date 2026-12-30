// Package worker is the SDK for processing jobs: a bounded worker pool that
// long-polls the server, runs handlers, acks or nacks, and shuts down
// gracefully.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"runtime/debug"
	"sync"
	"syscall"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/kushalk47/go-taskqueue/gen/taskqueue/v1"
)

// Job is what a handler receives.
type Job struct {
	ID          string
	Queue       string
	Type        string
	Payload     []byte
	Priority    int32
	Attempt     int32 // 1 on the first delivery
	MaxAttempts int32
}

// Handler processes one job. Returning nil acks it, an error nacks it (the
// server retries with backoff), and Permanent(err) dead-letters it at once.
// The context carries the trace of the Enqueue call and is cancelled only
// when the shutdown grace period runs out.
type Handler func(ctx context.Context, j Job) error

// Config configures a Worker.
type Config struct {
	Queue    string
	WorkerID string
	// Concurrency is the maximum number of jobs processed at once. Default 4.
	Concurrency int
	// LeaseDuration is how long a job is owned before it can be redelivered.
	// Handlers must finish within it. Default 30s.
	LeaseDuration time.Duration
	// PollWait is the long-poll duration of each Lease call. Default 10s.
	PollWait time.Duration
	// ShutdownTimeout is how long in-flight jobs may keep running after the
	// context is cancelled. Default 30s.
	ShutdownTimeout time.Duration
	Logger          *slog.Logger
}

// Worker pulls jobs from a queue and runs handlers.
type Worker struct {
	client   pb.TaskQueueServiceClient
	cfg      Config
	handlers map[string]Handler
	tracer   trace.Tracer
}

// New creates a Worker.
func New(client pb.TaskQueueServiceClient, cfg Config) *Worker {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 4
	}
	if cfg.LeaseDuration <= 0 {
		cfg.LeaseDuration = 30 * time.Second
	}
	if cfg.PollWait <= 0 {
		cfg.PollWait = 10 * time.Second
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 30 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.WorkerID == "" {
		host, _ := os.Hostname()
		cfg.WorkerID = fmt.Sprintf("%s-%d", host, os.Getpid())
	}
	return &Worker{
		client: client, cfg: cfg, handlers: map[string]Handler{},
		tracer: otel.Tracer("github.com/kushalk47/go-taskqueue/worker"),
	}
}

// Handle registers the handler for a job type. Call it before Run.
func (w *Worker) Handle(jobType string, h Handler) { w.handlers[jobType] = h }

type permanentError struct{ err error }

func (e permanentError) Error() string { return e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

// Permanent wraps err so the job is dead-lettered without further retries.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err}
}

// RunWithSignals runs the worker until SIGINT or SIGTERM, then drains.
func (w *Worker) RunWithSignals(ctx context.Context) error {
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return w.Run(ctx)
}

// Run processes jobs until ctx is cancelled. It then stops leasing, waits up
// to ShutdownTimeout for in-flight jobs, and nacks any that are still running
// so they are retried promptly instead of waiting for their lease to expire.
func (w *Worker) Run(ctx context.Context) error {
	log := w.cfg.Logger.With("worker_id", w.cfg.WorkerID, "queue", w.cfg.Queue)
	hardCtx, hardCancel := context.WithCancel(context.WithoutCancel(ctx))
	defer hardCancel()

	sem := make(chan struct{}, w.cfg.Concurrency)
	var wg sync.WaitGroup
	log.Info("worker started", "concurrency", w.cfg.Concurrency)

poll:
	for ctx.Err() == nil {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			break poll
		}
		n := 1
	grab:
		for n < w.cfg.Concurrency {
			select {
			case sem <- struct{}{}:
				n++
			default:
				break grab
			}
		}
		jobs, err := w.lease(ctx, n)
		for i := len(jobs); i < n; i++ {
			<-sem
		}
		if err != nil {
			if ctx.Err() == nil {
				log.Error("lease failed", "err", err)
				sleep(ctx, time.Second)
			}
			continue
		}
		for _, j := range jobs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				w.process(hardCtx, j)
			}()
		}
	}

	log.Info("draining in-flight jobs", "timeout", w.cfg.ShutdownTimeout)
	drained := make(chan struct{})
	go func() { wg.Wait(); close(drained) }()
	select {
	case <-drained:
		log.Info("worker stopped cleanly")
		return nil
	case <-time.After(w.cfg.ShutdownTimeout):
		log.Warn("shutdown timeout reached; cancelling running jobs")
		hardCancel()
		<-drained
		return errors.New("shutdown timeout: some jobs were cancelled")
	}
}

func (w *Worker) lease(ctx context.Context, n int) ([]*pb.Job, error) {
	rctx, cancel := context.WithTimeout(ctx, w.cfg.PollWait+15*time.Second)
	defer cancel()
	resp, err := w.client.Lease(rctx, &pb.LeaseRequest{
		Queue: w.cfg.Queue, WorkerId: w.cfg.WorkerID, MaxJobs: int32(n),
		LeaseDuration: durationpb.New(w.cfg.LeaseDuration), Wait: durationpb.New(w.cfg.PollWait),
	})
	if err != nil {
		return nil, err
	}
	return resp.GetJobs(), nil
}

func (w *Worker) process(ctx context.Context, pj *pb.Job) {
	log := w.cfg.Logger.With("job_id", pj.GetId(), "type", pj.GetType(), "attempt", pj.GetAttempts())

	// Continue the trace that was active when the job was enqueued.
	parent := otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier(pj.GetTraceContext()))
	ctx, span := w.tracer.Start(parent, "process "+pj.GetType(), trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "taskqueue"),
			attribute.String("messaging.destination.name", pj.GetQueue()),
			attribute.String("messaging.message.id", pj.GetId()),
			attribute.Int("taskqueue.attempt", int(pj.GetAttempts())),
		))
	defer span.End()

	err := w.run(ctx, pj)

	// Settle even if shutdown cancelled ctx: the server must hear the outcome.
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err == nil {
		if _, aerr := w.client.Ack(sctx, &pb.AckRequest{JobId: pj.GetId(), LeaseToken: pj.GetLeaseToken()}); aerr != nil {
			span.RecordError(aerr)
			log.Error("ack failed; job will be redelivered", "err", aerr)
		}
		return
	}
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
	var perm permanentError
	_, nerr := w.client.Nack(sctx, &pb.NackRequest{
		JobId: pj.GetId(), LeaseToken: pj.GetLeaseToken(), Error: err.Error(), Permanent: errors.As(err, &perm),
	})
	if nerr != nil {
		log.Error("nack failed; job will be redelivered", "err", nerr)
		return
	}
	log.Warn("job failed", "err", err, "permanent", errors.As(err, &perm))
}

func (w *Worker) run(ctx context.Context, pj *pb.Job) (err error) {
	h, ok := w.handlers[pj.GetType()]
	if !ok {
		return Permanent(fmt.Errorf("no handler registered for job type %q", pj.GetType()))
	}
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panic: %v\n%s", r, debug.Stack())
		}
	}()
	return h(ctx, Job{
		ID: pj.GetId(), Queue: pj.GetQueue(), Type: pj.GetType(), Payload: pj.GetPayload(),
		Priority: pj.GetPriority(), Attempt: pj.GetAttempts(), MaxAttempts: pj.GetMaxAttempts(),
	})
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
