// Command worker is an example worker built on pkg/worker. It handles a few
// demo job types so the compose stack has something to process.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/kushalk47/go-taskqueue/gen/taskqueue/v1"
	"github.com/kushalk47/go-taskqueue/internal/telemetry"
	"github.com/kushalk47/go-taskqueue/pkg/worker"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(log)
	if err := run(log); err != nil {
		log.Error("worker exited", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx := context.Background()
	shutdown, err := telemetry.Setup(ctx, "taskqueue-worker")
	if err != nil {
		return err
	}
	defer func() { _ = shutdown(context.WithoutCancel(ctx)) }()

	conn, err := grpc.NewClient(env("TQ_SERVER_ADDR", "localhost:50051"),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()))
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	concurrency, _ := strconv.Atoi(env("TQ_CONCURRENCY", "4"))
	w := worker.New(pb.NewTaskQueueServiceClient(conn), worker.Config{
		Queue: env("TQ_QUEUE", "default"), WorkerID: os.Getenv("TQ_WORKER_ID"),
		Concurrency: concurrency, Logger: log,
	})

	// echo: logs the payload.
	w.Handle("echo", func(ctx context.Context, j worker.Job) error {
		log.InfoContext(ctx, "echo", "job_id", j.ID, "payload", string(j.Payload))
		return nil
	})
	// sleep: payload {"ms": 500} simulates work.
	w.Handle("sleep", func(ctx context.Context, j worker.Job) error {
		var p struct{ MS int }
		if err := json.Unmarshal(j.Payload, &p); err != nil {
			return worker.Permanent(err) // retrying a malformed payload is pointless
		}
		select {
		case <-time.After(time.Duration(p.MS) * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	// flaky: fails about half the time, to exercise retries and the DLQ.
	w.Handle("flaky", func(context.Context, worker.Job) error {
		if rand.IntN(2) == 0 {
			return errors.New("simulated failure")
		}
		return nil
	})

	// Liveness endpoint for Kubernetes probes. The worker has no inbound
	// traffic, so "the process is up and serving" is the only meaningful signal.
	health := &http.Server{
		Addr:              env("TQ_HEALTH_ADDR", ":8081"),
		ReadHeaderTimeout: 5 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("ok"))
		}),
	}
	go func() {
		if err := health.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("health server", "err", err)
		}
	}()
	defer func() { _ = health.Close() }()

	return w.RunWithSignals(ctx)
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
