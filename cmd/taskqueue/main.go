// Command taskqueue runs the task queue server.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	pb "github.com/kushalk47/go-taskqueue/gen/taskqueue/v1"
	"github.com/kushalk47/go-taskqueue/internal/config"
	"github.com/kushalk47/go-taskqueue/internal/delayed"
	"github.com/kushalk47/go-taskqueue/internal/leader"
	"github.com/kushalk47/go-taskqueue/internal/metrics"
	"github.com/kushalk47/go-taskqueue/internal/migrate"
	"github.com/kushalk47/go-taskqueue/internal/queue"
	"github.com/kushalk47/go-taskqueue/internal/ratelimit"
	"github.com/kushalk47/go-taskqueue/internal/server"
	"github.com/kushalk47/go-taskqueue/internal/store"
	"github.com/kushalk47/go-taskqueue/internal/telemetry"
)

func main() {
	if err := run(); err != nil {
		slog.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.FromEnv()
	if err != nil {
		return err
	}
	var level slog.Level
	_ = level.UnmarshalText([]byte(cfg.LogLevel))
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownTracing, err := telemetry.Setup(ctx, "taskqueue-server")
	if err != nil {
		return fmt.Errorf("telemetry: %w", err)
	}
	defer func() { _ = shutdownTracing(context.WithoutCancel(ctx)) }()

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	m := metrics.New(reg)

	var (
		st      store.Store
		dl      delayed.Scheduler
		limiter ratelimit.Limiter
		locker  leader.Locker
		ready   = func(context.Context) error { return nil }
	)
	if cfg.Memory {
		log.Warn("running with in-memory storage: data is lost on exit and only one instance is possible")
		st, dl, limiter, locker = store.NewMemory(), delayed.NewMemory(), ratelimit.NewMemory(nil), &leader.MemoryLocker{}
	} else {
		pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
		if err != nil {
			return fmt.Errorf("postgres: %w", err)
		}
		defer pool.Close()
		if err := waitFor(ctx, "postgres", pool.Ping); err != nil {
			return err
		}
		if err := migrate.Up(ctx, pool); err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
		opt, err := redis.ParseURL(cfg.RedisURL)
		if err != nil {
			return fmt.Errorf("redis url: %w", err)
		}
		rdb := redis.NewClient(opt)
		defer func() { _ = rdb.Close() }()
		st = store.NewPostgres(pool)
		dl = delayed.NewRedis(rdb, "tq:delayed")
		limiter = ratelimit.NewRedis(rdb, "tq:rl:")
		locker = &leader.PostgresLocker{Pool: pool, Key: cfg.LeaderKey}
		// Redis is only a scheduling index: the server stays ready without it.
		ready = pool.Ping
	}

	svc := queue.NewService(cfg.Queue, queue.Deps{Store: st, Delayed: dl, Limiter: limiter, Metrics: m, Log: log})
	metrics.RegisterQueueDepth(reg, svc.StoreStats, 5*time.Second)

	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.GRPCAddr)
	if err != nil {
		return err
	}
	grpcSrv := grpc.NewServer(grpc.StatsHandler(otelgrpc.NewServerHandler()))
	pb.RegisterTaskQueueServiceServer(grpcSrv, server.New(svc))
	hs := health.NewServer()
	healthpb.RegisterHealthServer(grpcSrv, hs)
	reflection.Register(grpcSrv)

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		rctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := ready(rctx); err != nil {
			http.Error(w, "not ready: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ready"))
	})
	httpSrv := &http.Server{Addr: cfg.HTTPAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	errc := make(chan error, 2)
	go func() { log.Info("grpc listening", "addr", cfg.GRPCAddr); errc <- grpcSrv.Serve(lis) }()
	go func() {
		log.Info("http listening", "addr", cfg.HTTPAddr)
		if err := httpSrv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			errc <- err
		}
	}()

	// Only the instance holding the advisory lock promotes delayed jobs and
	// reaps expired leases; every instance serves the API.
	elector := &leader.Elector{
		Locker: locker, RetryInterval: 2 * time.Second, Log: log,
		OnChange: func(isLeader bool) {
			if isLeader {
				m.Leader.Set(1)
			} else {
				m.Leader.Set(0)
			}
		},
	}
	maintDone := make(chan struct{})
	go func() {
		defer close(maintDone)
		elector.Run(ctx, func(ctx context.Context) { svc.RunMaintenance(ctx, cfg.Maintenance) })
	}()

	select {
	case <-ctx.Done():
		log.Info("shutting down")
	case err := <-errc:
		stop()
		log.Error("server error", "err", err)
	}

	hs.Shutdown()
	svc.Shutdown()
	stopped := make(chan struct{})
	go func() { grpcSrv.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(cfg.ShutdownTimeout):
		log.Warn("graceful stop timed out; forcing")
		grpcSrv.Stop()
	}
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(sctx)
	<-maintDone
	return nil
}

func waitFor(ctx context.Context, name string, ping func(context.Context) error) error {
	var err error
	for i := 0; i < 30; i++ {
		if err = ping(ctx); err == nil {
			return nil
		}
		slog.Warn("waiting for dependency", "name", name, "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	return fmt.Errorf("%s not reachable: %w", name, err)
}
