# go-taskqueue

A distributed task queue in Go. Producers and workers talk to the server over gRPC; Postgres is the source of truth for jobs, and Redis is used for delayed-job scheduling and rate limiting.

- **At-least-once delivery** with lease (visibility) timeouts, a reaper for crashed workers, retries with exponential backoff and jitter, and a dead-letter queue.
- **Idempotent enqueue** via idempotency keys, plus job **priorities**.
- **Long-poll `Lease`**, so workers get jobs immediately without hot-looping.
- **Leader election** with a Postgres advisory lock: any number of server instances serve the API, exactly one runs the scheduler and reaper.
- **Worker SDK** (`pkg/worker`) with a bounded pool, panic recovery, trace propagation and graceful shutdown on SIGTERM.
- **Observability**: Prometheus metrics, OpenTelemetry traces propagated from `Enqueue` into the worker span, structured `slog` JSON logs, a Grafana dashboard.
- **Deploy**: distroless Dockerfile, docker-compose, Kubernetes manifests and a Helm chart (smoke-tested on kind in CI).

## Architecture

```mermaid
flowchart LR
    P[Producer] -- Enqueue --> S1[Server instance 1]
    W[Worker SDK] -- Lease / Ack / Nack --> S2[Server instance 2]
    S1 & S2 --> PG[(Postgres<br/>jobs, source of truth)]
    S1 & S2 --> R[(Redis<br/>delayed set, rate limits)]
    S1 -. advisory lock .-> PG
    S2 -. advisory lock .-> PG
    L{{Leader}} -- promote due jobs --> R
    L -- reap expired leases --> PG
    S1 & S2 -- /metrics --> Prom[Prometheus] --> G[Grafana]
```

Job lifecycle:

```mermaid
stateDiagram-v2
    [*] --> pending: Enqueue
    [*] --> scheduled: Enqueue with delay
    scheduled --> pending: leader promotes at run_at
    pending --> leased: Lease (FOR UPDATE SKIP LOCKED)
    leased --> succeeded: Ack
    leased --> scheduled: Nack or lease expiry, attempts left (backoff)
    leased --> dead: Nack permanent, or attempts exhausted
    succeeded --> [*]
    dead --> [*]: dead-letter queue
```

### How it works

| Concern | Mechanism |
| --- | --- |
| Leasing | One statement: `SELECT ... WHERE status='pending' ORDER BY priority DESC, run_at, created_at FOR UPDATE SKIP LOCKED` feeding an `UPDATE ... RETURNING`. Concurrent workers and server instances skip rows another transaction holds instead of blocking, so no job is leased twice. |
| Stale workers | Each lease gets a random token. `Ack`/`Nack`/reaper updates only apply `WHERE lease_token = $token AND status = 'leased'`, so a worker whose lease already expired and was reassigned cannot settle the job. |
| Redelivery | The leader's reaper finds `leased` jobs past `lease_expires_at` and treats them as failed attempts (retry with backoff, or DLQ when `attempts >= max_attempts`). |
| Backoff | `min(base * 2^(attempt-1), max)` with "equal jitter" (uniform in `[d/2, d]`), so a burst of failures does not retry in lockstep. |
| Delayed jobs and retries | Stored in Postgres as `scheduled` and indexed in a Redis sorted set (score = run time). The leader polls the set, promotes due jobs to `pending` in Postgres, then removes them from Redis. |
| Redis loss | Redis is only an index. A reconcile sweep in the leader promotes `scheduled` jobs that are overdue in Postgres but missing from Redis; `Enqueue` also succeeds if the Redis write fails. |
| Idempotency | Partial unique index on `(queue, idempotency_key)`; `INSERT ... ON CONFLICT DO NOTHING` then read the winner. Repeats return the original job with `deduplicated=true`. |
| Rate limiting | Optional per-queue token bucket on `Lease`, implemented as a Lua script in Redis (using Redis `TIME`, so instances with skewed clocks agree). Unused tokens are refunded. |
| Leader election | `pg_try_advisory_lock` on a dedicated connection that is pinged; if the session dies Postgres drops the lock and another instance takes over within a few seconds. |
| Long poll | `Lease` waits on an in-process wakeup channel plus a short poll interval (for work enqueued through other instances). |

## Running it

### Docker Compose

Needs Docker.

```bash
docker compose up --build         # postgres, redis, server, 2 workers, prometheus, grafana
```

- gRPC `localhost:50051`, metrics `localhost:9090/metrics`
- Prometheus `localhost:9091`, Grafana `localhost:3000` (dashboard "Task queue", anonymous access, local use only)

```bash
go build -o bin/ ./cmd/...
./bin/tqctl enqueue -type echo -payload hello -count 5
./bin/tqctl enqueue -type flaky -count 20 -max-attempts 2   # exercises retries and the DLQ
./bin/tqctl enqueue -type echo -delay 10s -payload later    # goes through the Redis delayed set
./bin/tqctl enqueue -type echo -key order-42                # run twice: second call is deduplicated
./bin/tqctl stats
```

### Without Docker

```bash
TQ_STORAGE=memory go run ./cmd/taskqueue    # in-memory, single instance, data lost on exit
go run ./cmd/worker                         # in another terminal
```

Or point `TQ_DATABASE_URL` and `TQ_REDIS_URL` at your own Postgres and Redis (see `.env.example`); migrations run at startup.

### Kubernetes

The Helm chart lives in `deploy/helm/taskqueue` (plain manifests for `kubectl apply -k` are in `deploy/k8s`).

```bash
kubectl create secret generic taskqueue-secrets \
  --from-literal=database-url='postgres://...' --from-literal=redis-url='redis://...'
helm install tq deploy/helm/taskqueue --set existingSecret=taskqueue-secrets --set worker.enabled=true
```

#### Try it on kind

Needs Docker, [kind](https://kind.sigs.k8s.io), kubectl and Helm.

```bash
make kind-up        # two-node kind cluster
make deploy-kind    # build both images, load them into kind, install Postgres + Redis + the chart
make smoke          # port-forward the Service, enqueue a job over gRPC, wait for a worker to finish it
make kind-down
make helm-lint      # helm lint + template, plus kubeconform when installed (no cluster needed)
```

`deploy/kind/` holds the kind cluster config, throwaway Postgres and Redis manifests (emptyDir, test-only credentials) and the chart values used for the test cluster. CI runs the same targets in a `kind` job (`helm/kind-action`); a separate `helm` job runs `helm lint`, `helm template` and `kubeconform -strict` against the rendered chart.

```mermaid
flowchart LR
    subgraph kind cluster
        direction LR
        C[smoke test<br/>via port-forward] -- Enqueue / GetJob --> SVC[Service]
        SVC --> SRV[server Deployment<br/>2 pods]
        WRK[worker Deployment<br/>2 pods] -- Lease / Ack --> SVC
        SRV --> PG[(Postgres)]
        SRV --> RD[(Redis)]
        HPA1[HPA] -.-> SRV
        HPA2[HPA] -.-> WRK
        PDB[PDBs] -.-> SRV
        PDB -.-> WRK
    end
```

#### Chart design decisions

| Decision | Why |
| --- | --- |
| Separate server and worker Deployments | They scale on different signals and the worker image is the part users replace with their own handlers (`worker.image.*`). Both have their own HPA (CPU) and PodDisruptionBudget. |
| Secret holds only the connection strings | `existingSecret` references one you manage; the inline `databaseUrl`/`redisUrl` path exists for trying the chart out and is `required`, so an install without either fails at template time instead of crash-looping. |
| ConfigMap checksum annotation | A config change rolls the server pods. |
| Server probes: `/healthz` (liveness, startup) and `/readyz` (readiness) | `/readyz` checks Postgres, so a pod that lost its database leaves the Service endpoints without being restarted. |
| Worker probes: `/healthz` on `TQ_HEALTH_ADDR` (default `:8081`) | Workers take no inbound traffic, so the check only says the process is serving. |
| Headless Service next to the ClusterIP one | gRPC multiplexes over one connection, so a ClusterIP balances per connection, not per call; clients that want per-call balancing dial the headless name with `round_robin`. |
| `maxUnavailable: 0` rolling update, slow HPA scale-down | Server rollouts never drop capacity. Workers drain in-flight jobs on SIGTERM, so scale-down is delayed (5 min stabilization) and `terminationGracePeriodSeconds` exceeds the drain timeout. |
| Non-root, read-only root filesystem, all capabilities dropped | Possible because the images are distroless static binaries. |

Not covered: the kind job does not install metrics-server, so the HPAs are disabled there (their manifests are schema-validated, but no scaling behaviour was exercised), and the chart has no NetworkPolicy or Ingress.

## Using the SDK

```go
conn, _ := grpc.NewClient("taskqueue:50051",
    grpc.WithTransportCredentials(insecure.NewCredentials()),
    grpc.WithStatsHandler(otelgrpc.NewClientHandler()))
client := pb.NewTaskQueueServiceClient(conn)

// Producer
client.Enqueue(ctx, &pb.EnqueueRequest{
    Queue: "emails", Type: "email.send", Payload: body,
    Priority: 5, IdempotencyKey: "order-42-receipt",
})

// Worker
w := worker.New(client, worker.Config{Queue: "emails", Concurrency: 8})
w.Handle("email.send", func(ctx context.Context, j worker.Job) error {
    if err := send(ctx, j.Payload); err != nil {
        return err                       // retried with backoff
    }
    return nil                           // acked
    // return worker.Permanent(err)      // straight to the DLQ
})
w.RunWithSignals(ctx) // on SIGTERM: stop leasing, finish in-flight jobs (up to ShutdownTimeout)
```

Handlers must be idempotent: delivery is at-least-once, so a job can run twice (for example when a worker is killed after finishing but before the ack lands).

### API

| RPC | Purpose |
| --- | --- |
| `Enqueue` | Store a job (optional delay, priority, max attempts, idempotency key). |
| `Lease` | Long-poll for up to `max_jobs` ready jobs; returns lease tokens. |
| `Ack` | Mark a leased job done (repeating the same ack is a no-op). |
| `Nack` | Report a failure; retried with backoff or dead-lettered (`permanent` skips retries). |
| `GetJob` | Look up one job. |
| `GetQueueStats` | Per-queue counts by status; `dead` is the DLQ size. |

The schema is in `proto/taskqueue/v1/taskqueue.proto`; generated code is checked in under `gen/` (`make proto` regenerates it, CI verifies it is current).

## Configuration

Environment variables, defaults in parentheses: `TQ_GRPC_ADDR` (`:50051`), `TQ_HTTP_ADDR` (`:9090`), `TQ_DATABASE_URL`, `TQ_REDIS_URL`, `TQ_STORAGE` (`postgres`, or `memory`), `TQ_MAX_ATTEMPTS` (5), `TQ_DEFAULT_LEASE` (30s), `TQ_BACKOFF_BASE` (2s), `TQ_BACKOFF_MAX` (1h), `TQ_LEASE_RATE` (0 = unlimited), `TQ_LEASE_BURST` (100), `TQ_QUEUE_RATES` (`emails=50,reports=5`), `TQ_REAP_INTERVAL` (5s), `TQ_PROMOTE_INTERVAL` (500ms), `TQ_SHUTDOWN_TIMEOUT` (20s), `TQ_LOG_LEVEL`. Tracing is exported over OTLP/gRPC when `OTEL_EXPORTER_OTLP_ENDPOINT` is set.

## Observability

Metrics on `/metrics`: `tq_queue_depth{queue,status}`, `tq_dead_letter_jobs{queue}`, `tq_jobs_enqueued_total`, `tq_jobs_leased_total`, `tq_jobs_acked_total`, `tq_job_retries_total{reason}`, `tq_jobs_dead_lettered_total{reason}`, `tq_lease_expirations_total`, `tq_lease_duration_seconds` (time the store takes to claim jobs, excluding long-poll waiting), `tq_job_queue_wait_seconds` (ready-to-leased time), `tq_leader`. Queue depth is computed from Postgres at scrape time and cached for 5 seconds.

Tracing: `otelgrpc` propagates context over gRPC metadata. `Enqueue` also stores the W3C trace context on the job, so the worker's `process <type>` span continues the producer's trace even though the work runs later.

## Testing

```bash
go test -race ./...                      # unit tests, in-memory stores, no Docker
make lint                                # golangci-lint
make bench                               # go test -bench for the lease path
make integration                         # Postgres + Redis through testcontainers-go (needs Docker)
```

Integration tests (`-tags integration`) run the shared store conformance suite against Postgres, plus advisory-lock election (including a killed session), Redis delayed scheduling, reconcile after a Redis flush, reaper behaviour and concurrent idempotent enqueue. CI runs them on every push. To use servers you already have, set `TQ_TEST_DATABASE_URL` and `TQ_TEST_REDIS_ADDR`.

### Benchmark

`go test -run '^$' -bench . -benchtime 2s -benchmem -count 3 ./internal/queue` on an Apple M4 (in-memory store, so this measures the service and heap logic, not Postgres):

| Benchmark | Result |
| --- | --- |
| `BenchmarkLeaseAck` (lease + ack + re-enqueue one job against a 10k-job backlog) | about 1.7-1.8 microseconds/op, 12 allocs/op |
| `BenchmarkLeaseParallel` (concurrent lease, 10 cores) | about 1.4-1.6 microseconds/op, 4 allocs/op |

The in-memory store uses one mutex, so parallel leasing does not scale with cores. Real throughput is bounded by Postgres, which these numbers say nothing about.

## Design decisions and trade-offs

- **Postgres as the source of truth, Redis as an index.** Durability and transactional leasing come from Postgres; Redis only speeds up "what is due next" and shares rate-limit state. Losing Redis delays delayed jobs (until the reconcile sweep) but never loses them.
- **Pull-based leasing over streaming.** Workers long-poll, so backpressure is natural (a busy worker simply does not ask) and the server holds no per-worker state.
- **Tokens instead of trusting worker identity.** Fencing by lease token makes ack/nack safe under reassignment without distributed coordination.
- **Retry through the same scheduled path as delayed jobs**, so there is one mechanism for "run this later".
- **Rate limiter fails open.** If Redis is down, workers keep processing rather than stalling.
- **Known limits**: no lease extension (heartbeat) RPC, so lease durations must exceed the slowest handler; `succeeded` jobs are never purged (so idempotency keys never expire either), and queue-depth counting scans the whole table, so a retention job and a counter table would be the next step at scale; gRPC through a ClusterIP balances per connection, so use the headless service with `round_robin` for even spread; the example workers and `tqctl` use plaintext gRPC (add TLS or a mesh for production).

## Layout

```
proto/ gen/            API definition and generated code
cmd/taskqueue          server
cmd/worker             example worker
cmd/tqctl              enqueue / get / stats CLI
pkg/worker             worker SDK
internal/queue         semantics: enqueue, lease, ack, nack, reaper, scheduler
internal/store         Store interface, in-memory and Postgres implementations, conformance suite
internal/delayed       Redis sorted-set scheduler (+ in-memory)
internal/ratelimit     Redis token bucket (+ in-memory)
internal/leader        advisory-lock leader election
internal/migrate       embedded SQL migrations
deploy/                compose support files, Kubernetes manifests, Helm chart, Grafana dashboard
test/integration       testcontainers tests (build tag: integration)
```

## License

MIT
