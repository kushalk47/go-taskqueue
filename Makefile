.PHONY: build test race lint proto integration bench up down helm-lint kind-up deploy-kind smoke kind-down

build:
	go build -o bin/ ./cmd/...

test:
	go test -race ./...

lint:
	golangci-lint run

# Regenerate gen/ from proto/ (needs buf, protoc-gen-go and protoc-gen-go-grpc on PATH).
proto:
	buf lint && buf generate

# Needs Docker (testcontainers starts Postgres and Redis).
integration:
	go test -race -tags integration -count=1 ./test/integration/...

bench:
	go test -run '^$$' -bench . -benchmem ./internal/queue

up:
	docker compose up --build

down:
	docker compose down -v

CHART := deploy/helm/taskqueue
HELM_SET := --set databaseUrl=postgres://x --set redisUrl=redis://y --set worker.enabled=true
KUBE_VERSION ?= 1.31.0
KIND_CLUSTER := taskqueue

# Lint and render the chart; validate the rendered manifests against the
# Kubernetes schemas when kubeconform is installed (CI always runs it).
helm-lint:
	helm lint $(CHART) $(HELM_SET)
	helm template taskqueue $(CHART) $(HELM_SET) > /dev/null
	helm template taskqueue $(CHART) -f deploy/kind/values.yaml > /dev/null
	@if command -v kubeconform >/dev/null; then \
		helm template taskqueue $(CHART) $(HELM_SET) | kubeconform -strict -summary -kubernetes-version $(KUBE_VERSION); \
	else echo "kubeconform not installed, skipping schema validation"; fi

# The targets below need Docker, kind, kubectl and helm.
kind-up:
	kind create cluster --config deploy/kind/kind-config.yaml --wait 120s

# Build both images, load them into kind and install the chart with Postgres and Redis.
deploy-kind:
	docker build --target server -t go-taskqueue:dev .
	docker build --target worker -t go-taskqueue-worker:dev .
	kind load docker-image go-taskqueue:dev go-taskqueue-worker:dev --name $(KIND_CLUSTER)
	kubectl apply -f deploy/kind/deps.yaml
	kubectl rollout status deploy/postgres deploy/redis --timeout=120s
	helm upgrade --install taskqueue $(CHART) -f deploy/kind/values.yaml --wait --timeout 3m
	kubectl rollout status deploy/taskqueue deploy/taskqueue-worker --timeout=120s

# Enqueue a job through the gRPC API of the deployed server and wait for a worker to finish it.
smoke:
	kubectl port-forward svc/taskqueue 50051:50051 >/dev/null 2>&1 & pf=$$!; \
	trap "kill $$pf" EXIT; sleep 3; \
	TQ_SERVER_ADDR=localhost:50051 go test -tags smoke -count=1 -v ./test/smoke/...

kind-down:
	kind delete cluster --name $(KIND_CLUSTER)
