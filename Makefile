.PHONY: build test race lint proto integration bench up down helm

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

helm:
	helm lint deploy/helm/taskqueue --set databaseUrl=postgres://x --set redisUrl=redis://y
	helm template taskqueue deploy/helm/taskqueue --set databaseUrl=postgres://x --set redisUrl=redis://y > /dev/null
