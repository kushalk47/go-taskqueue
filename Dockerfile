# syntax=docker/dockerfile:1
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ENV CGO_ENABLED=0
RUN go build -trimpath -ldflags="-s -w" -o /out/taskqueue ./cmd/taskqueue \
 && go build -trimpath -ldflags="-s -w" -o /out/worker ./cmd/worker \
 && go build -trimpath -ldflags="-s -w" -o /out/tqctl ./cmd/tqctl

# Build the example worker image with: docker build --target worker .
FROM gcr.io/distroless/static-debian12:nonroot AS worker
COPY --from=build /out/worker /worker
ENTRYPOINT ["/worker"]

# Default target: the queue server.
FROM gcr.io/distroless/static-debian12:nonroot AS server
COPY --from=build /out/taskqueue /taskqueue
EXPOSE 50051 9090
USER nonroot:nonroot
ENTRYPOINT ["/taskqueue"]
