//go:build smoke

// Package smoke runs against a deployed cluster (see `make smoke`): it
// enqueues a job over gRPC and waits for a worker to complete it.
//
// TQ_SERVER_ADDR defaults to localhost:50051 (use kubectl port-forward).
package smoke

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/kushalk47/go-taskqueue/gen/taskqueue/v1"
)

func TestEnqueueIsCompletedByWorker(t *testing.T) {
	addr := os.Getenv("TQ_SERVER_ADDR")
	if addr == "" {
		addr = "localhost:50051"
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	c := pb.NewTaskQueueServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	key := fmt.Sprintf("smoke-%d", time.Now().UnixNano())
	r, err := c.Enqueue(ctx, &pb.EnqueueRequest{
		Queue: "default", Type: "echo", Payload: []byte("hello from smoke test"), IdempotencyKey: key,
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	id := r.Job.Id

	var last pb.JobStatus
	for ctx.Err() == nil {
		g, err := c.GetJob(ctx, &pb.GetJobRequest{Id: id})
		if err != nil {
			t.Fatalf("get job: %v", err)
		}
		last = g.Job.Status
		switch last {
		case pb.JobStatus_JOB_STATUS_SUCCEEDED:
			return
		case pb.JobStatus_JOB_STATUS_DEAD:
			t.Fatalf("job %s went to the dead-letter queue: %s", id, g.Job.LastError)
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("job %s not completed in time, last status %s", id, last)
}
