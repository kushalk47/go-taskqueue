// Command tqctl is a small CLI for enqueueing jobs and inspecting queues.
//
//	tqctl enqueue -queue default -type echo -payload hello [-delay 5s] [-priority 3] [-key abc] [-count 10]
//	tqctl get <job-id>
//	tqctl stats [queue]
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/kushalk47/go-taskqueue/gen/taskqueue/v1"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: tqctl [-addr host:port] enqueue|get|stats")
	}
	addr := os.Getenv("TQ_SERVER_ADDR")
	if addr == "" {
		addr = "localhost:50051"
	}
	if args[0] == "-addr" && len(args) > 2 {
		addr, args = args[1], args[2:]
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	c := pb.NewTaskQueueServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	switch args[0] {
	case "enqueue":
		fs := flag.NewFlagSet("enqueue", flag.ExitOnError)
		queue := fs.String("queue", "default", "queue name")
		typ := fs.String("type", "echo", "job type")
		payload := fs.String("payload", "", "payload")
		delay := fs.Duration("delay", 0, "delay before the job is ready")
		prio := fs.Int("priority", 0, "priority (higher first)")
		key := fs.String("key", "", "idempotency key")
		attempts := fs.Int("max-attempts", 0, "max attempts (0 = server default)")
		count := fs.Int("count", 1, "enqueue this many jobs (idempotency key is ignored when > 1)")
		_ = fs.Parse(args[1:])
		for i := 0; i < *count; i++ {
			k := *key
			if *count > 1 {
				k = ""
			}
			r, err := c.Enqueue(ctx, &pb.EnqueueRequest{
				Queue: *queue, Type: *typ, Payload: []byte(*payload), Priority: int32(*prio),
				Delay: durationpb.New(*delay), MaxAttempts: int32(*attempts), IdempotencyKey: k,
			})
			if err != nil {
				return err
			}
			fmt.Printf("%s status=%s deduplicated=%v\n", r.Job.Id, r.Job.Status, r.Deduplicated)
		}
	case "get":
		if len(args) < 2 {
			return fmt.Errorf("usage: tqctl get <job-id>")
		}
		r, err := c.GetJob(ctx, &pb.GetJobRequest{Id: args[1]})
		if err != nil {
			return err
		}
		j := r.Job
		fmt.Printf("id=%s queue=%s type=%s status=%s attempts=%d/%d last_error=%q\n",
			j.Id, j.Queue, j.Type, j.Status, j.Attempts, j.MaxAttempts, j.LastError)
	case "stats":
		q := ""
		if len(args) > 1 {
			q = args[1]
		}
		r, err := c.GetQueueStats(ctx, &pb.GetQueueStatsRequest{Queue: q})
		if err != nil {
			return err
		}
		fmt.Printf("%-20s %9s %8s %7s %10s %5s\n", "QUEUE", "SCHEDULED", "PENDING", "LEASED", "SUCCEEDED", "DEAD")
		for _, s := range r.Queues {
			fmt.Printf("%-20s %9d %8d %7d %10d %5d\n", s.Queue, s.Scheduled, s.Pending, s.Leased, s.Succeeded, s.Dead)
		}
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
	return nil
}
