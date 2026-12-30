// Package server exposes the queue Service over gRPC.
package server

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/kushalk47/go-taskqueue/gen/taskqueue/v1"
	"github.com/kushalk47/go-taskqueue/internal/job"
	"github.com/kushalk47/go-taskqueue/internal/queue"
)

// Server implements pb.TaskQueueServiceServer.
type Server struct {
	pb.UnimplementedTaskQueueServiceServer
	svc *queue.Service
}

// New returns a gRPC server backed by svc.
func New(svc *queue.Service) *Server { return &Server{svc: svc} }

// Enqueue implements the RPC.
func (s *Server) Enqueue(ctx context.Context, r *pb.EnqueueRequest) (*pb.EnqueueResponse, error) {
	j, created, err := s.svc.Enqueue(ctx, queue.EnqueueRequest{
		Queue: r.GetQueue(), Type: r.GetType(), Payload: r.GetPayload(), Priority: r.GetPriority(),
		Delay: r.GetDelay().AsDuration(), MaxAttempts: r.GetMaxAttempts(), IdempotencyKey: r.GetIdempotencyKey(),
	})
	if err != nil {
		return nil, toStatus(err)
	}
	return &pb.EnqueueResponse{Job: toProto(j, false), Deduplicated: !created}, nil
}

// Lease implements the RPC.
func (s *Server) Lease(ctx context.Context, r *pb.LeaseRequest) (*pb.LeaseResponse, error) {
	jobs, err := s.svc.Lease(ctx, queue.LeaseRequest{
		Queue: r.GetQueue(), WorkerID: r.GetWorkerId(), Max: int(r.GetMaxJobs()),
		Duration: r.GetLeaseDuration().AsDuration(), Wait: r.GetWait().AsDuration(),
	})
	if err != nil {
		return nil, toStatus(err)
	}
	out := &pb.LeaseResponse{Jobs: make([]*pb.Job, len(jobs))}
	for i, j := range jobs {
		out.Jobs[i] = toProto(j, true)
	}
	return out, nil
}

// Ack implements the RPC.
func (s *Server) Ack(ctx context.Context, r *pb.AckRequest) (*pb.AckResponse, error) {
	if err := s.svc.Ack(ctx, r.GetJobId(), r.GetLeaseToken()); err != nil {
		return nil, toStatus(err)
	}
	return &pb.AckResponse{}, nil
}

// Nack implements the RPC.
func (s *Server) Nack(ctx context.Context, r *pb.NackRequest) (*pb.NackResponse, error) {
	st, retryAt, err := s.svc.Nack(ctx, r.GetJobId(), r.GetLeaseToken(), r.GetError(), r.GetPermanent())
	if err != nil {
		return nil, toStatus(err)
	}
	resp := &pb.NackResponse{Status: toProtoStatus(st)}
	if !retryAt.IsZero() {
		resp.RetryAt = timestamppb.New(retryAt)
	}
	return resp, nil
}

// GetJob implements the RPC.
func (s *Server) GetJob(ctx context.Context, r *pb.GetJobRequest) (*pb.GetJobResponse, error) {
	j, err := s.svc.Get(ctx, r.GetId())
	if err != nil {
		return nil, toStatus(err)
	}
	return &pb.GetJobResponse{Job: toProto(j, false)}, nil
}

// GetQueueStats implements the RPC.
func (s *Server) GetQueueStats(ctx context.Context, r *pb.GetQueueStatsRequest) (*pb.GetQueueStatsResponse, error) {
	stats, err := s.svc.Stats(ctx, r.GetQueue())
	if err != nil {
		return nil, toStatus(err)
	}
	out := &pb.GetQueueStatsResponse{}
	for _, q := range stats {
		out.Queues = append(out.Queues, &pb.QueueStats{
			Queue: q.Queue, Scheduled: q.Scheduled, Pending: q.Pending, Leased: q.Leased,
			Succeeded: q.Succeeded, Dead: q.Dead,
		})
	}
	return out, nil
}

func toStatus(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, job.ErrInvalid):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, job.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, job.ErrLeaseMismatch):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	default:
		return status.Error(codes.Internal, "internal error")
	}
}

func toProtoStatus(s job.Status) pb.JobStatus {
	switch s {
	case job.Scheduled:
		return pb.JobStatus_JOB_STATUS_SCHEDULED
	case job.Pending:
		return pb.JobStatus_JOB_STATUS_PENDING
	case job.Leased:
		return pb.JobStatus_JOB_STATUS_LEASED
	case job.Succeeded:
		return pb.JobStatus_JOB_STATUS_SUCCEEDED
	case job.Dead:
		return pb.JobStatus_JOB_STATUS_DEAD
	default:
		return pb.JobStatus_JOB_STATUS_UNSPECIFIED
	}
}

// toProto converts a job. The lease token is only revealed to the leaseholder.
func toProto(j *job.Job, withToken bool) *pb.Job {
	out := &pb.Job{
		Id: j.ID, Queue: j.Queue, Type: j.Type, Payload: j.Payload, Priority: j.Priority,
		Status: toProtoStatus(j.Status), Attempts: j.Attempts, MaxAttempts: j.MaxAttempts,
		RunAt: timestamppb.New(j.RunAt), CreatedAt: timestamppb.New(j.CreatedAt),
		UpdatedAt: timestamppb.New(j.UpdatedAt), LastError: j.LastError,
		IdempotencyKey: j.IdempotencyKey, TraceContext: j.TraceContext,
	}
	if withToken {
		out.LeaseToken = j.LeaseToken
	}
	if !j.LeaseExpiresAt.IsZero() {
		out.LeaseExpiresAt = timestamppb.New(j.LeaseExpiresAt)
	}
	return out
}
