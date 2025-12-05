package grpc

import (
	"context"
	"errors"
	"log/slog"

	"github.com/0xb0b1/taskqueue/internal/domain"
	"github.com/0xb0b1/taskqueue/internal/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type Server struct {
	UnimplementedTaskQueueServiceServer
	store  store.JobStore
	logger *slog.Logger
}

func NewServer(st store.JobStore, logger *slog.Logger) *Server {
	return &Server{
		store:  st,
		logger: logger,
	}
}

func (s *Server) CreateJob(ctx context.Context, req *CreateJobRequest) (*CreateJobResponse, error) {
	if req.Type == "" {
		return nil, status.Error(codes.InvalidArgument, "job type is required")
	}

	createReq := domain.CreateJobRequest{
		Queue:      req.Queue,
		Type:       req.Type,
		Payload:    req.Payload,
		Priority:   int(req.Priority),
		MaxRetries: int(req.MaxRetries),
		Metadata:   req.Metadata,
	}

	if req.ScheduledAt != nil {
		t := req.ScheduledAt.AsTime()
		createReq.ScheduledAt = &t
	}

	job := domain.NewJob(createReq)
	if err := s.store.Create(ctx, job); err != nil {
		s.logger.Error("failed to create job", slog.String("error", err.Error()))
		return nil, status.Error(codes.Internal, "failed to create job")
	}

	s.logger.Info("job created via gRPC",
		slog.String("job_id", job.ID),
		slog.String("job_type", job.Type),
	)

	return &CreateJobResponse{
		Job: domainJobToProto(job),
	}, nil
}

func (s *Server) GetJob(ctx context.Context, req *GetJobRequest) (*GetJobResponse, error) {
	if req.Id == "" {
		return nil, status.Error(codes.InvalidArgument, "job id is required")
	}

	job, err := s.store.Get(ctx, req.Id)
	if errors.Is(err, store.ErrNotFound) {
		return nil, status.Error(codes.NotFound, "job not found")
	}
	if err != nil {
		s.logger.Error("failed to get job", slog.String("error", err.Error()))
		return nil, status.Error(codes.Internal, "failed to get job")
	}

	return &GetJobResponse{
		Job: domainJobToProto(job),
	}, nil
}

func (s *Server) DeleteJob(ctx context.Context, req *DeleteJobRequest) (*DeleteJobResponse, error) {
	if req.Id == "" {
		return nil, status.Error(codes.InvalidArgument, "job id is required")
	}

	err := s.store.Delete(ctx, req.Id)
	if errors.Is(err, store.ErrNotFound) {
		return nil, status.Error(codes.NotFound, "job not found")
	}
	if err != nil {
		s.logger.Error("failed to delete job", slog.String("error", err.Error()))
		return nil, status.Error(codes.Internal, "failed to delete job")
	}

	return &DeleteJobResponse{Success: true}, nil
}

func (s *Server) GetJobResult(ctx context.Context, req *GetJobResultRequest) (*GetJobResultResponse, error) {
	if req.JobId == "" {
		return nil, status.Error(codes.InvalidArgument, "job id is required")
	}

	result, err := s.store.GetResult(ctx, req.JobId)
	if errors.Is(err, store.ErrNotFound) {
		return nil, status.Error(codes.NotFound, "job result not found")
	}
	if err != nil {
		s.logger.Error("failed to get job result", slog.String("error", err.Error()))
		return nil, status.Error(codes.Internal, "failed to get job result")
	}

	return &GetJobResultResponse{
		Result: &JobResult{
			JobId:     result.JobID,
			Success:   result.Success,
			Output:    result.Output,
			Error:     result.Error,
			DurationMs: result.Duration,
			CreatedAt: timestamppb.New(result.CreatedAt),
		},
	}, nil
}

func (s *Server) ListQueueJobs(ctx context.Context, req *ListQueueJobsRequest) (*ListQueueJobsResponse, error) {
	if req.Queue == "" {
		return nil, status.Error(codes.InvalidArgument, "queue name is required")
	}

	limit := int(req.Limit)
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	offset := int(req.Offset)
	if offset < 0 {
		offset = 0
	}

	jobs, err := s.store.ListByQueue(ctx, req.Queue, limit, offset)
	if err != nil {
		s.logger.Error("failed to list queue jobs", slog.String("error", err.Error()))
		return nil, status.Error(codes.Internal, "failed to list jobs")
	}

	protoJobs := make([]*Job, len(jobs))
	for i, job := range jobs {
		protoJobs[i] = domainJobToProto(job)
	}

	return &ListQueueJobsResponse{
		Jobs:   protoJobs,
		Limit:  int32(limit),
		Offset: int32(offset),
	}, nil
}

func (s *Server) GetQueueStats(ctx context.Context, req *GetQueueStatsRequest) (*GetQueueStatsResponse, error) {
	if req.Queue == "" {
		return nil, status.Error(codes.InvalidArgument, "queue name is required")
	}

	stats, err := s.store.Stats(ctx, req.Queue)
	if err != nil {
		s.logger.Error("failed to get queue stats", slog.String("error", err.Error()))
		return nil, status.Error(codes.Internal, "failed to get queue stats")
	}

	return &GetQueueStatsResponse{
		Stats: &QueueStats{
			Queue:       stats.Queue,
			Pending:     stats.Pending,
			Scheduled:   stats.Scheduled,
			Running:     stats.Running,
			Completed:   stats.Completed,
			Failed:      stats.Failed,
			Dead:        stats.Dead,
			LastUpdated: timestamppb.New(stats.LastUpdated),
		},
	}, nil
}

func domainJobToProto(job *domain.Job) *Job {
	protoJob := &Job{
		Id:         job.ID,
		Queue:      job.Queue,
		Type:       job.Type,
		Payload:    job.Payload,
		Status:     string(job.Status),
		Priority:   int32(job.Priority),
		MaxRetries: int32(job.MaxRetries),
		RetryCount: int32(job.RetryCount),
		LastError:  job.LastError,
		CreatedAt:  timestamppb.New(job.CreatedAt),
		UpdatedAt:  timestamppb.New(job.UpdatedAt),
		Metadata:   job.Metadata,
	}

	if job.ScheduledAt != nil {
		protoJob.ScheduledAt = timestamppb.New(*job.ScheduledAt)
	}
	if job.StartedAt != nil {
		protoJob.StartedAt = timestamppb.New(*job.StartedAt)
	}
	if job.CompletedAt != nil {
		protoJob.CompletedAt = timestamppb.New(*job.CompletedAt)
	}

	return protoJob
}
