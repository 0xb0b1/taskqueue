package grpc

import (
	"google.golang.org/protobuf/types/known/timestamppb"
)

// These types would normally be generated from proto files.
// For simplicity, we define them here. Run `make proto` to generate from .proto file.

type UnimplementedTaskQueueServiceServer struct{}

type Job struct {
	Id          string
	Queue       string
	Type        string
	Payload     []byte
	Status      string
	Priority    int32
	MaxRetries  int32
	RetryCount  int32
	LastError   string
	ScheduledAt *timestamppb.Timestamp
	StartedAt   *timestamppb.Timestamp
	CompletedAt *timestamppb.Timestamp
	CreatedAt   *timestamppb.Timestamp
	UpdatedAt   *timestamppb.Timestamp
	Metadata    map[string]string
}

type JobResult struct {
	JobId      string
	Success    bool
	Output     []byte
	Error      string
	DurationMs int64
	CreatedAt  *timestamppb.Timestamp
}

type QueueStats struct {
	Queue       string
	Pending     int64
	Scheduled   int64
	Running     int64
	Completed   int64
	Failed      int64
	Dead        int64
	LastUpdated *timestamppb.Timestamp
}

type CreateJobRequest struct {
	Queue       string
	Type        string
	Payload     []byte
	Priority    int32
	MaxRetries  int32
	ScheduledAt *timestamppb.Timestamp
	Metadata    map[string]string
}

type CreateJobResponse struct {
	Job *Job
}

type GetJobRequest struct {
	Id string
}

type GetJobResponse struct {
	Job *Job
}

type DeleteJobRequest struct {
	Id string
}

type DeleteJobResponse struct {
	Success bool
}

type GetJobResultRequest struct {
	JobId string
}

type GetJobResultResponse struct {
	Result *JobResult
}

type ListQueueJobsRequest struct {
	Queue  string
	Limit  int32
	Offset int32
}

type ListQueueJobsResponse struct {
	Jobs   []*Job
	Limit  int32
	Offset int32
}

type GetQueueStatsRequest struct {
	Queue string
}

type GetQueueStatsResponse struct {
	Stats *QueueStats
}
