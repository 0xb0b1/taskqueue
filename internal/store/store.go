package store

import (
	"context"
	"time"

	"github.com/0xb0b1/taskqueue/internal/domain"
)

// JobStore defines the interface for job persistence.
type JobStore interface {
	// Create inserts a new job into the store.
	Create(ctx context.Context, job *domain.Job) error

	// Get retrieves a job by ID.
	Get(ctx context.Context, id string) (*domain.Job, error)

	// Update updates an existing job.
	Update(ctx context.Context, job *domain.Job) error

	// Delete removes a job from the store.
	Delete(ctx context.Context, id string) error

	// FetchPending retrieves and locks pending jobs for processing.
	// Returns up to `limit` jobs from the specified queue.
	FetchPending(ctx context.Context, queue string, limit int) ([]*domain.Job, error)

	// FetchScheduled retrieves jobs that are scheduled to run before the given time.
	FetchScheduled(ctx context.Context, before time.Time, limit int) ([]*domain.Job, error)

	// ListByStatus retrieves jobs with the given status.
	ListByStatus(ctx context.Context, status domain.JobStatus, limit, offset int) ([]*domain.Job, error)

	// ListByQueue retrieves jobs from a specific queue.
	ListByQueue(ctx context.Context, queue string, limit, offset int) ([]*domain.Job, error)

	// SaveResult stores the result of a job execution.
	SaveResult(ctx context.Context, result *domain.JobResult) error

	// GetResult retrieves the result of a job execution.
	GetResult(ctx context.Context, jobID string) (*domain.JobResult, error)

	// Stats returns queue statistics.
	Stats(ctx context.Context, queue string) (*QueueStats, error)

	// Ping checks the connection to the store.
	Ping(ctx context.Context) error

	// Close closes the store connection.
	Close() error
}

// QueueStats contains statistics for a queue.
type QueueStats struct {
	Queue       string    `json:"queue"`
	Pending     int64     `json:"pending"`
	Scheduled   int64     `json:"scheduled"`
	Running     int64     `json:"running"`
	Completed   int64     `json:"completed"`
	Failed      int64     `json:"failed"`
	Dead        int64     `json:"dead"`
	LastUpdated time.Time `json:"last_updated"`
}
