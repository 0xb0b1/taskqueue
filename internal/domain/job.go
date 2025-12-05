package domain

import (
	"time"
)

type JobStatus string

const (
	JobStatusPending   JobStatus = "pending"
	JobStatusScheduled JobStatus = "scheduled"
	JobStatusRunning   JobStatus = "running"
	JobStatusCompleted JobStatus = "completed"
	JobStatusFailed    JobStatus = "failed"
	JobStatusDead      JobStatus = "dead" // moved to dead-letter queue
)

type Job struct {
	ID          string            `json:"id"`
	Queue       string            `json:"queue"`
	Type        string            `json:"type"`
	Payload     []byte            `json:"payload"`
	Status      JobStatus         `json:"status"`
	Priority    int               `json:"priority"`
	MaxRetries  int               `json:"max_retries"`
	RetryCount  int               `json:"retry_count"`
	LastError   string            `json:"last_error,omitempty"`
	ScheduledAt *time.Time        `json:"scheduled_at,omitempty"`
	StartedAt   *time.Time        `json:"started_at,omitempty"`
	CompletedAt *time.Time        `json:"completed_at,omitempty"`
	CreatedAt   time.Time         `json:"created_at"`
	UpdatedAt   time.Time         `json:"updated_at"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

type JobResult struct {
	JobID     string    `json:"job_id"`
	Success   bool      `json:"success"`
	Output    []byte    `json:"output,omitempty"`
	Error     string    `json:"error,omitempty"`
	Duration  int64     `json:"duration_ms"`
	CreatedAt time.Time `json:"created_at"`
}

type CreateJobRequest struct {
	Queue       string            `json:"queue"`
	Type        string            `json:"type"`
	Payload     []byte            `json:"payload"`
	Priority    int               `json:"priority"`
	MaxRetries  int               `json:"max_retries"`
	ScheduledAt *time.Time        `json:"scheduled_at,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

func NewJob(req CreateJobRequest) *Job {
	now := time.Now().UTC()
	status := JobStatusPending
	if req.ScheduledAt != nil && req.ScheduledAt.After(now) {
		status = JobStatusScheduled
	}

	if req.MaxRetries == 0 {
		req.MaxRetries = 3
	}
	if req.Queue == "" {
		req.Queue = "default"
	}

	return &Job{
		Queue:       req.Queue,
		Type:        req.Type,
		Payload:     req.Payload,
		Status:      status,
		Priority:    req.Priority,
		MaxRetries:  req.MaxRetries,
		RetryCount:  0,
		ScheduledAt: req.ScheduledAt,
		CreatedAt:   now,
		UpdatedAt:   now,
		Metadata:    req.Metadata,
	}
}

func (j *Job) CanRetry() bool {
	return j.RetryCount < j.MaxRetries
}

func (j *Job) MarkRunning() {
	now := time.Now().UTC()
	j.Status = JobStatusRunning
	j.StartedAt = &now
	j.UpdatedAt = now
}

func (j *Job) MarkCompleted() {
	now := time.Now().UTC()
	j.Status = JobStatusCompleted
	j.CompletedAt = &now
	j.UpdatedAt = now
}

func (j *Job) MarkFailed(err string) {
	now := time.Now().UTC()
	j.RetryCount++
	j.LastError = err
	j.UpdatedAt = now

	if j.CanRetry() {
		j.Status = JobStatusPending
	} else {
		j.Status = JobStatusDead
	}
}
