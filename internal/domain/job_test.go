package domain

import (
	"testing"
	"time"
)

func TestNewJob(t *testing.T) {
	tests := []struct {
		name     string
		req      CreateJobRequest
		wantStatus JobStatus
	}{
		{
			name: "pending job",
			req: CreateJobRequest{
				Queue:   "test",
				Type:    "echo",
				Payload: []byte(`{"msg":"hello"}`),
			},
			wantStatus: JobStatusPending,
		},
		{
			name: "scheduled job in future",
			req: CreateJobRequest{
				Queue:       "test",
				Type:        "echo",
				ScheduledAt: func() *time.Time { t := time.Now().Add(time.Hour); return &t }(),
			},
			wantStatus: JobStatusScheduled,
		},
		{
			name: "scheduled job in past becomes pending",
			req: CreateJobRequest{
				Queue:       "test",
				Type:        "echo",
				ScheduledAt: func() *time.Time { t := time.Now().Add(-time.Hour); return &t }(),
			},
			wantStatus: JobStatusPending,
		},
		{
			name: "default queue",
			req: CreateJobRequest{
				Type: "echo",
			},
			wantStatus: JobStatusPending,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := NewJob(tt.req)

			if job.Status != tt.wantStatus {
				t.Errorf("got status %v, want %v", job.Status, tt.wantStatus)
			}

			if job.ID != "" {
				t.Error("job ID should be empty, set by store")
			}

			if job.MaxRetries == 0 {
				t.Error("max retries should have default value")
			}

			if tt.req.Queue == "" && job.Queue != "default" {
				t.Errorf("got queue %v, want default", job.Queue)
			}
		})
	}
}

func TestJob_CanRetry(t *testing.T) {
	job := &Job{
		MaxRetries: 3,
		RetryCount: 0,
	}

	if !job.CanRetry() {
		t.Error("should be able to retry when retry count is 0")
	}

	job.RetryCount = 2
	if !job.CanRetry() {
		t.Error("should be able to retry when retry count < max")
	}

	job.RetryCount = 3
	if job.CanRetry() {
		t.Error("should not be able to retry when retry count >= max")
	}
}

func TestJob_MarkRunning(t *testing.T) {
	job := &Job{
		Status: JobStatusPending,
	}

	job.MarkRunning()

	if job.Status != JobStatusRunning {
		t.Errorf("got status %v, want %v", job.Status, JobStatusRunning)
	}

	if job.StartedAt == nil {
		t.Error("started_at should be set")
	}
}

func TestJob_MarkCompleted(t *testing.T) {
	job := &Job{
		Status: JobStatusRunning,
	}

	job.MarkCompleted()

	if job.Status != JobStatusCompleted {
		t.Errorf("got status %v, want %v", job.Status, JobStatusCompleted)
	}

	if job.CompletedAt == nil {
		t.Error("completed_at should be set")
	}
}

func TestJob_MarkFailed(t *testing.T) {
	t.Run("with retries remaining", func(t *testing.T) {
		job := &Job{
			Status:     JobStatusRunning,
			MaxRetries: 3,
			RetryCount: 0,
		}

		job.MarkFailed("test error")

		if job.Status != JobStatusPending {
			t.Errorf("got status %v, want %v", job.Status, JobStatusPending)
		}

		if job.RetryCount != 1 {
			t.Errorf("got retry count %v, want 1", job.RetryCount)
		}

		if job.LastError != "test error" {
			t.Errorf("got last error %v, want test error", job.LastError)
		}
	})

	t.Run("no retries remaining", func(t *testing.T) {
		job := &Job{
			Status:     JobStatusRunning,
			MaxRetries: 3,
			RetryCount: 2,
		}

		job.MarkFailed("final error")

		if job.Status != JobStatusDead {
			t.Errorf("got status %v, want %v", job.Status, JobStatusDead)
		}

		if job.RetryCount != 3 {
			t.Errorf("got retry count %v, want 3", job.RetryCount)
		}
	})
}
