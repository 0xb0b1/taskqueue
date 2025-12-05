package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/0xb0b1/taskqueue/internal/domain"
	"github.com/google/uuid"
	_ "github.com/lib/pq"
)

var ErrNotFound = errors.New("job not found")

type PostgresStore struct {
	db *sql.DB
}

func NewPostgresStore(dsn string) (*PostgresStore, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)

	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	return &PostgresStore{db: db}, nil
}

func (s *PostgresStore) Create(ctx context.Context, job *domain.Job) error {
	if job.ID == "" {
		job.ID = uuid.New().String()
	}

	metadata, err := json.Marshal(job.Metadata)
	if err != nil {
		return fmt.Errorf("failed to marshal metadata: %w", err)
	}

	query := `
		INSERT INTO jobs (id, queue, type, payload, status, priority, max_retries, retry_count,
			last_error, scheduled_at, started_at, completed_at, created_at, updated_at, metadata)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
	`

	_, err = s.db.ExecContext(ctx, query,
		job.ID, job.Queue, job.Type, job.Payload, job.Status, job.Priority,
		job.MaxRetries, job.RetryCount, job.LastError, job.ScheduledAt,
		job.StartedAt, job.CompletedAt, job.CreatedAt, job.UpdatedAt, metadata,
	)
	if err != nil {
		return fmt.Errorf("failed to insert job: %w", err)
	}

	return nil
}

func (s *PostgresStore) Get(ctx context.Context, id string) (*domain.Job, error) {
	query := `
		SELECT id, queue, type, payload, status, priority, max_retries, retry_count,
			last_error, scheduled_at, started_at, completed_at, created_at, updated_at, metadata
		FROM jobs WHERE id = $1
	`

	job := &domain.Job{}
	var metadata []byte
	var lastError sql.NullString
	var scheduledAt, startedAt, completedAt sql.NullTime

	err := s.db.QueryRowContext(ctx, query, id).Scan(
		&job.ID, &job.Queue, &job.Type, &job.Payload, &job.Status, &job.Priority,
		&job.MaxRetries, &job.RetryCount, &lastError, &scheduledAt,
		&startedAt, &completedAt, &job.CreatedAt, &job.UpdatedAt, &metadata,
	)
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get job: %w", err)
	}

	if lastError.Valid {
		job.LastError = lastError.String
	}
	if scheduledAt.Valid {
		job.ScheduledAt = &scheduledAt.Time
	}
	if startedAt.Valid {
		job.StartedAt = &startedAt.Time
	}
	if completedAt.Valid {
		job.CompletedAt = &completedAt.Time
	}

	if len(metadata) > 0 {
		if err := json.Unmarshal(metadata, &job.Metadata); err != nil {
			return nil, fmt.Errorf("failed to unmarshal metadata: %w", err)
		}
	}

	return job, nil
}

func (s *PostgresStore) Update(ctx context.Context, job *domain.Job) error {
	metadata, err := json.Marshal(job.Metadata)
	if err != nil {
		return fmt.Errorf("failed to marshal metadata: %w", err)
	}

	job.UpdatedAt = time.Now().UTC()

	query := `
		UPDATE jobs SET queue = $2, type = $3, payload = $4, status = $5, priority = $6,
			max_retries = $7, retry_count = $8, last_error = $9, scheduled_at = $10,
			started_at = $11, completed_at = $12, updated_at = $13, metadata = $14
		WHERE id = $1
	`

	result, err := s.db.ExecContext(ctx, query,
		job.ID, job.Queue, job.Type, job.Payload, job.Status, job.Priority,
		job.MaxRetries, job.RetryCount, job.LastError, job.ScheduledAt,
		job.StartedAt, job.CompletedAt, job.UpdatedAt, metadata,
	)
	if err != nil {
		return fmt.Errorf("failed to update job: %w", err)
	}

	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to get rows affected: %w", err)
	}
	if rows == 0 {
		return ErrNotFound
	}

	return nil
}

func (s *PostgresStore) Delete(ctx context.Context, id string) error {
	query := `DELETE FROM jobs WHERE id = $1`
	result, err := s.db.ExecContext(ctx, query, id)
	if err != nil {
		return fmt.Errorf("failed to delete job: %w", err)
	}

	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to get rows affected: %w", err)
	}
	if rows == 0 {
		return ErrNotFound
	}

	return nil
}

func (s *PostgresStore) FetchPending(ctx context.Context, queue string, limit int) ([]*domain.Job, error) {
	// Use FOR UPDATE SKIP LOCKED for concurrent worker safety
	query := `
		UPDATE jobs SET status = $1, started_at = $2, updated_at = $2
		WHERE id IN (
			SELECT id FROM jobs
			WHERE queue = $3 AND status = $4
			ORDER BY priority DESC, created_at ASC
			LIMIT $5
			FOR UPDATE SKIP LOCKED
		)
		RETURNING id, queue, type, payload, status, priority, max_retries, retry_count,
			last_error, scheduled_at, started_at, completed_at, created_at, updated_at, metadata
	`

	now := time.Now().UTC()
	rows, err := s.db.QueryContext(ctx, query,
		domain.JobStatusRunning, now, queue, domain.JobStatusPending, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch pending jobs: %w", err)
	}
	defer rows.Close()

	return s.scanJobs(rows)
}

func (s *PostgresStore) FetchScheduled(ctx context.Context, before time.Time, limit int) ([]*domain.Job, error) {
	query := `
		UPDATE jobs SET status = $1, updated_at = $2
		WHERE id IN (
			SELECT id FROM jobs
			WHERE status = $3 AND scheduled_at <= $4
			ORDER BY scheduled_at ASC
			LIMIT $5
			FOR UPDATE SKIP LOCKED
		)
		RETURNING id, queue, type, payload, status, priority, max_retries, retry_count,
			last_error, scheduled_at, started_at, completed_at, created_at, updated_at, metadata
	`

	now := time.Now().UTC()
	rows, err := s.db.QueryContext(ctx, query,
		domain.JobStatusPending, now, domain.JobStatusScheduled, before, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch scheduled jobs: %w", err)
	}
	defer rows.Close()

	return s.scanJobs(rows)
}

func (s *PostgresStore) ListByStatus(ctx context.Context, status domain.JobStatus, limit, offset int) ([]*domain.Job, error) {
	query := `
		SELECT id, queue, type, payload, status, priority, max_retries, retry_count,
			last_error, scheduled_at, started_at, completed_at, created_at, updated_at, metadata
		FROM jobs WHERE status = $1
		ORDER BY created_at DESC
		LIMIT $2 OFFSET $3
	`

	rows, err := s.db.QueryContext(ctx, query, status, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("failed to list jobs by status: %w", err)
	}
	defer rows.Close()

	return s.scanJobs(rows)
}

func (s *PostgresStore) ListByQueue(ctx context.Context, queue string, limit, offset int) ([]*domain.Job, error) {
	query := `
		SELECT id, queue, type, payload, status, priority, max_retries, retry_count,
			last_error, scheduled_at, started_at, completed_at, created_at, updated_at, metadata
		FROM jobs WHERE queue = $1
		ORDER BY created_at DESC
		LIMIT $2 OFFSET $3
	`

	rows, err := s.db.QueryContext(ctx, query, queue, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("failed to list jobs by queue: %w", err)
	}
	defer rows.Close()

	return s.scanJobs(rows)
}

func (s *PostgresStore) SaveResult(ctx context.Context, result *domain.JobResult) error {
	query := `
		INSERT INTO job_results (job_id, success, output, error, duration_ms, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (job_id) DO UPDATE SET
			success = $2, output = $3, error = $4, duration_ms = $5, created_at = $6
	`

	_, err := s.db.ExecContext(ctx, query,
		result.JobID, result.Success, result.Output, result.Error, result.Duration, result.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("failed to save job result: %w", err)
	}

	return nil
}

func (s *PostgresStore) GetResult(ctx context.Context, jobID string) (*domain.JobResult, error) {
	query := `
		SELECT job_id, success, output, error, duration_ms, created_at
		FROM job_results WHERE job_id = $1
	`

	result := &domain.JobResult{}
	var errStr sql.NullString

	err := s.db.QueryRowContext(ctx, query, jobID).Scan(
		&result.JobID, &result.Success, &result.Output, &errStr, &result.Duration, &result.CreatedAt,
	)
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get job result: %w", err)
	}

	if errStr.Valid {
		result.Error = errStr.String
	}

	return result, nil
}

func (s *PostgresStore) Stats(ctx context.Context, queue string) (*QueueStats, error) {
	query := `
		SELECT
			COUNT(*) FILTER (WHERE status = 'pending') as pending,
			COUNT(*) FILTER (WHERE status = 'scheduled') as scheduled,
			COUNT(*) FILTER (WHERE status = 'running') as running,
			COUNT(*) FILTER (WHERE status = 'completed') as completed,
			COUNT(*) FILTER (WHERE status = 'failed') as failed,
			COUNT(*) FILTER (WHERE status = 'dead') as dead
		FROM jobs WHERE queue = $1
	`

	stats := &QueueStats{
		Queue:       queue,
		LastUpdated: time.Now().UTC(),
	}

	err := s.db.QueryRowContext(ctx, query, queue).Scan(
		&stats.Pending, &stats.Scheduled, &stats.Running,
		&stats.Completed, &stats.Failed, &stats.Dead,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to get queue stats: %w", err)
	}

	return stats, nil
}

func (s *PostgresStore) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

func (s *PostgresStore) Close() error {
	return s.db.Close()
}

func (s *PostgresStore) scanJobs(rows *sql.Rows) ([]*domain.Job, error) {
	var jobs []*domain.Job

	for rows.Next() {
		job := &domain.Job{}
		var metadata []byte
		var lastError sql.NullString
		var scheduledAt, startedAt, completedAt sql.NullTime

		err := rows.Scan(
			&job.ID, &job.Queue, &job.Type, &job.Payload, &job.Status, &job.Priority,
			&job.MaxRetries, &job.RetryCount, &lastError, &scheduledAt,
			&startedAt, &completedAt, &job.CreatedAt, &job.UpdatedAt, &metadata,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan job: %w", err)
		}

		if lastError.Valid {
			job.LastError = lastError.String
		}
		if scheduledAt.Valid {
			job.ScheduledAt = &scheduledAt.Time
		}
		if startedAt.Valid {
			job.StartedAt = &startedAt.Time
		}
		if completedAt.Valid {
			job.CompletedAt = &completedAt.Time
		}

		if len(metadata) > 0 {
			if err := json.Unmarshal(metadata, &job.Metadata); err != nil {
				return nil, fmt.Errorf("failed to unmarshal metadata: %w", err)
			}
		}

		jobs = append(jobs, job)
	}

	return jobs, rows.Err()
}
