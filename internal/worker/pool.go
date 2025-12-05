package worker

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/0xb0b1/taskqueue/internal/domain"
	"github.com/0xb0b1/taskqueue/internal/store"
)

type PoolConfig struct {
	Concurrency   int
	Queue         string
	PollInterval  time.Duration
	BatchSize     int
	ShutdownGrace time.Duration
}

func DefaultPoolConfig() PoolConfig {
	return PoolConfig{
		Concurrency:   10,
		Queue:         "default",
		PollInterval:  time.Second,
		BatchSize:     10,
		ShutdownGrace: 30 * time.Second,
	}
}

type Pool struct {
	config   PoolConfig
	store    store.JobStore
	registry *domain.HandlerRegistry
	logger   *slog.Logger
	backoff  *ExponentialBackoff

	jobs   chan *domain.Job
	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc
}

func NewPool(cfg PoolConfig, st store.JobStore, registry *domain.HandlerRegistry, logger *slog.Logger) *Pool {
	ctx, cancel := context.WithCancel(context.Background())

	return &Pool{
		config:   cfg,
		store:    st,
		registry: registry,
		logger:   logger,
		backoff:  NewExponentialBackoff(time.Second, 5*time.Minute, 2.0),
		jobs:     make(chan *domain.Job, cfg.BatchSize),
		ctx:      ctx,
		cancel:   cancel,
	}
}

func (p *Pool) Start() {
	p.logger.Info("starting worker pool",
		slog.Int("concurrency", p.config.Concurrency),
		slog.String("queue", p.config.Queue),
	)

	// Start workers
	for i := 0; i < p.config.Concurrency; i++ {
		p.wg.Add(1)
		go p.worker(i)
	}

	// Start job fetcher
	p.wg.Add(1)
	go p.fetcher()
}

func (p *Pool) Stop() {
	p.logger.Info("stopping worker pool")
	p.cancel()

	// Wait for graceful shutdown with timeout
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		p.logger.Info("worker pool stopped gracefully")
	case <-time.After(p.config.ShutdownGrace):
		p.logger.Warn("worker pool shutdown timed out")
	}
}

func (p *Pool) fetcher() {
	defer p.wg.Done()
	defer close(p.jobs)

	ticker := time.NewTicker(p.config.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-p.ctx.Done():
			return
		case <-ticker.C:
			p.fetchJobs()
		}
	}
}

func (p *Pool) fetchJobs() {
	ctx, cancel := context.WithTimeout(p.ctx, 5*time.Second)
	defer cancel()

	jobs, err := p.store.FetchPending(ctx, p.config.Queue, p.config.BatchSize)
	if err != nil {
		p.logger.Error("failed to fetch jobs", slog.String("error", err.Error()))
		return
	}

	for _, job := range jobs {
		select {
		case <-p.ctx.Done():
			return
		case p.jobs <- job:
		}
	}
}

func (p *Pool) worker(id int) {
	defer p.wg.Done()

	logger := p.logger.With(slog.Int("worker_id", id))
	logger.Debug("worker started")

	for job := range p.jobs {
		p.processJob(logger, job)
	}

	logger.Debug("worker stopped")
}

func (p *Pool) processJob(logger *slog.Logger, job *domain.Job) {
	logger = logger.With(
		slog.String("job_id", job.ID),
		slog.String("job_type", job.Type),
	)

	logger.Info("processing job")
	start := time.Now()

	handler, ok := p.registry.Get(job.Type)
	if !ok {
		logger.Error("no handler registered for job type")
		p.failJob(job, "no handler registered for job type: "+job.Type)
		return
	}

	// Create context with timeout based on job metadata or default
	ctx, cancel := context.WithTimeout(p.ctx, 5*time.Minute)
	defer cancel()

	err := handler.Handle(ctx, job)
	duration := time.Since(start)

	result := &domain.JobResult{
		JobID:     job.ID,
		Duration:  duration.Milliseconds(),
		CreatedAt: time.Now().UTC(),
	}

	if err != nil {
		logger.Error("job failed",
			slog.String("error", err.Error()),
			slog.Duration("duration", duration),
		)
		result.Success = false
		result.Error = err.Error()
		p.failJob(job, err.Error())
	} else {
		logger.Info("job completed", slog.Duration("duration", duration))
		result.Success = true
		p.completeJob(job)
	}

	// Save result
	if err := p.store.SaveResult(context.Background(), result); err != nil {
		logger.Error("failed to save job result", slog.String("error", err.Error()))
	}
}

func (p *Pool) completeJob(job *domain.Job) {
	job.MarkCompleted()
	if err := p.store.Update(context.Background(), job); err != nil {
		p.logger.Error("failed to mark job completed",
			slog.String("job_id", job.ID),
			slog.String("error", err.Error()),
		)
	}
}

func (p *Pool) failJob(job *domain.Job, errMsg string) {
	job.MarkFailed(errMsg)

	// If job can retry, calculate next run time with exponential backoff
	if job.Status == domain.JobStatusPending {
		nextRun := time.Now().Add(p.backoff.Duration(job.RetryCount))
		job.ScheduledAt = &nextRun
		job.Status = domain.JobStatusScheduled

		p.logger.Info("scheduling job retry",
			slog.String("job_id", job.ID),
			slog.Int("retry_count", job.RetryCount),
			slog.Time("next_run", nextRun),
		)
	}

	if err := p.store.Update(context.Background(), job); err != nil {
		p.logger.Error("failed to update failed job",
			slog.String("job_id", job.ID),
			slog.String("error", err.Error()),
		)
	}
}
