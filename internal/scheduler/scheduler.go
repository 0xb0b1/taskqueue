package scheduler

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/0xb0b1/taskqueue/internal/store"
)

type Config struct {
	PollInterval time.Duration
	BatchSize    int
}

func DefaultConfig() Config {
	return Config{
		PollInterval: 5 * time.Second,
		BatchSize:    100,
	}
}

type Scheduler struct {
	config Config
	store  store.JobStore
	logger *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func New(cfg Config, st store.JobStore, logger *slog.Logger) *Scheduler {
	ctx, cancel := context.WithCancel(context.Background())

	return &Scheduler{
		config: cfg,
		store:  st,
		logger: logger,
		ctx:    ctx,
		cancel: cancel,
	}
}

func (s *Scheduler) Start() {
	s.logger.Info("starting scheduler",
		slog.Duration("poll_interval", s.config.PollInterval),
		slog.Int("batch_size", s.config.BatchSize),
	)

	s.wg.Add(1)
	go s.run()
}

func (s *Scheduler) Stop() {
	s.logger.Info("stopping scheduler")
	s.cancel()
	s.wg.Wait()
	s.logger.Info("scheduler stopped")
}

func (s *Scheduler) run() {
	defer s.wg.Done()

	ticker := time.NewTicker(s.config.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			s.processScheduledJobs()
		}
	}
}

func (s *Scheduler) processScheduledJobs() {
	ctx, cancel := context.WithTimeout(s.ctx, 30*time.Second)
	defer cancel()

	now := time.Now().UTC()
	jobs, err := s.store.FetchScheduled(ctx, now, s.config.BatchSize)
	if err != nil {
		s.logger.Error("failed to fetch scheduled jobs", slog.String("error", err.Error()))
		return
	}

	if len(jobs) > 0 {
		s.logger.Info("activated scheduled jobs", slog.Int("count", len(jobs)))
	}
}
