package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/0xb0b1/taskqueue/internal/api/rest"
	"github.com/0xb0b1/taskqueue/internal/domain"
	"github.com/0xb0b1/taskqueue/internal/scheduler"
	"github.com/0xb0b1/taskqueue/internal/store"
	"github.com/0xb0b1/taskqueue/internal/worker"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Config struct {
	HTTPAddr     string
	MetricsAddr  string
	DatabaseURL  string
	Concurrency  int
	Queue        string
	PollInterval time.Duration
}

func main() {
	cfg := parseFlags()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	logger.Info("starting taskqueue server",
		slog.String("http_addr", cfg.HTTPAddr),
		slog.String("metrics_addr", cfg.MetricsAddr),
		slog.Int("concurrency", cfg.Concurrency),
		slog.String("queue", cfg.Queue),
	)

	// Initialize store
	jobStore, err := store.NewPostgresStore(cfg.DatabaseURL)
	if err != nil {
		logger.Error("failed to connect to database", slog.String("error", err.Error()))
		os.Exit(1)
	}
	defer jobStore.Close()

	// Initialize handler registry
	registry := domain.NewHandlerRegistry()

	// Register example handlers (in production, these would be loaded from plugins or config)
	registry.RegisterFunc("echo", domain.HandlerFunc(func(ctx context.Context, job *domain.Job) error {
		logger.Info("echo job executed", slog.String("payload", string(job.Payload)))
		return nil
	}))

	// Initialize worker pool
	poolCfg := worker.PoolConfig{
		Concurrency:   cfg.Concurrency,
		Queue:         cfg.Queue,
		PollInterval:  cfg.PollInterval,
		BatchSize:     10,
		ShutdownGrace: 30 * time.Second,
	}
	pool := worker.NewPool(poolCfg, jobStore, registry, logger)

	// Initialize scheduler
	schedCfg := scheduler.DefaultConfig()
	sched := scheduler.New(schedCfg, jobStore, logger)

	// Initialize REST API
	restHandler := rest.NewHandler(jobStore, logger)
	mux := http.NewServeMux()
	restHandler.RegisterRoutes(mux)

	httpServer := &http.Server{
		Addr:         cfg.HTTPAddr,
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// Initialize metrics server
	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", promhttp.Handler())
	metricsServer := &http.Server{
		Addr:    cfg.MetricsAddr,
		Handler: metricsMux,
	}

	// Start components
	pool.Start()
	sched.Start()

	go func() {
		logger.Info("starting HTTP server", slog.String("addr", cfg.HTTPAddr))
		if err := httpServer.ListenAndServe(); err != http.ErrServerClosed {
			logger.Error("HTTP server error", slog.String("error", err.Error()))
		}
	}()

	go func() {
		logger.Info("starting metrics server", slog.String("addr", cfg.MetricsAddr))
		if err := metricsServer.ListenAndServe(); err != http.ErrServerClosed {
			logger.Error("metrics server error", slog.String("error", err.Error()))
		}
	}()

	// Wait for shutdown signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down server...")

	// Graceful shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Stop accepting new jobs
	pool.Stop()
	sched.Stop()

	// Shutdown HTTP servers
	if err := httpServer.Shutdown(ctx); err != nil {
		logger.Error("HTTP server shutdown error", slog.String("error", err.Error()))
	}
	if err := metricsServer.Shutdown(ctx); err != nil {
		logger.Error("metrics server shutdown error", slog.String("error", err.Error()))
	}

	logger.Info("server stopped")
}

func parseFlags() Config {
	cfg := Config{}

	flag.StringVar(&cfg.HTTPAddr, "http-addr", getEnvOrDefault("HTTP_ADDR", ":8080"), "HTTP server address")
	flag.StringVar(&cfg.MetricsAddr, "metrics-addr", getEnvOrDefault("METRICS_ADDR", ":9090"), "Metrics server address")
	flag.StringVar(&cfg.DatabaseURL, "database-url", getEnvOrDefault("DATABASE_URL", "postgres://localhost:5432/taskqueue?sslmode=disable"), "PostgreSQL connection URL")
	flag.IntVar(&cfg.Concurrency, "concurrency", 10, "Number of concurrent workers")
	flag.StringVar(&cfg.Queue, "queue", "default", "Queue name to process")
	flag.DurationVar(&cfg.PollInterval, "poll-interval", time.Second, "Job polling interval")

	flag.Parse()

	return cfg
}

func getEnvOrDefault(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
