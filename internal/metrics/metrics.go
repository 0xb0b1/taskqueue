package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	JobsCreated = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "taskqueue_jobs_created_total",
			Help: "Total number of jobs created",
		},
		[]string{"queue", "type"},
	)

	JobsProcessed = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "taskqueue_jobs_processed_total",
			Help: "Total number of jobs processed",
		},
		[]string{"queue", "type", "status"},
	)

	JobsInFlight = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "taskqueue_jobs_in_flight",
			Help: "Number of jobs currently being processed",
		},
		[]string{"queue"},
	)

	JobDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "taskqueue_job_duration_seconds",
			Help:    "Duration of job processing in seconds",
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 15), // 1ms to ~16s
		},
		[]string{"queue", "type"},
	)

	JobRetries = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "taskqueue_job_retries_total",
			Help: "Total number of job retries",
		},
		[]string{"queue", "type"},
	)

	QueueDepth = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "taskqueue_queue_depth",
			Help: "Number of pending jobs in queue",
		},
		[]string{"queue", "status"},
	)

	WorkerPoolSize = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "taskqueue_worker_pool_size",
			Help: "Number of workers in the pool",
		},
		[]string{"queue"},
	)

	StoreLatency = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "taskqueue_store_latency_seconds",
			Help:    "Latency of store operations in seconds",
			Buckets: prometheus.ExponentialBuckets(0.0001, 2, 12), // 0.1ms to ~200ms
		},
		[]string{"operation"},
	)
)
