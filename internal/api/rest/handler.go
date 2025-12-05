package rest

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/0xb0b1/taskqueue/internal/domain"
	"github.com/0xb0b1/taskqueue/internal/store"
)

type Handler struct {
	store  store.JobStore
	logger *slog.Logger
}

func NewHandler(st store.JobStore, logger *slog.Logger) *Handler {
	return &Handler{
		store:  st,
		logger: logger,
	}
}

func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/v1/jobs", h.CreateJob)
	mux.HandleFunc("GET /api/v1/jobs/{id}", h.GetJob)
	mux.HandleFunc("DELETE /api/v1/jobs/{id}", h.DeleteJob)
	mux.HandleFunc("GET /api/v1/jobs/{id}/result", h.GetJobResult)
	mux.HandleFunc("GET /api/v1/queues/{queue}/jobs", h.ListQueueJobs)
	mux.HandleFunc("GET /api/v1/queues/{queue}/stats", h.GetQueueStats)
	mux.HandleFunc("GET /api/v1/health", h.Health)
}

type CreateJobPayload struct {
	Queue       string            `json:"queue"`
	Type        string            `json:"type"`
	Payload     json.RawMessage   `json:"payload"`
	Priority    int               `json:"priority"`
	MaxRetries  int               `json:"max_retries"`
	ScheduledAt *string           `json:"scheduled_at,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

type APIResponse struct {
	Success bool        `json:"success"`
	Data    interface{} `json:"data,omitempty"`
	Error   string      `json:"error,omitempty"`
}

func (h *Handler) CreateJob(w http.ResponseWriter, r *http.Request) {
	var payload CreateJobPayload
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		h.jsonError(w, "invalid request body", http.StatusBadRequest)
		return
	}

	if payload.Type == "" {
		h.jsonError(w, "job type is required", http.StatusBadRequest)
		return
	}

	req := domain.CreateJobRequest{
		Queue:      payload.Queue,
		Type:       payload.Type,
		Payload:    payload.Payload,
		Priority:   payload.Priority,
		MaxRetries: payload.MaxRetries,
		Metadata:   payload.Metadata,
	}

	if payload.ScheduledAt != nil {
		// Parse RFC3339 timestamp
		t, err := parseTime(*payload.ScheduledAt)
		if err != nil {
			h.jsonError(w, "invalid scheduled_at format, use RFC3339", http.StatusBadRequest)
			return
		}
		req.ScheduledAt = &t
	}

	job := domain.NewJob(req)
	if err := h.store.Create(r.Context(), job); err != nil {
		h.logger.Error("failed to create job", slog.String("error", err.Error()))
		h.jsonError(w, "failed to create job", http.StatusInternalServerError)
		return
	}

	h.logger.Info("job created",
		slog.String("job_id", job.ID),
		slog.String("job_type", job.Type),
		slog.String("queue", job.Queue),
	)

	h.jsonResponse(w, job, http.StatusCreated)
}

func (h *Handler) GetJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		h.jsonError(w, "job id is required", http.StatusBadRequest)
		return
	}

	job, err := h.store.Get(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		h.jsonError(w, "job not found", http.StatusNotFound)
		return
	}
	if err != nil {
		h.logger.Error("failed to get job", slog.String("error", err.Error()))
		h.jsonError(w, "failed to get job", http.StatusInternalServerError)
		return
	}

	h.jsonResponse(w, job, http.StatusOK)
}

func (h *Handler) DeleteJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		h.jsonError(w, "job id is required", http.StatusBadRequest)
		return
	}

	err := h.store.Delete(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		h.jsonError(w, "job not found", http.StatusNotFound)
		return
	}
	if err != nil {
		h.logger.Error("failed to delete job", slog.String("error", err.Error()))
		h.jsonError(w, "failed to delete job", http.StatusInternalServerError)
		return
	}

	h.jsonResponse(w, map[string]string{"message": "job deleted"}, http.StatusOK)
}

func (h *Handler) GetJobResult(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		h.jsonError(w, "job id is required", http.StatusBadRequest)
		return
	}

	result, err := h.store.GetResult(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		h.jsonError(w, "job result not found", http.StatusNotFound)
		return
	}
	if err != nil {
		h.logger.Error("failed to get job result", slog.String("error", err.Error()))
		h.jsonError(w, "failed to get job result", http.StatusInternalServerError)
		return
	}

	h.jsonResponse(w, result, http.StatusOK)
}

func (h *Handler) ListQueueJobs(w http.ResponseWriter, r *http.Request) {
	queue := r.PathValue("queue")
	if queue == "" {
		h.jsonError(w, "queue name is required", http.StatusBadRequest)
		return
	}

	limit := 50
	offset := 0

	if l := r.URL.Query().Get("limit"); l != "" {
		if parsed, err := strconv.Atoi(l); err == nil && parsed > 0 && parsed <= 100 {
			limit = parsed
		}
	}
	if o := r.URL.Query().Get("offset"); o != "" {
		if parsed, err := strconv.Atoi(o); err == nil && parsed >= 0 {
			offset = parsed
		}
	}

	jobs, err := h.store.ListByQueue(r.Context(), queue, limit, offset)
	if err != nil {
		h.logger.Error("failed to list queue jobs", slog.String("error", err.Error()))
		h.jsonError(w, "failed to list jobs", http.StatusInternalServerError)
		return
	}

	h.jsonResponse(w, map[string]interface{}{
		"jobs":   jobs,
		"limit":  limit,
		"offset": offset,
	}, http.StatusOK)
}

func (h *Handler) GetQueueStats(w http.ResponseWriter, r *http.Request) {
	queue := r.PathValue("queue")
	if queue == "" {
		h.jsonError(w, "queue name is required", http.StatusBadRequest)
		return
	}

	stats, err := h.store.Stats(r.Context(), queue)
	if err != nil {
		h.logger.Error("failed to get queue stats", slog.String("error", err.Error()))
		h.jsonError(w, "failed to get queue stats", http.StatusInternalServerError)
		return
	}

	h.jsonResponse(w, stats, http.StatusOK)
}

func (h *Handler) Health(w http.ResponseWriter, r *http.Request) {
	if err := h.store.Ping(r.Context()); err != nil {
		h.jsonError(w, "database unhealthy", http.StatusServiceUnavailable)
		return
	}

	h.jsonResponse(w, map[string]string{"status": "healthy"}, http.StatusOK)
}

func (h *Handler) jsonResponse(w http.ResponseWriter, data interface{}, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(APIResponse{
		Success: true,
		Data:    data,
	})
}

func (h *Handler) jsonError(w http.ResponseWriter, msg string, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(APIResponse{
		Success: false,
		Error:   msg,
	})
}

func parseTime(s string) (time.Time, error) {
	return time.Parse(time.RFC3339, s)
}
