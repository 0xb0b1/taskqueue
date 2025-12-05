package domain

import "context"

// Handler processes jobs of a specific type.
type Handler interface {
	Handle(ctx context.Context, job *Job) error
}

// HandlerFunc is an adapter to allow the use of ordinary functions as handlers.
type HandlerFunc func(ctx context.Context, job *Job) error

func (f HandlerFunc) Handle(ctx context.Context, job *Job) error {
	return f(ctx, job)
}

// HandlerRegistry manages job handlers by type.
type HandlerRegistry struct {
	handlers map[string]Handler
}

func NewHandlerRegistry() *HandlerRegistry {
	return &HandlerRegistry{
		handlers: make(map[string]Handler),
	}
}

func (r *HandlerRegistry) Register(jobType string, handler Handler) {
	r.handlers[jobType] = handler
}

func (r *HandlerRegistry) RegisterFunc(jobType string, fn HandlerFunc) {
	r.handlers[jobType] = fn
}

func (r *HandlerRegistry) Get(jobType string) (Handler, bool) {
	h, ok := r.handlers[jobType]
	return h, ok
}
