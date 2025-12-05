package domain

import (
	"context"
	"errors"
	"testing"
)

func TestHandlerRegistry(t *testing.T) {
	registry := NewHandlerRegistry()

	t.Run("register and get handler", func(t *testing.T) {
		called := false
		registry.RegisterFunc("test", HandlerFunc(func(ctx context.Context, job *Job) error {
			called = true
			return nil
		}))

		handler, ok := registry.Get("test")
		if !ok {
			t.Fatal("handler not found")
		}

		err := handler.Handle(context.Background(), &Job{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if !called {
			t.Error("handler was not called")
		}
	})

	t.Run("get non-existent handler", func(t *testing.T) {
		_, ok := registry.Get("nonexistent")
		if ok {
			t.Error("should not find non-existent handler")
		}
	})

	t.Run("handler returns error", func(t *testing.T) {
		expectedErr := errors.New("handler error")
		registry.RegisterFunc("error", HandlerFunc(func(ctx context.Context, job *Job) error {
			return expectedErr
		}))

		handler, ok := registry.Get("error")
		if !ok {
			t.Fatal("handler not found")
		}

		err := handler.Handle(context.Background(), &Job{})
		if err != expectedErr {
			t.Errorf("got error %v, want %v", err, expectedErr)
		}
	})
}
