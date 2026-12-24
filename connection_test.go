package goravelnats

import (
	"context"
	"errors"
	"testing"
)

func TestConnectRequiresURLAndActiveContext(t *testing.T) {
	if nc, err := Connect(t.Context(), ""); err == nil || nc != nil {
		t.Fatal("empty URL must not connect to localhost")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Connect(ctx, "nats://localhost"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
}
