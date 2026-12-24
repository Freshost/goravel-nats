package goravelnats

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/goravel/framework/foundation"
	"github.com/nats-io/nats.go"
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

func TestConnectionProviderSharesReadyClient(t *testing.T) {
	url := os.Getenv("NATS_TEST_URL")
	if url == "" {
		t.Skip("requires NATS_TEST_URL")
	}
	app := foundation.App
	provider := ConnectionProvider{URL: url, Options: []nats.Option{nats.CustomInboxPrefix("_TEST")}}
	provider.Register(app)
	first, err := Instance(app)
	check(t, err)
	defer first.Close()
	second, err := Instance(app)
	check(t, err)
	if first != second || !first.IsConnected() {
		t.Fatal("expected a shared connected client")
	}
}
