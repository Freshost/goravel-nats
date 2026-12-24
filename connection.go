package goravelnats

import (
	"context"
	"errors"
	"time"

	"github.com/goravel/framework/contracts/binding"
	"github.com/goravel/framework/contracts/foundation"
	"github.com/nats-io/nats.go"
)

const connectionBinding = "goravel.nats.connection"

// ConnectionProvider can be registered independently of HTTP sessions.
type ConnectionProvider struct {
	URL     string
	Options []nats.Option
}

func (*ConnectionProvider) Relationship() binding.Relationship {
	return binding.Relationship{Bindings: []string{connectionBinding}}
}
func (*ConnectionProvider) Boot(foundation.Application) {}
func (p *ConnectionProvider) Register(app foundation.Application) {
	app.Singleton(connectionBinding, func(app foundation.Application) (any, error) {
		nc, err := Connect(app.Context(), p.URL, p.Options...)
		if err != nil {
			return nil, err
		}
		context.AfterFunc(app.Context(), func() {
			if err := nc.Drain(); err != nil {
				nc.Close()
			}
		})
		return nc, nil
	})
}

// Instance resolves the application's shared connection.
func Instance(app foundation.Application) (*nats.Conn, error) {
	if app == nil {
		return nil, errors.New("goravel-nats: application is required")
	}
	v, err := app.Make(connectionBinding)
	if err != nil {
		return nil, err
	}
	nc, ok := v.(*nats.Conn)
	if !ok || nc == nil {
		return nil, errors.New("goravel-nats: missing connection provider")
	}
	return nc, nil
}

// Connect waits for the initial handshake even when retrying failed connects.
// Callers outside ConnectionProvider own the returned connection.
func Connect(parent context.Context, url string, options ...nats.Option) (*nats.Conn, error) {
	if parent == nil {
		return nil, errors.New("goravel-nats: application context is required")
	}
	if url == "" {
		return nil, errors.New("goravel-nats: server URL is required")
	}
	if err := parent.Err(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(parent, 90*time.Second)
	defer cancel()
	defaults := []nats.Option{nats.Timeout(3 * time.Second), nats.RetryOnFailedConnect(true), nats.IgnoreAuthErrorAbort(), nats.MaxReconnects(-1), nats.ReconnectBufSize(-1)}
	nc, err := nats.Connect(url, append(defaults, options...)...)
	if err != nil {
		return nil, errors.New("goravel-nats: connection failed")
	}
	// The client may return before its first successful connection. Delay
	// subscriptions and JetStream provisioning until the handshake completes.
	status := nc.StatusChanged(nats.CONNECTED, nats.CLOSED)
	defer nc.RemoveStatusListener(status)
	for !nc.IsConnected() {
		if nc.IsClosed() {
			return nil, errors.New("NATS connection closed during startup")
		}
		select {
		case <-ctx.Done():
			nc.Close()
			return nil, ctx.Err()
		case <-status:
		}
	}
	return nc, nil
}
