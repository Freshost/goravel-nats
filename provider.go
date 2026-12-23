// Package goravelnats stores Goravel HTTP sessions in NATS JetStream KV.
package goravelnats

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/goravel/framework/contracts/binding"
	"github.com/goravel/framework/contracts/foundation"
	contracts "github.com/goravel/framework/contracts/session"
	"github.com/goravel/framework/session"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// ServiceProvider replaces the framework session provider. It keeps Goravel's
// session pool and gives each request its own optimistic concurrency state.
type ServiceProvider struct{ session.ServiceProvider }

func (p *ServiceProvider) Boot(app foundation.Application) {
	manager := app.MakeSession()
	app.Fresh(binding.Session)
	app.Instance(binding.Session, &sessionManager{
		Manager: manager,
		ctx:     app.Context(),
		minutes: app.MakeConfig().GetInt("session.lifetime", 120),
	})
	p.ServiceProvider.Boot(app)
}

type sessionManager struct {
	contracts.Manager
	ctx     context.Context
	minutes int
}

func (m *sessionManager) Driver(name ...string) (contracts.Driver, error) {
	d, err := m.Manager.Driver(name...)
	prototype, ok := d.(*driver)
	if err != nil || !ok {
		return d, err
	}
	kv, err := prototype.store.open(m.ctx, m.minutes)
	if err != nil {
		return nil, err
	}
	return &driver{kv: kv, refresh: min(5*time.Minute, time.Duration(m.minutes)*time.Minute/10)}, nil
}

// BuildSession also accepts a driver reused by a caller across sessions.
func (m *sessionManager) BuildSession(d contracts.Driver, id ...string) (contracts.Session, error) {
	if source, ok := d.(*driver); ok {
		d = &driver{kv: source.kv, refresh: source.refresh}
	}
	return m.Manager.BuildSession(d, id...)
}

// Session returns the via factory for a custom Goravel session driver.
// connect must return an application-owned connection. The first call to
// Manager.Driver opens the bucket, so CLI commands need no running broker.
func Session(connect func() (*nats.Conn, error), bucket string) func() (contracts.Driver, error) {
	return func() (contracts.Driver, error) {
		return &driver{store: &store{connect: connect, bucket: bucket}}, nil
	}
}

type store struct {
	mu      sync.Mutex
	connect func() (*nats.Conn, error)
	bucket  string
	kv      jetstream.KeyValue
}

func (s *store) open(parent context.Context, minutes int) (jetstream.KeyValue, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.kv != nil {
		return s.kv, nil
	}
	if s.connect == nil || s.bucket == "" || minutes <= 0 || int64(minutes) > maxLifetimeMinutes {
		return nil, errors.New("goravel-nats: a connection, bucket and positive session lifetime are required")
	}
	nc, err := s.connect()
	if err != nil {
		return nil, err
	}
	if nc == nil {
		return nil, errors.New("goravel-nats: missing connection")
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:  s.bucket,
		Storage: jetstream.FileStorage,
		History: 1,
		TTL:     time.Duration(minutes) * time.Minute,
	})
	if err != nil {
		return nil, err
	}
	s.kv = kv
	return kv, nil
}

const maxLifetimeMinutes = (1<<63 - 1) / int64(time.Minute)
