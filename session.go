package goravelnats

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const timeout = 5 * time.Second

var errProvider = errors.New("goravel-nats: register goravelnats.ServiceProvider to scope the driver to each request")

type driver struct {
	store    *store
	kv       jetstream.KeyValue
	key      string
	revision uint64
	readErr  error
}

func (*driver) Open(string, string) error { return nil }
func (*driver) Close() error              { return nil }
func (*driver) Gc(int) error              { return nil } // JetStream expires each key.

// Never put a browser's bearer credential in a NATS subject.
func sessionKey(id string) string {
	h := sha256.Sum256([]byte(id))
	return hex.EncodeToString(h[:])
}

func (d *driver) Read(id string) (string, error) {
	if d.kv == nil {
		return "", errProvider
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	d.key, d.revision = sessionKey(id), 0
	entry, err := d.kv.Get(ctx, d.key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return "", nil
	}
	if err != nil {
		// Goravel still calls Save after a failed read.
		d.readErr = err
		return "", err
	}
	d.revision = entry.Revision()
	return string(entry.Value()), nil
}

func (d *driver) Write(id, data string) error {
	if d.kv == nil {
		return errProvider
	}
	if d.readErr != nil {
		return d.readErr
	}
	key := sessionKey(id)
	var expected uint64
	if key == d.key {
		expected = d.revision
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	// Revision zero allows a new ID but cannot overwrite a logout tombstone.
	revision, err := d.kv.Update(ctx, key, []byte(data), expected)
	if err != nil {
		return err
	}
	d.key, d.revision = key, revision
	return nil
}

func (d *driver) Destroy(id string) error {
	if d.kv == nil {
		return errProvider
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return d.kv.Delete(ctx, sessionKey(id))
}
