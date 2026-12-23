package goravelnats

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	contracts "github.com/goravel/framework/contracts/foundation"
	sessions "github.com/goravel/framework/contracts/session"
	"github.com/goravel/framework/foundation"
	"github.com/goravel/framework/session"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func connection(t *testing.T) *nats.Conn {
	t.Helper()
	url := os.Getenv("NATS_TEST_URL")
	if url == "" {
		t.Skip("set NATS_TEST_URL to a disposable JetStream server")
	}
	nc, err := nats.Connect(url)
	check(t, err)
	t.Cleanup(nc.Close)
	return nc
}

func TestSessionProvider(t *testing.T) {
	t.Setenv("APP_KEY", strings.Repeat("x", 32))
	nc := connection(t)
	other := connection(t)
	bucket := fmt.Sprintf("sessions_%d", time.Now().UnixNano())
	js, err := jetstream.New(other)
	check(t, err)
	defer js.DeleteKeyValue(t.Context(), bucket)

	connected := false
	foundation.App.MakeConfig().Add("session", map[string]any{
		"default": "nats", "cookie": "example", "lifetime": 15, "gc_interval": 0,
		"drivers": map[string]any{"nats": map[string]any{
			"driver": "custom",
			"via": Session(func() (*nats.Conn, error) {
				connected = true
				return nc, nil
			}, bucket),
		}},
	})
	app := foundation.Setup().WithProviders(func() []contracts.ServiceProvider {
		return []contracts.ServiceProvider{&ServiceProvider{}}
	}).Create()
	if connected {
		t.Fatal("boot opened a broker connection")
	}
	manager := app.MakeSession()
	if manager != session.SessionFacade {
		t.Fatal("middleware and container have different managers")
	}
	d1, err := manager.Driver()
	check(t, err)
	start := func(id string) sessions.Session {
		s, err := manager.BuildSession(d1, id)
		check(t, err)
		t.Cleanup(func() { manager.ReleaseSession(s) })
		s.Start()
		return s
	}
	s := start("")
	s.Put("user", "alice")
	check(t, s.Save())
	id := s.GetID()

	peer := store{bucket: bucket, connect: func() (*nats.Conn, error) { return other, nil }}
	kv, err := peer.open(t.Context(), 15)
	check(t, err)
	status, err := kv.Status(t.Context())
	check(t, err)
	if status.TTL() != 15*time.Minute || status.History() != 1 {
		t.Fatal("unexpected bucket settings")
	}
	if _, err := kv.Get(t.Context(), id); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Fatal("session ID exposed as a key")
	}
	d := &driver{kv: kv}
	remote, err := manager.BuildSession(d, id)
	check(t, err)
	defer manager.ReleaseSession(remote)
	remote.Start()
	if remote.Get("user") != "alice" {
		t.Fatal("session did not survive a change of connection")
	}
	left, right := start(id), start(id)
	left.Put("language", "en")
	right.Put("language", "fr")
	results := make(chan error, 2)
	go func() { results <- left.Save() }()
	go func() { results <- right.Save() }()
	a, b := <-results, <-results
	if a != nil {
		a, b = b, a
	}
	if a != nil || !errors.Is(b, jetstream.ErrKeyRevisionMismatch) {
		t.Fatalf("concurrent saves: %v, %v", a, b)
	}
	stale := start(id)
	check(t, remote.Regenerate(true))
	check(t, remote.Save())
	if err := stale.Save(); !errors.Is(err, jetstream.ErrKeyRevisionMismatch) {
		t.Fatalf("save after rotation: %v", err)
	}
	if start(id).Has("user") {
		t.Fatal("old ID still authenticated")
	}

	current := start(remote.GetID())
	late := start(remote.GetID())
	if current.Get("user") != "alice" {
		t.Fatal("rotation lost the login")
	}
	check(t, current.Invalidate())
	check(t, current.Save())
	if err := late.Save(); !errors.Is(err, jetstream.ErrKeyRevisionMismatch) {
		t.Fatalf("save after logout: %v", err)
	}
	if start(remote.GetID()).Has("user") {
		t.Fatal("logout was undone")
	}
	nc.Close()
	if _, err := d1.Read(id); err == nil {
		t.Fatal("closed connection reported a cache miss")
	}
	if err := d1.Write(id, ""); err == nil {
		t.Fatal("write succeeded after failed read")
	}
}

func TestExpiryAndConcurrentWrites(t *testing.T) {
	nc := connection(t)
	js, err := jetstream.New(nc)
	check(t, err)
	bucket := fmt.Sprintf("expiry_%d", time.Now().UnixNano())
	kv, err := js.CreateKeyValue(t.Context(), jetstream.KeyValueConfig{Bucket: bucket, TTL: 2 * time.Second})
	check(t, err)
	defer js.DeleteKeyValue(t.Context(), bucket)
	first, second := &driver{kv: kv}, &driver{kv: kv}
	const id = "test.*.>"
	check(t, first.Write(id, "one"))
	_, err = second.Read(id)
	check(t, err)
	check(t, first.Write(id, "two"))
	if err := second.Write(id, "stale"); !errors.Is(err, jetstream.ErrKeyRevisionMismatch) {
		t.Fatalf("stale write: %v", err)
	}
	deadline := time.Now().Add(8 * time.Second)
	for {
		data, err := second.Read(id)
		check(t, err)
		if data == "" {
			break
		}
		if data != "two" || time.Now().After(deadline) {
			t.Fatal("unexpected value or missed expiry")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := first.Write(id, "late"); !errors.Is(err, jetstream.ErrKeyRevisionMismatch) {
		t.Fatalf("save after expiration: %v", err)
	}
}
