# Goravel NATS

Share Goravel HTTP sessions across application instances using [NATS JetStream KV](https://docs.nats.io/nats-concepts/jetstream/key-value-store). The driver reuses an application-owned NATS connection and keeps Goravel's session middleware, cookies and serialization.

## Install

Requires Go 1.26+, Goravel Framework 1.18 and a JetStream server with file storage. CI uses NATS Server 2.15.4.

```sh
go get github.com/Freshost/goravel-nats@v0.3.0
```

In `bootstrap/providers.go`, replace `&session.ServiceProvider{}` with `&goravelnats.ServiceProvider{}` at the same position. Import `github.com/Freshost/goravel-nats` as `goravelnats`. Register the provider only once.

In `config/session.go`, use the following entries in the existing session configuration. Keep your cookie settings. Import the same package and `github.com/nats-io/nats.go`.

```go
"default": "nats",
"drivers": map[string]any{
    "nats": map[string]any{
        "driver": "custom",
        "via": goravelnats.Session(func() (*nats.Conn, error) {
            return sharedNATS()
        }, "MY_APP_HTTP_SESSIONS"),
    },
},
"lifetime": config.Env("SESSION_LIFETIME", 120),
"gc_interval": -1,
```

Replace `sharedNATS()` with your application's connection resolver. The application owns reconnects and shutdown. Choose a separate bucket per application and environment. Use the same bucket and cookie configuration on all replicas. Existing file sessions require a new login.

Use `goravelnats.StartSession()` on browser routes before authentication, in place of Goravel's default session middleware. A failed store read stops the request with HTTP 503 and leaves the cookie untouched. Missing and expired keys still start anonymous sessions. Keep using [Goravel's session API](https://www.goravel.dev/the-basics/session.html) in controllers.

## Operations

- The first `app.MakeSession().Driver()` call opens or creates a file-backed bucket with one revision per key. Call it at HTTP startup and handle the error to catch configuration problems before accepting traffic. CLI commands can boot without connecting.
- Changes are written immediately on save. Unchanged sessions renew after five minutes or one tenth of the configured lifetime, whichever is shorter. Expiration is measured from the last persisted save, so idle time can be shorter than the cookie lifetime by up to that interval. Changing the lifetime requires a coordinated bucket configuration change. Use persistent storage on the broker.
- Session IDs are hashed before use as keys. Values contain Goravel's serialized session data. Restrict access to trusted API processes and protect the NATS connection and storage.
- Each session saves against the revision it read. A concurrent change, logout or expiration can cause `Save()` to return `jetstream.ErrKeyRevisionMismatch`. Reload current state before retrying an application operation. Never retry a stale snapshot as an unconditional write.
- Session middleware saves after the handler returns. For handlers that return a response and require confirmed persistence, register `goravelnats.CommitSession(handler)` inside `StartSession()`. It saves once before rendering. If saving fails, it removes all outgoing `Set-Cookie` headers and returns HTTP 503. Do not use it with streaming handlers or direct response writes. A broker outage has no local fallback.

## Tests

GitHub Actions runs `go test -v -race ./...` with `NATS_TEST_URL` pointing to an isolated JetStream server. The integration tests create and delete their own buckets. They skip when the variable is unset.

[MIT license](LICENSE)

## Optional shared connection

Register `&goravelnats.ConnectionProvider{URL: os.Getenv("NATS_URL")}` alongside
the session provider, or independently in a worker. Resolve the native client
with `goravelnats.Instance(app)` from the session callback or other services.
The first resolution waits for a connected client for up to 90 seconds.
The application drains the shared connection on shutdown. Use the provider's
`Options` field for native client settings such as the inbox prefix.

## JetStream queues

Use `NewQueue(js, stream, prefix, jobs)` as the custom Goravel queue driver.
Provision a work queue stream over `prefix.*` and an explicit-ack durable
pull consumer per queue, named after the queue and filtered to `prefix.name`.
Register the same job signatures on all consumers. Reuse a task UUID only
when retrying publication of that task within the deduplication window.

Goravel 1.18 calls Delete even on final handler failure. Jobs can implement Settlement to check a durable outcome in Delete. Return a positive delay to request broker redelivery or an error to leave the message unacknowledged. For manual consumption, use Receive and call Reservation.Retry on transient errors,
InProgress for long tasks and Delete only after a durable outcome.
