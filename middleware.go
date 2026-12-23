package goravelnats

import (
	"log"

	"github.com/goravel/framework/contracts/http"
	"github.com/goravel/framework/session"
)

// StartSession loads one session before authentication. An unavailable
// store returns HTTP 503 without issuing a replacement cookie.
func StartSession() http.Middleware { return startSession{} }

type startSession struct{}
type committedKey struct{}

// CommitSession saves before Goravel renders the handler's response. Use
// inside StartSession on handlers that return a response without writing
// directly. Failed saves discard outgoing cookies and return HTTP 503.
func CommitSession(next http.HandlerFunc) http.HandlerFunc {
	return func(ctx http.Context) http.Response {
		current := ctx.Request().Session()
		if current != nil {
			response := next(ctx)
			// A failed commit must not be retried after returning an error.
			ctx.WithValue(committedKey{}, true)
			if err := current.Save(); err == nil {
				return response
			} else {
				log.Printf("goravel-nats: session commit failed: %v", err)
			}
		}
		ctx.Response().Writer().Header().Del("Set-Cookie")
		return ctx.Response().Json(503, http.Json{"message": "Session storage is temporarily unavailable."})
	}
}

func (startSession) Signature() string { return "goravel-nats:start_session" }

func (startSession) Handle(ctx http.Context) {
	req := ctx.Request()
	if req.HasSession() {
		req.Next()
		return
	}
	unavailable := func() {
		_ = ctx.Response().Json(503, http.Json{"message": "Session storage is temporarily unavailable."}).Abort()
	}
	manager, ok := session.SessionFacade.(*sessionManager)
	if !ok {
		unavailable()
		return
	}
	handler, err := manager.Driver()
	d, ok := handler.(*driver)
	if err != nil || !ok {
		unavailable()
		return
	}
	// Driver already returned a private request instance. Retain it to see
	// read errors that Goravel's Session.Start cannot return.
	current, err := manager.Manager.BuildSession(d)
	if err != nil {
		unavailable()
		return
	}
	defer manager.ReleaseSession(current)
	current.SetID(req.Cookie(current.GetName()))
	if !current.Start() || d.readErr != nil {
		unavailable()
		return
	}
	req.SetSession(current)
	session.WriteCookie(ctx, current)
	req.Next()
	if ctx.Value(committedKey{}) == true {
		return
	}
	if err := current.Save(); err != nil {
		log.Printf("goravel-nats: session save failed: %v", err)
	}
}
