// Package middleware holds the cross-cutting concerns of the HTTP layer:
// request identity, logging, metrics, recovery, body limits, rate limiting,
// CORS and the single place every error is turned into an RFC 9457 document.
//
// The order they are installed in is fixed by the router and matters: see
// httpapi.NewRouter.
package middleware

import (
	"context"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

// RequestIDHeader is both read and written: a client or an upstream proxy may
// supply the id, and the response always carries the one that was used.
const RequestIDHeader = "X-Request-Id"

// contextKey is unexported so no other package can collide with it.
type contextKey struct{ name string }

// requestIDKey addresses the request id inside a context.
var requestIDKey = &contextKey{name: "request_id"}

// maxRequestIDLen bounds what a client may impose on our logs.
const maxRequestIDLen = 128

// RequestID gives every request an identifier, reusing the client's when it
// sent one. It is not the trace id — a trace can be sampled away, while this
// id is always there — and the two are logged side by side.
func RequestID() gin.HandlerFunc {
	return func(c *gin.Context) {
		id := c.GetHeader(RequestIDHeader)
		if id == "" || len(id) > maxRequestIDLen {
			id = uuid.NewString()
		}

		c.Request = c.Request.WithContext(context.WithValue(c.Request.Context(), requestIDKey, id))
		c.Writer.Header().Set(RequestIDHeader, id)
		c.Next()
	}
}

// RequestIDFromContext returns the request id carried by ctx, or an empty
// string outside of a request.
func RequestIDFromContext(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey).(string)
	return id
}
