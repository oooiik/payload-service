package middleware

import (
	"log/slog"
	"time"

	"github.com/gin-gonic/gin"
)

// slowRequestThreshold is the latency above which a successful request is
// still worth a warning: an upload of half a gigabyte is normal, a slow
// listing is not.
const slowRequestThreshold = 5 * time.Second

// Logging writes one structured record per request. The trace id is not
// added here — the logger's handler takes it from the context, so every
// record inside the request carries it too, not just this one.
//
// skipPaths are logged only when they fail: a probe answering 200 every few
// seconds says nothing, and drowns out what does.
func Logging(log *slog.Logger, skipPaths ...string) gin.HandlerFunc {
	skip := make(map[string]bool, len(skipPaths))
	for _, path := range skipPaths {
		skip[path] = true
	}

	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		elapsed := time.Since(start)

		if skip[c.Request.URL.Path] && c.Writer.Status() < 400 {
			return
		}

		attrs := []any{
			slog.String("method", c.Request.Method),
			slog.String("path", c.Request.URL.Path),
			slog.String("route", routeOf(c)),
			slog.Int("status", c.Writer.Status()),
			slog.Int64("duration_ms", elapsed.Milliseconds()),
			slog.Int("response_bytes", c.Writer.Size()),
			slog.String("client_ip", c.ClientIP()),
			slog.String("request_id", RequestIDFromContext(c.Request.Context())),
		}
		if err := c.Errors.Last(); err != nil {
			attrs = append(attrs, slog.Any("error", err.Err))
		}

		ctx := c.Request.Context()
		switch {
		case c.Writer.Status() >= 500:
			log.ErrorContext(ctx, "request failed", attrs...)
		case c.Writer.Status() >= 400, elapsed > slowRequestThreshold:
			log.WarnContext(ctx, "request completed", attrs...)
		default:
			log.InfoContext(ctx, "request completed", attrs...)
		}
	}
}

// routeOf returns the matched route template, which is what may be used as a
// metric label or a log dimension. An unmatched request has none, and its raw
// path must not become one.
func routeOf(c *gin.Context) string {
	if route := c.FullPath(); route != "" {
		return route
	}
	return "unmatched"
}
