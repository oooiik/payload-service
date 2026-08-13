// Package observability wires the service to its telemetry backends: the
// structured logger here, and (from phase 7 on) the OpenTelemetry tracer and
// meter providers.
package observability

import (
	"context"
	"io"
	"log/slog"
	"os"

	"go.opentelemetry.io/otel/trace"

	"github.com/oooiik/payload-service/internal/config"
)

// Version is the build version stamped into every log record. It is
// overridden at build time with -ldflags "-X ...observability.Version=<v>".
var Version = "dev"

// Log attribute keys used for trace correlation. Grafana's Loki datasource
// derives the Jaeger link from the trace_id field, so the names are part of
// the observability contract and must not drift.
const (
	traceIDKey = "trace_id"
	spanIDKey  = "span_id"
)

// NewLogger builds the process-wide JSON logger writing to stdout, tagged
// with the service name and build version, and correlating every record with
// the trace it was emitted in.
func NewLogger(cfg config.AppConfig) *slog.Logger {
	return newLogger(os.Stdout, cfg)
}

// newLogger is the testable core of NewLogger, with the sink injected.
func newLogger(w io.Writer, cfg config.AppConfig) *slog.Logger {
	handler := slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: parseLevel(cfg.LogLevel),
	})

	return slog.New(&traceHandler{Handler: handler}).With(
		slog.String("service", cfg.ServiceName),
		slog.String("version", Version),
	)
}

// parseLevel maps a configured level name onto its slog level. The name is
// already validated by config.Validate, so an unknown value can only mean a
// caller bypassed config and is treated as info.
func parseLevel(name string) slog.Level {
	switch name {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// traceHandler decorates records with the trace and span IDs of the span
// active in the record's context, which is what makes a log line clickable
// through to its trace in Jaeger.
type traceHandler struct {
	slog.Handler
}

// Handle adds trace_id and span_id when the context carries a recorded span.
func (h *traceHandler) Handle(ctx context.Context, rec slog.Record) error {
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		rec.AddAttrs(
			slog.String(traceIDKey, sc.TraceID().String()),
			slog.String(spanIDKey, sc.SpanID().String()),
		)
	}
	return h.Handler.Handle(ctx, rec)
}

// WithAttrs keeps the decoration in place when attributes are added.
func (h *traceHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &traceHandler{Handler: h.Handler.WithAttrs(attrs)}
}

// WithGroup keeps the decoration in place when a group is opened.
func (h *traceHandler) WithGroup(name string) slog.Handler {
	return &traceHandler{Handler: h.Handler.WithGroup(name)}
}
