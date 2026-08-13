package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/oooiik/payload-service/internal/config"
)

func appConfig(level string) config.AppConfig {
	return config.AppConfig{Env: config.EnvDev, LogLevel: level, ServiceName: "payload-api"}
}

// decode reads the single JSON record written to buf.
func decode(t *testing.T, buf *bytes.Buffer) map[string]any {
	t.Helper()
	var rec map[string]any
	require.NoError(t, json.Unmarshal(buf.Bytes(), &rec))
	return rec
}

func TestLoggerWritesJSONWithServiceAndVersion(t *testing.T) {
	var buf bytes.Buffer
	logger := newLogger(&buf, appConfig("info"))

	logger.Info("job processed", slog.String("job_id", "018f4a2e"))

	rec := decode(t, &buf)
	assert.Equal(t, "INFO", rec["level"])
	assert.Equal(t, "job processed", rec["msg"])
	assert.Equal(t, "payload-api", rec["service"])
	assert.Equal(t, Version, rec["version"])
	assert.Equal(t, "018f4a2e", rec["job_id"])
	assert.NotEmpty(t, rec["time"])
}

func TestLoggerInjectsTraceContext(t *testing.T) {
	var buf bytes.Buffer
	logger := newLogger(&buf, appConfig("info"))

	traceID, err := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	require.NoError(t, err)
	spanID, err := trace.SpanIDFromHex("00f067aa0ba902b7")
	require.NoError(t, err)
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID,
		SpanID:  spanID,
	}))

	logger.InfoContext(ctx, "job processed")

	rec := decode(t, &buf)
	assert.Equal(t, "4bf92f3577b34da6a3ce929d0e0e4736", rec[traceIDKey])
	assert.Equal(t, "00f067aa0ba902b7", rec[spanIDKey])
}

// Trace decoration must survive the With/WithGroup wrappers, otherwise a
// derived logger silently drops the correlation fields.
func TestLoggerKeepsTraceContextThroughWith(t *testing.T) {
	var buf bytes.Buffer
	traceID, err := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	require.NoError(t, err)
	spanID, err := trace.SpanIDFromHex("00f067aa0ba902b7")
	require.NoError(t, err)
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID,
		SpanID:  spanID,
	}))

	logger := newLogger(&buf, appConfig("info")).With("component", "worker")
	logger.InfoContext(ctx, "job processed")

	rec := decode(t, &buf)
	assert.Equal(t, "worker", rec["component"])
	assert.Equal(t, "4bf92f3577b34da6a3ce929d0e0e4736", rec[traceIDKey])
}

func TestLoggerWithoutSpanOmitsTraceFields(t *testing.T) {
	var buf bytes.Buffer
	logger := newLogger(&buf, appConfig("info"))

	logger.InfoContext(context.Background(), "starting up")

	rec := decode(t, &buf)
	assert.NotContains(t, rec, traceIDKey)
	assert.NotContains(t, rec, spanIDKey)
}

func TestLoggerHonoursConfiguredLevel(t *testing.T) {
	var buf bytes.Buffer
	logger := newLogger(&buf, appConfig("warn"))

	logger.Info("filtered out")
	assert.Empty(t, buf.String())

	logger.Warn("kept")
	assert.Contains(t, buf.String(), "kept")
}
