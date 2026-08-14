package observability_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/observability"
)

// scrape installs the providers, records one sample into every instrument and
// returns the exposition text a Prometheus scrape would see.
func scrape(t *testing.T) string {
	t.Helper()

	telemetry, err := observability.Init(t.Context(),
		config.AppConfig{Env: config.EnvDev, ServiceName: "payload-api"},
		// No endpoint: nothing is exported anywhere, the meter provider is all
		// this test needs.
		config.OTelConfig{ServiceName: "payload-api", TracesSampler: observability.SamplerAlwaysOn, TracesSamplerArg: 1},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = telemetry.Shutdown(context.Background()) })

	metrics, err := observability.NewMetrics()
	require.NoError(t, err)

	require.NoError(t, metrics.WatchDBConnections(func() int64 { return 3 }))

	ctx := t.Context()
	metrics.ObserveHTTP(ctx, http.MethodPost, "/api/v1/jobs", http.StatusAccepted, 120*time.Millisecond, 2048)
	metrics.JobCreated(ctx, "image", 4096)
	metrics.JobQueueWait(ctx, "image", 900*time.Millisecond)
	metrics.JobAttempt(ctx, "image", observability.OutcomeSucceeded, 2*time.Second, true)
	metrics.JobCompleted(ctx, "image", "succeeded")
	metrics.DeadLettered(ctx)
	metrics.ProcessorCall(ctx, "none", "200", 1500*time.Millisecond)
	metrics.ObjectStoreOp(ctx, "put", 40*time.Millisecond)
	metrics.SetQueuePending(ctx, "PAYLOADS", "worker-durable", 7)

	rec := httptest.NewRecorder()
	telemetry.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	require.Equal(t, http.StatusOK, rec.Code)

	return rec.Body.String()
}

// TestExposedMetricNamesMatchTheDesign is the guard on the metric schema: the
// dashboards of SYSTEM_DESIGN.md 9.5 query these names literally, so a rename
// — by us or by a change in how the exporter derives them — has to fail here
// rather than as four empty dashboards.
func TestExposedMetricNamesMatchTheDesign(t *testing.T) {
	body := scrape(t)

	for _, name := range []string{
		// HTTP (RED)
		"http_requests_total",
		"http_request_duration_seconds_bucket",
		"http_request_size_bytes_bucket",
		// business
		"jobs_created_total",
		"jobs_completed_total",
		"job_processing_duration_seconds_bucket",
		"job_queue_wait_seconds_bucket",
		"job_attempts_total",
		"job_payload_bytes_bucket",
		// infrastructure
		"queue_pending_messages",
		"queue_redelivered_total",
		"dlq_messages_total",
		"processor_call_duration_seconds_bucket",
		"processor_calls_total",
		"objectstore_operation_duration_seconds_bucket",
		"db_connections_in_use",
		// the runtime collectors that come with the registry
		"go_goroutines",
	} {
		assert.Contains(t, body, name, "metric %s is missing from the scrape", name)
	}
}

// TestExposedMetricsCarryTheDesignsLabels pins the label names too: a
// dashboard breaks just as thoroughly on a renamed label as on a renamed
// metric.
func TestExposedMetricsCarryTheDesignsLabels(t *testing.T) {
	body := scrape(t)

	for _, label := range []string{
		`method="POST"`,
		`route="/api/v1/jobs"`,
		`status="202"`,
		`type="image"`,
		`outcome="succeeded"`,
		`scenario="none"`,
		`status_code="200"`,
		`op="put"`,
		`stream="PAYLOADS"`,
		`consumer="worker-durable"`,
	} {
		assert.Contains(t, body, label, "label %s is missing from the scrape", label)
	}
}

// TestScrapeCarriesNoScopeOrTargetSeries checks the exporter options that keep
// the exposition close to the design: the OpenTelemetry-specific scope labels
// and the target_info series would otherwise appear on and beside every
// series (docs/adr/0016).
func TestScrapeCarriesNoScopeOrTargetSeries(t *testing.T) {
	body := scrape(t)

	assert.NotContains(t, body, "otel_scope_name")
	assert.NotContains(t, body, "target_info")
	// The unit suffix is not appended either, or every histogram would be
	// exposed as ..._seconds_seconds.
	assert.NotContains(t, body, "_seconds_seconds")
	assert.NotContains(t, body, "_bytes_bytes")
}

// TestNilMetricsRecordNothing covers the contract the unit tests of the other
// packages rely on: they build their subject with a nil *Metrics.
func TestNilMetricsRecordNothing(t *testing.T) {
	var m *observability.Metrics

	require.NotPanics(t, func() {
		ctx := t.Context()
		m.ObserveHTTP(ctx, http.MethodGet, "/healthz", http.StatusOK, time.Millisecond, 0)
		m.JobCreated(ctx, "text", 10)
		m.JobQueueWait(ctx, "text", time.Second)
		m.JobAttempt(ctx, "text", observability.OutcomeRetryable, time.Second, false)
		m.JobCompleted(ctx, "text", "failed")
		m.DeadLettered(ctx)
		m.ProcessorCall(ctx, "fail", "503", time.Second)
		m.ObjectStoreOp(ctx, "stat", time.Millisecond)
		m.SetQueuePending(ctx, "PAYLOADS", "worker-durable", 0)
		require.NoError(t, m.WatchDBConnections(func() int64 { return 0 }))
	})
}
