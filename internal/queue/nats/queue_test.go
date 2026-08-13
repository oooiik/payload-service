package nats

import (
	"context"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/domain"
)

func TestSubjects(t *testing.T) {
	t.Parallel()

	cfg := config.NATSConfig{SubjectPrefix: "payloads"}

	assert.Equal(t, "payloads.process.video", ProcessSubject(cfg, domain.PayloadTypeVideo))
	assert.Equal(t, "payloads.process.text", ProcessSubject(cfg, domain.PayloadTypeText))
	assert.Equal(t, "payloads.process.*", ProcessSubjectFilter(cfg))
	assert.Equal(t, "payloads.dlq", DLQSubject(cfg))

	// A second installation on the same cluster stays in its own subject space.
	other := config.NATSConfig{SubjectPrefix: "staging"}
	assert.Equal(t, "staging.process.image", ProcessSubject(other, domain.PayloadTypeImage))
	assert.Equal(t, "staging.dlq", DLQSubject(other))
}

func TestBackoffFor(t *testing.T) {
	t.Parallel()

	table := []time.Duration{5 * time.Second, 15 * time.Second, 60 * time.Second, 300 * time.Second}

	tests := []struct {
		name    string
		table   []time.Duration
		attempt int
		want    time.Duration
	}{
		{name: "first attempt", table: table, attempt: 1, want: 5 * time.Second},
		{name: "second attempt", table: table, attempt: 2, want: 15 * time.Second},
		{name: "last tabulated attempt", table: table, attempt: 4, want: 300 * time.Second},
		{name: "beyond the table repeats its last entry", table: table, attempt: 9, want: 300 * time.Second},
		{name: "attempt below one is treated as the first", table: table, attempt: 0, want: 5 * time.Second},
		{name: "empty table yields no delay", table: nil, attempt: 3, want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, backoffFor(tt.table, tt.attempt))
		})
	}
}

// The trace has to survive the queue, so the carrier is tested on its own
// before the integration test proves it end to end through a real broker.
func TestTraceRoundTripThroughHeaders(t *testing.T) {
	t.Parallel()

	traceID, err := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	require.NoError(t, err)
	spanID, err := trace.SpanIDFromHex("00f067aa0ba902b7")
	require.NoError(t, err)

	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	}))

	header := natsgo.Header{}
	injectTrace(ctx, header)

	require.NotEmpty(t, header.Get("traceparent"), "traceparent must be written into the message headers")

	extracted := trace.SpanContextFromContext(extractTrace(context.Background(), header))
	assert.True(t, extracted.IsValid())
	assert.Equal(t, traceID, extracted.TraceID())
	assert.Equal(t, spanID, extracted.SpanID())
	assert.True(t, extracted.IsSampled())
}

func TestExtractTraceWithoutHeaders(t *testing.T) {
	t.Parallel()

	assert.False(t, trace.SpanContextFromContext(extractTrace(context.Background(), nil)).IsValid())
	assert.False(t, trace.SpanContextFromContext(extractTrace(context.Background(), natsgo.Header{})).IsValid())
}

func TestHeaderCarrierKeys(t *testing.T) {
	t.Parallel()

	carrier := headerCarrier(natsgo.Header{})
	carrier.Set("traceparent", "value")

	assert.Equal(t, []string{"traceparent"}, carrier.Keys())
	assert.Equal(t, "value", carrier.Get("traceparent"))
	assert.Empty(t, carrier.Get("absent"))
}

func TestTranslateError(t *testing.T) {
	t.Parallel()

	assert.NoError(t, translateError("publish", nil))

	// A missing stream is a topology problem: repeating the publish cannot
	// create it, so the caller must not retry.
	err := translateError("publish", jetstream.ErrStreamNotFound)
	assert.ErrorIs(t, err, domain.ErrNonRetryable)

	// Anything else — a broker restart, a timeout — deserves another attempt.
	err = translateError("publish", context.DeadlineExceeded)
	assert.ErrorIs(t, err, domain.ErrRetryable)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}
