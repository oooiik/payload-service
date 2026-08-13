package nats

import (
	"context"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel/propagation"
)

// propagator carries the W3C trace context (traceparent / tracestate) across
// the queue, which is what keeps a request one trace from the API through the
// broker into the worker.
//
// It is an explicit value rather than otel.GetTextMapPropagator(): the
// propagation format is part of this package's wire contract, and depending on
// global state would make the guarantee hinge on whether some other package
// happened to initialise telemetry first.
var propagator propagation.TextMapPropagator = propagation.TraceContext{}

// headerCarrier adapts NATS message headers to the OpenTelemetry carrier
// interface. NATS headers are case-sensitive and both ends of the wire go
// through this type, so the lowercase W3C names survive the round trip.
type headerCarrier nats.Header

// headerCarrier is a text map carrier.
var _ propagation.TextMapCarrier = headerCarrier{}

// Get returns the first value of the header, or "" when it is absent.
func (c headerCarrier) Get(key string) string {
	return nats.Header(c).Get(key)
}

// Set replaces the header's value.
func (c headerCarrier) Set(key, value string) {
	nats.Header(c).Set(key, value)
}

// Keys lists the header names present.
func (c headerCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	return keys
}

// injectTrace writes the trace context of ctx into the message headers.
func injectTrace(ctx context.Context, header nats.Header) {
	propagator.Inject(ctx, headerCarrier(header))
}

// extractTrace returns ctx with the trace context found in the message
// headers, so a span opened by the worker continues the API's trace instead of
// starting a new one.
func extractTrace(ctx context.Context, header nats.Header) context.Context {
	if header == nil {
		return ctx
	}
	return propagator.Extract(ctx, headerCarrier(header))
}
