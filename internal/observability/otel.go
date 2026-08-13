package observability

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.37.0"

	"github.com/oooiik/payload-service/internal/config"
)

// Sampler names accepted by OTEL_TRACES_SAMPLER.
const (
	SamplerAlwaysOn              = "always_on"
	SamplerAlwaysOff             = "always_off"
	SamplerTraceIDRatio          = "traceidratio"
	SamplerParentBasedAlwaysOn   = "parentbased_always_on"
	SamplerParentBasedAlwaysOff  = "parentbased_always_off"
	SamplerParentBasedTraceRatio = "parentbased_traceidratio"
)

// InitTracing installs the process-wide tracer provider and the W3C
// propagator, and returns the function that flushes and stops it.
//
// No exporter is attached yet: spans are sampled and recorded so that every
// log record and every error response carries a real trace_id, and so the
// trace context reaches the worker through the NATS headers. Phase 7 adds the
// OTLP exporter to this same provider — nothing else has to change, because
// the rest of the code only ever talks to the global provider.
func InitTracing(ctx context.Context, app config.AppConfig, cfg config.OTelConfig) (shutdown func(context.Context) error, err error) {
	res, err := resource.New(ctx,
		resource.WithAttributes(
			semconv.ServiceName(serviceName(app, cfg)),
			semconv.ServiceVersion(Version),
			semconv.DeploymentEnvironmentName(app.Env),
		),
		resource.WithProcessRuntimeDescription(),
		resource.WithTelemetrySDK(),
	)
	if err != nil {
		return nil, fmt.Errorf("observability: build resource: %w", err)
	}

	provider := sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		sdktrace.WithSampler(newSampler(cfg)),
	)

	otel.SetTracerProvider(provider)
	// TraceContext is what carries the trace across the queue: the publisher
	// injects it into the NATS headers and the consumer extracts it there.
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	return provider.Shutdown, nil
}

// serviceName prefers the OTel-specific name and falls back to the service's
// own, so a deployment only has to set one of the two.
func serviceName(app config.AppConfig, cfg config.OTelConfig) string {
	if cfg.ServiceName != "" {
		return cfg.ServiceName
	}
	return app.ServiceName
}

// newSampler resolves the configured sampler. An unknown name falls back to
// the OpenTelemetry default rather than failing the start: config.Validate
// already bounds the ratio, and a typo in the sampler name must not keep a
// pod from serving traffic.
func newSampler(cfg config.OTelConfig) sdktrace.Sampler {
	switch cfg.TracesSampler {
	case SamplerAlwaysOn:
		return sdktrace.AlwaysSample()
	case SamplerAlwaysOff:
		return sdktrace.NeverSample()
	case SamplerTraceIDRatio:
		return sdktrace.TraceIDRatioBased(cfg.TracesSamplerArg)
	case SamplerParentBasedAlwaysOn:
		return sdktrace.ParentBased(sdktrace.AlwaysSample())
	case SamplerParentBasedAlwaysOff:
		return sdktrace.ParentBased(sdktrace.NeverSample())
	default:
		// parentbased_traceidratio, the documented default: honour the
		// caller's decision when there is one, sample by ratio when there is
		// not — which is what keeps a trace whole across api and worker.
		return sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.TracesSamplerArg))
	}
}
