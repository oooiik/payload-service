package observability

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/otlptranslator"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	otelprom "go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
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

// Telemetry owns the process-wide OpenTelemetry providers and the Prometheus
// registry their metrics are exposed through. Exactly one is built per binary,
// before any instrument is created: an instrument taken from the global meter
// earlier than this would be bound to the no-op provider and never record.
//
// The two signals leave the process by different routes (docs/adr/0016):
// traces are pushed over OTLP gRPC to the collector, while metrics are pulled
// from /metrics by Prometheus. That is why the meter provider is wired to a
// Prometheus reader instead of a second OTLP exporter.
type Telemetry struct {
	registry *prometheus.Registry
	shutdown []func(context.Context) error
}

// Init builds the resource shared by both signals, installs the tracer and
// meter providers and the W3C propagator, and returns the handle that flushes
// and stops them.
//
// An empty OTEL_EXPORTER_OTLP_ENDPOINT starts the tracer provider without an
// exporter: spans are still sampled and recorded, so every log record and
// every error response carries a real trace_id and the trace still reaches the
// worker through the NATS headers — they simply go nowhere afterwards. That is
// the mode tests and a bare `go run` use.
func Init(ctx context.Context, app config.AppConfig, cfg config.OTelConfig, logger *slog.Logger) (*Telemetry, error) {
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

	// The SDK reports its own failures — an unreachable collector above all —
	// through this handler. Without it they go to stderr unstructured, which
	// is the one log line a JSON-only pipeline cannot parse.
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		logger.Error("opentelemetry sdk error", slog.Any("error", err))
	}))

	t := &Telemetry{}

	traceOpts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(newSampler(cfg)),
	}
	if cfg.Endpoint != "" {
		exporter, expErr := newTraceExporter(ctx, cfg)
		if expErr != nil {
			return nil, expErr
		}
		traceOpts = append(traceOpts, sdktrace.WithBatcher(exporter))
	}

	tracerProvider := sdktrace.NewTracerProvider(traceOpts...)
	otel.SetTracerProvider(tracerProvider)
	t.shutdown = append(t.shutdown, tracerProvider.Shutdown)

	// TraceContext is what carries the trace across the queue: the publisher
	// injects it into the NATS headers and the consumer extracts it there.
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	registry := prometheus.NewRegistry()
	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	reader, err := otelprom.New(
		otelprom.WithRegisterer(registry),
		// The instruments are already named the way SYSTEM_DESIGN.md 9.3 names
		// them, "_total" and "_seconds" included, so the exporter only has to
		// escape what Prometheus cannot spell — never to append a suffix of its
		// own, which would produce "..._seconds_seconds".
		otelprom.WithTranslationStrategy(otlptranslator.UnderscoreEscapingWithoutSuffixes),
		// otel_scope_name / otel_scope_version on every series and a
		// target_info series next to them would make every dashboard query
		// carry a label the design never mentions.
		otelprom.WithoutScopeInfo(),
		otelprom.WithoutTargetInfo(),
	)
	if err != nil {
		return nil, fmt.Errorf("observability: prometheus exporter: %w", err)
	}

	meterProvider := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(reader),
		sdkmetric.WithView(histogramViews()...),
	)
	otel.SetMeterProvider(meterProvider)
	t.shutdown = append(t.shutdown, meterProvider.Shutdown)
	t.registry = registry

	return t, nil
}

// newTraceExporter dials the collector. The endpoint is a full URL
// ("http://otel-collector:4317"), and its scheme picks the transport
// security — which is why WithEndpointURL is used rather than WithEndpoint.
func newTraceExporter(ctx context.Context, cfg config.OTelConfig) (*otlptrace.Exporter, error) {
	exporter, err := otlptracegrpc.New(ctx, otlptracegrpc.WithEndpointURL(cfg.Endpoint))
	if err != nil {
		return nil, fmt.Errorf("observability: otlp trace exporter for %s: %w", cfg.Endpoint, err)
	}
	return exporter, nil
}

// Registry exposes the registry so a caller can register a collector of its
// own on it.
func (t *Telemetry) Registry() *prometheus.Registry { return t.registry }

// Handler serves the registry in the Prometheus text format, backing
// GET /metrics on both binaries.
func (t *Telemetry) Handler() http.Handler {
	return promhttp.HandlerFor(t.registry, promhttp.HandlerOpts{
		// A scrape must never take a pod down, and a broken collector is
		// better reported as a 500 to Prometheus than as a panic.
		ErrorHandling: promhttp.HTTPErrorOnError,
	})
}

// Shutdown flushes and stops every provider, reporting all failures rather
// than the first: the process is leaving either way, and knowing that spans
// were dropped is worth as much as knowing that metrics were.
func (t *Telemetry) Shutdown(ctx context.Context) error {
	var errs []error
	for _, fn := range t.shutdown {
		errs = append(errs, fn(ctx))
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("observability: shutdown: %w", err)
	}
	return nil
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
