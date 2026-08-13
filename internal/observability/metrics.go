package observability

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Histogram buckets. They are part of the metric schema rather than a runtime
// limit, so they live with the metrics they shape: a dashboard querying a
// quantile has to know the boundaries it can resolve.
var (
	// durationBuckets span a fast local read (5 ms) up to a slow upload (10 s).
	durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

	// sizeBuckets step by powers of eight from 1 KiB to 512 MiB, the
	// configured upload ceiling.
	sizeBuckets = prometheus.ExponentialBuckets(1024, 8, 8)
)

// Metrics is the service's Prometheus registry together with the instruments
// recorded by the HTTP layer. Each process builds exactly one and hands it to
// the router; keeping the registry in the value rather than using the global
// default one is what lets a test assert on a clean set of series.
//
// Phase 7 adds the business and infrastructure metrics of SYSTEM_DESIGN.md 9.3
// to this same type.
type Metrics struct {
	registry *prometheus.Registry

	httpRequests    *prometheus.CounterVec
	httpDuration    *prometheus.HistogramVec
	httpRequestSize prometheus.Histogram
}

// NewMetrics builds the registry with the Go runtime and process collectors
// and the HTTP RED instruments.
func NewMetrics() *Metrics {
	registry := prometheus.NewRegistry()
	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	m := &Metrics{
		registry: registry,
		httpRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "http_requests_total",
			Help: "Total number of HTTP requests handled.",
		}, []string{"method", "route", "status"}),
		httpDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "http_request_duration_seconds",
			Help:    "HTTP request latency.",
			Buckets: durationBuckets,
		}, []string{"method", "route"}),
		httpRequestSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "http_request_size_bytes",
			Help:    "Size of the HTTP request body as reported by the client.",
			Buckets: sizeBuckets,
		}),
	}

	registry.MustRegister(m.httpRequests, m.httpDuration, m.httpRequestSize)
	return m
}

// Registry exposes the registry so a second package can register its own
// collectors on it.
func (m *Metrics) Registry() *prometheus.Registry { return m.registry }

// Handler serves the registry in the Prometheus text format, backing
// GET /metrics on both binaries.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{
		// A scrape must never take a pod down, and a broken collector is
		// better reported as a 500 to Prometheus than as a panic.
		ErrorHandling: promhttp.HTTPErrorOnError,
	})
}

// ObserveHTTP records one finished request.
//
// The route is the matched template ("/api/v1/jobs/:id"), never the raw path:
// a per-id label would turn every request into a new time series.
func (m *Metrics) ObserveHTTP(method, route string, status int, duration time.Duration, requestSize int64) {
	m.httpRequests.WithLabelValues(method, route, strconv.Itoa(status)).Inc()
	m.httpDuration.WithLabelValues(method, route).Observe(duration.Seconds())
	if requestSize > 0 {
		m.httpRequestSize.Observe(float64(requestSize))
	}
}
