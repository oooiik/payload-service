package observability

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

// meterName identifies the instrumentation scope every instrument below
// belongs to.
const meterName = "github.com/oooiik/payload-service"

// Instrument names, spelled exactly as SYSTEM_DESIGN.md 9.3 spells them,
// "_total" included: the exporter translates names without adding suffixes of
// its own (docs/adr/0016), so what is written here is what a scrape returns.
// Keeping them in one block is what makes the drift between the design, the
// dashboards and the code a compile-time concern.
const (
	nameHTTPRequests    = "http_requests_total"
	nameHTTPDuration    = "http_request_duration_seconds"
	nameHTTPRequestSize = "http_request_size_bytes"

	nameJobsCreated       = "jobs_created_total"
	nameJobsCompleted     = "jobs_completed_total"
	nameJobProcessingTime = "job_processing_duration_seconds"
	nameJobQueueWait      = "job_queue_wait_seconds"
	nameJobAttempts       = "job_attempts_total"
	nameJobPayloadBytes   = "job_payload_bytes"

	nameQueuePending      = "queue_pending_messages"
	nameQueueRedelivered  = "queue_redelivered_total"
	nameDLQMessages       = "dlq_messages_total"
	nameProcessorDuration = "processor_call_duration_seconds"
	nameProcessorCalls    = "processor_calls_total"
	nameObjectStoreOp     = "objectstore_operation_duration_seconds"
	nameDBConnections     = "db_connections_in_use"
)

// Attribute keys. The API's JSON uses snake_case and so do these: a dashboard
// query and an API response should not disagree on what a field is called.
const (
	attrMethod     = "method"
	attrRoute      = "route"
	attrStatus     = "status"
	attrType       = "type"
	attrOutcome    = "outcome"
	attrScenario   = "scenario"
	attrStatusCode = "status_code"
	attrOperation  = "op"
	attrStream     = "stream"
	attrConsumer   = "consumer"
)

// Outcomes recorded on job_attempts_total. They describe what the attempt led
// to, not what the job's status became: a retryable failure leaves the job
// queued, and only the last one turns into a dead letter.
const (
	OutcomeSucceeded    = "succeeded"
	OutcomeRetryable    = "retryable"
	OutcomeNonRetryable = "non_retryable"
	OutcomeDeadLetter   = "dead_letter"
)

// Histogram bucket boundaries. They are part of the metric schema rather than
// a runtime limit, so they live with the metrics they shape: a dashboard
// querying a quantile can only resolve the boundaries defined here.
var (
	// requestBuckets span a fast local read (5 ms) up to a slow upload (10 s).
	requestBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

	// jobBuckets reach a minute and a half: a video takes seconds in the mock
	// and a slow scenario adds fifteen more, so the tail matters here.
	jobBuckets = []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20, 30, 60, 90}

	// waitBuckets cover the whole backoff table (5s → 300s): a job that waited
	// out four retries must still land in a bucket and not in +Inf.
	waitBuckets = []float64{0.05, 0.25, 1, 5, 15, 30, 60, 120, 300, 600}

	// sizeBuckets step by powers of eight from 1 KiB to the 512 MiB upload
	// ceiling.
	sizeBuckets = []float64{1024, 8192, 65536, 524288, 4194304, 33554432, 268435456, 536870912}
)

// histogramViews attaches the bucket boundaries above to the instruments they
// belong to. The SDK's default boundaries stop at 10 s and know nothing about
// bytes, which would leave every size histogram in a single overflow bucket.
func histogramViews() []sdkmetric.View {
	view := func(name string, boundaries []float64) sdkmetric.View {
		return sdkmetric.NewView(
			sdkmetric.Instrument{Name: name},
			sdkmetric.Stream{
				Aggregation: sdkmetric.AggregationExplicitBucketHistogram{
					Boundaries: boundaries,
					NoMinMax:   false,
				},
			},
		)
	}

	return []sdkmetric.View{
		view(nameHTTPDuration, requestBuckets),
		view(nameHTTPRequestSize, sizeBuckets),
		view(nameJobProcessingTime, jobBuckets),
		view(nameJobQueueWait, waitBuckets),
		view(nameJobPayloadBytes, sizeBuckets),
		view(nameProcessorDuration, jobBuckets),
		view(nameObjectStoreOp, requestBuckets),
	}
}

// Metrics holds every instrument of SYSTEM_DESIGN.md 9.3. One instance is
// built per process, after Init has installed the meter provider, and handed
// to whatever records into it.
//
// Every method is safe on a nil receiver: a unit test that cares about the
// behaviour under test and not about telemetry passes nil and reads nothing
// back. Production code always passes a real one.
type Metrics struct {
	httpRequests    metric.Int64Counter
	httpDuration    metric.Float64Histogram
	httpRequestSize metric.Int64Histogram

	jobsCreated       metric.Int64Counter
	jobsCompleted     metric.Int64Counter
	jobProcessingTime metric.Float64Histogram
	jobQueueWait      metric.Float64Histogram
	jobAttempts       metric.Int64Counter
	jobPayloadBytes   metric.Int64Histogram

	queuePending      metric.Int64Gauge
	queueRedelivered  metric.Int64Counter
	dlqMessages       metric.Int64Counter
	processorDuration metric.Float64Histogram
	processorCalls    metric.Int64Counter
	objectStoreOp     metric.Float64Histogram

	meter metric.Meter
}

// NewMetrics creates the instruments on the global meter provider. It must be
// called after Init: an instrument taken from the no-op provider stays no-op
// for the life of the process, however the provider is replaced later.
func NewMetrics() (*Metrics, error) {
	meter := otel.Meter(meterName)
	m := &Metrics{meter: meter}

	var err error
	build := func(name string, fn func() error) {
		if err != nil {
			return
		}
		if buildErr := fn(); buildErr != nil {
			err = fmt.Errorf("observability: create instrument %s: %w", name, buildErr)
		}
	}

	build(nameHTTPRequests, func() (e error) {
		m.httpRequests, e = meter.Int64Counter(nameHTTPRequests,
			metric.WithDescription("Total number of HTTP requests handled."))
		return
	})
	build(nameHTTPDuration, func() (e error) {
		m.httpDuration, e = meter.Float64Histogram(nameHTTPDuration,
			metric.WithDescription("HTTP request latency."), metric.WithUnit("s"))
		return
	})
	build(nameHTTPRequestSize, func() (e error) {
		m.httpRequestSize, e = meter.Int64Histogram(nameHTTPRequestSize,
			metric.WithDescription("Size of the HTTP request body as reported by the client."),
			metric.WithUnit("By"))
		return
	})

	build(nameJobsCreated, func() (e error) {
		m.jobsCreated, e = meter.Int64Counter(nameJobsCreated,
			metric.WithDescription("Jobs accepted by the API."))
		return
	})
	build(nameJobsCompleted, func() (e error) {
		m.jobsCompleted, e = meter.Int64Counter(nameJobsCompleted,
			metric.WithDescription("Jobs that reached a terminal status."))
		return
	})
	build(nameJobProcessingTime, func() (e error) {
		m.jobProcessingTime, e = meter.Float64Histogram(nameJobProcessingTime,
			metric.WithDescription("Time one delivery spent being processed by the worker."),
			metric.WithUnit("s"))
		return
	})
	build(nameJobQueueWait, func() (e error) {
		m.jobQueueWait, e = meter.Float64Histogram(nameJobQueueWait,
			metric.WithDescription("Time a job waited in the queue before a worker claimed it."),
			metric.WithUnit("s"))
		return
	})
	build(nameJobAttempts, func() (e error) {
		m.jobAttempts, e = meter.Int64Counter(nameJobAttempts,
			metric.WithDescription("Processing attempts by outcome."))
		return
	})
	build(nameJobPayloadBytes, func() (e error) {
		m.jobPayloadBytes, e = meter.Int64Histogram(nameJobPayloadBytes,
			metric.WithDescription("Size of an accepted payload."), metric.WithUnit("By"))
		return
	})

	build(nameQueuePending, func() (e error) {
		m.queuePending, e = meter.Int64Gauge(nameQueuePending,
			metric.WithDescription("Messages waiting to be delivered to the durable consumer."))
		return
	})
	build(nameQueueRedelivered, func() (e error) {
		m.queueRedelivered, e = meter.Int64Counter(nameQueueRedelivered,
			metric.WithDescription("Deliveries that were a redelivery of an earlier attempt."))
		return
	})
	build(nameDLQMessages, func() (e error) {
		m.dlqMessages, e = meter.Int64Counter(nameDLQMessages,
			metric.WithDescription("Jobs published to the dead-letter stream."))
		return
	})
	build(nameProcessorDuration, func() (e error) {
		m.processorDuration, e = meter.Float64Histogram(nameProcessorDuration,
			metric.WithDescription("Latency of a call to the external processing service."),
			metric.WithUnit("s"))
		return
	})
	build(nameProcessorCalls, func() (e error) {
		m.processorCalls, e = meter.Int64Counter(nameProcessorCalls,
			metric.WithDescription("Calls to the external processing service by response status."))
		return
	})
	build(nameObjectStoreOp, func() (e error) {
		m.objectStoreOp, e = meter.Float64Histogram(nameObjectStoreOp,
			metric.WithDescription("Latency of an object storage operation."), metric.WithUnit("s"))
		return
	})

	if err != nil {
		return nil, err
	}
	return m, nil
}

// ObserveHTTP records one finished request.
//
// The route is the matched template ("/api/v1/jobs/:id"), never the raw path:
// a per-id label would turn every request into a new time series.
func (m *Metrics) ObserveHTTP(ctx context.Context, method, route string, status int, duration time.Duration, requestSize int64) {
	if m == nil {
		return
	}
	m.httpRequests.Add(ctx, 1, metric.WithAttributes(
		attribute.String(attrMethod, method),
		attribute.String(attrRoute, route),
		attribute.String(attrStatus, strconv.Itoa(status)),
	))
	m.httpDuration.Record(ctx, duration.Seconds(), metric.WithAttributes(
		attribute.String(attrMethod, method),
		attribute.String(attrRoute, route),
	))
	if requestSize > 0 {
		m.httpRequestSize.Record(ctx, requestSize)
	}
}

// JobCreated records an accepted job and the size of its payload.
func (m *Metrics) JobCreated(ctx context.Context, payloadType string, payloadBytes int64) {
	if m == nil {
		return
	}
	attrs := metric.WithAttributes(attribute.String(attrType, payloadType))
	m.jobsCreated.Add(ctx, 1, attrs)
	if payloadBytes > 0 {
		m.jobPayloadBytes.Record(ctx, payloadBytes, attrs)
	}
}

// JobCompleted records a job reaching a terminal status: succeeded, failed or
// dead_letter.
func (m *Metrics) JobCompleted(ctx context.Context, payloadType, status string) {
	if m == nil {
		return
	}
	m.jobsCompleted.Add(ctx, 1, metric.WithAttributes(
		attribute.String(attrType, payloadType),
		attribute.String(attrStatus, status),
	))
}

// JobAttempt records one finished processing attempt and how long it took.
// redelivered marks a delivery the broker had already handed out before.
func (m *Metrics) JobAttempt(ctx context.Context, payloadType, outcome string, duration time.Duration, redelivered bool) {
	if m == nil {
		return
	}
	m.jobAttempts.Add(ctx, 1, metric.WithAttributes(
		attribute.String(attrType, payloadType),
		attribute.String(attrOutcome, outcome),
	))
	m.jobProcessingTime.Record(ctx, duration.Seconds(), metric.WithAttributes(
		attribute.String(attrType, payloadType),
	))
	if redelivered {
		m.queueRedelivered.Add(ctx, 1)
	}
}

// JobQueueWait records how long a job sat between being enqueued and being
// claimed — the queued → processing leg of SYSTEM_DESIGN.md 9.3.
func (m *Metrics) JobQueueWait(ctx context.Context, payloadType string, wait time.Duration) {
	if m == nil || wait < 0 {
		return
	}
	m.jobQueueWait.Record(ctx, wait.Seconds(), metric.WithAttributes(
		attribute.String(attrType, payloadType),
	))
}

// DeadLettered records a job written to the dead-letter stream.
func (m *Metrics) DeadLettered(ctx context.Context) {
	if m == nil {
		return
	}
	m.dlqMessages.Add(ctx, 1)
}

// ProcessorCall records one call to the external processing service. status is
// the HTTP status it answered with, or a symbolic name when it never did
// ("timeout", "error"); scenario is the failure scenario the call asked the
// mock for, "none" when it asked for none.
func (m *Metrics) ProcessorCall(ctx context.Context, scenario, status string, duration time.Duration) {
	if m == nil {
		return
	}
	m.processorCalls.Add(ctx, 1, metric.WithAttributes(
		attribute.String(attrStatusCode, status),
	))
	m.processorDuration.Record(ctx, duration.Seconds(), metric.WithAttributes(
		attribute.String(attrScenario, scenario),
	))
}

// ObjectStoreOp records the latency of one object storage operation.
func (m *Metrics) ObjectStoreOp(ctx context.Context, op string, duration time.Duration) {
	if m == nil {
		return
	}
	m.objectStoreOp.Record(ctx, duration.Seconds(), metric.WithAttributes(
		attribute.String(attrOperation, op),
	))
}

// SetQueuePending publishes the depth of the work queue, sampled periodically
// by the worker rather than derived from traffic — nothing else knows it.
func (m *Metrics) SetQueuePending(ctx context.Context, stream, consumer string, pending int64) {
	if m == nil {
		return
	}
	m.queuePending.Record(ctx, pending, metric.WithAttributes(
		attribute.String(attrStream, stream),
		attribute.String(attrConsumer, consumer),
	))
}

// WatchDBConnections publishes the connection pool's in-use count. It is an
// observable gauge: the value exists at any moment, so it is read when the
// registry is scraped instead of being pushed on every query.
func (m *Metrics) WatchDBConnections(inUse func() int64) error {
	if m == nil {
		return nil
	}

	gauge, err := m.meter.Int64ObservableGauge(nameDBConnections,
		metric.WithDescription("Database connections currently in use."))
	if err != nil {
		return fmt.Errorf("observability: create instrument %s: %w", nameDBConnections, err)
	}

	_, err = m.meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		o.ObserveInt64(gauge, inUse())
		return nil
	}, gauge)
	if err != nil {
		return fmt.Errorf("observability: register callback for %s: %w", nameDBConnections, err)
	}
	return nil
}
