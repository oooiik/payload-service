// Package worker turns one queued message into one processed job: it claims
// the job, hands its payload to the external processing service and decides,
// on the outcome, what the broker is told — acknowledge, retry, dead-letter or
// terminate.
//
// The decision is made on domain errors alone. The processor client already
// classified its failures as domain.ErrRetryable or domain.ErrNonRetryable
// (SYSTEM_DESIGN.md 4.2), so nothing here inspects a status code, and swapping
// the processing service changes no branch in this package.
//
// Every dependency is an interface declared here, on the consumer's side, the
// way internal/service declares JobRepository. The broker is reached through
// Delivery, whose only implementation for production lives in
// delivery_nats.go — see docs/adr/0015.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/oooiik/payload-service/internal/domain"
	"github.com/oooiik/payload-service/internal/objectstore"
	"github.com/oooiik/payload-service/internal/observability"
	"github.com/oooiik/payload-service/internal/processor"
	"github.com/oooiik/payload-service/internal/queue"
)

// tracerName identifies the instrumentation scope of the spans this package
// opens.
const tracerName = "github.com/oooiik/payload-service/internal/worker"

// errSettled marks an outcome that needs no further work and no retry: the job
// was already finished, or another worker owns it now. It is internal to this
// package — the broker only ever sees the Ack it leads to.
var errSettled = errors.New("job already settled")

// JobRepository is the persistence the worker needs. Every Mark* call is a
// guarded transition: it fails with domain.ErrInvalidTransition when the job
// has moved on, which is what makes at-least-once delivery safe.
type JobRepository interface {
	GetByID(ctx context.Context, id uuid.UUID) (domain.Job, error)
	MarkProcessing(ctx context.Context, id uuid.UUID) error
	MarkSucceeded(ctx context.Context, id uuid.UUID, result json.RawMessage) error
	MarkQueued(ctx context.Context, id uuid.UUID, reason string) error
	MarkFailed(ctx context.Context, id uuid.UUID, reason string) error
	MarkDeadLetter(ctx context.Context, id uuid.UUID, reason string) error
}

// ObjectStore is the slice of object storage the worker uses. It never reads
// a payload itself: the processing service fetches it from the presigned URL,
// which is what keeps a 512 MiB video out of the worker's memory.
type ObjectStore interface {
	Stat(ctx context.Context, key string) (objectstore.ObjectInfo, error)
	Presign(ctx context.Context, key string) (string, error)
}

// Processor is the external processing service.
type Processor interface {
	Process(ctx context.Context, req processor.ProcessRequest) (processor.ProcessResult, error)
}

// DeadLetterPublisher records jobs that exhausted their delivery attempts.
type DeadLetterPublisher interface {
	PublishDLQ(ctx context.Context, msg queue.DLQMessage) error
}

// Delivery is one message handed to the worker, together with the
// acknowledgements it owes the broker. Exactly one of Ack, Nak* or Term is
// called for every delivery the handler accepts.
type Delivery interface {
	// Message is the decoded work item.
	Message() queue.JobMessage

	// Attempt is how many times this message has been delivered, counting
	// this delivery — 1 on the first one.
	Attempt() int

	// IsLastAttempt reports whether the broker will stop redelivering after
	// this one, which is what turns a retryable failure into a dead letter.
	IsLastAttempt() bool

	// Backoff is the delay before the next attempt of this delivery.
	Backoff() time.Duration

	Ack() error
	NakWithBackoff() error
	NakWithDelay(delay time.Duration) error
	Term(reason string) error

	// Heartbeat keeps the delivery alive while the job is being worked on.
	// The returned stop is idempotent and meant to be deferred.
	Heartbeat(ctx context.Context) func()
}

// Handler processes deliveries. One instance per process, shared by every
// consumer goroutine; it holds no per-message state.
type Handler struct {
	repo  JobRepository
	store ObjectStore
	proc  Processor
	dlq   DeadLetterPublisher

	log     *slog.Logger
	tracer  trace.Tracer
	metrics *observability.Metrics

	// now is the clock, injected so a test can assert on a recorded duration.
	now func() time.Time
}

// NewHandler builds the message handler over its dependencies. A nil metrics
// value records nothing, which is what the unit tests pass.
func NewHandler(
	repo JobRepository,
	store ObjectStore,
	proc Processor,
	dlq DeadLetterPublisher,
	log *slog.Logger,
	metrics *observability.Metrics,
) *Handler {
	return &Handler{
		repo:    repo,
		store:   store,
		proc:    proc,
		dlq:     dlq,
		log:     log,
		tracer:  otel.Tracer(tracerName),
		metrics: metrics,
		now:     time.Now,
	}
}
