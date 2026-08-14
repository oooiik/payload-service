package nats

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/queue"
)

// tracerName identifies the instrumentation scope of the spans this package
// opens.
const tracerName = "github.com/oooiik/payload-service/internal/queue/nats"

// Header names carried alongside the message body. The trace headers are
// written by the propagator; these are ours.
const (
	headerMsgID  = jetstream.MsgIDHeader
	headerJobID  = "X-Job-Id"
	headerReason = "X-Dlq-Reason"
)

// Publisher writes job messages into the work stream and dead letters into the
// DLQ stream. It is safe for concurrent use.
type Publisher struct {
	js     jetstream.JetStream
	cfg    config.NATSConfig
	log    *slog.Logger
	tracer trace.Tracer
}

// NewPublisher builds a publisher on an established connection.
func NewPublisher(conn *Conn) *Publisher {
	return &Publisher{js: conn.js, cfg: conn.cfg, log: conn.log, tracer: otel.Tracer(tracerName)}
}

// Publish enqueues a job for processing. The publish is synchronous: it
// returns only once the stream has persisted the message, so the API can tell
// a client that its job is queued without lying, and the service layer can run
// its compensation when it is not.
//
// Nats-Msg-Id makes a repeated publish of the same work a no-op within the
// dedup window — see queue.JobMessage.DedupID for how a manual retry stays
// distinguishable from the attempt it replaces.
func (p *Publisher) Publish(ctx context.Context, msg queue.JobMessage) error {
	if err := msg.Validate(); err != nil {
		return err
	}

	body, err := queue.Marshal(msg)
	if err != nil {
		return err
	}

	subject := ProcessSubject(p.cfg, msg.Type)

	// The span is opened before the headers are written, so what the propagator
	// injects is this span's context: the worker's job.process then continues
	// the API's trace through queue.publish rather than beside it (invariant 4).
	ctx, span := p.tracer.Start(ctx, "queue.publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "nats"),
			attribute.String("messaging.destination.name", subject),
			attribute.String("job.id", msg.JobID.String()),
			attribute.String("job.type", msg.Type.String()),
		))
	defer span.End()

	natsMsg := &nats.Msg{
		Subject: subject,
		Data:    body,
		Header: nats.Header{
			headerMsgID: []string{msg.DedupID()},
			headerJobID: []string{msg.JobID.String()},
		},
	}
	injectTrace(ctx, natsMsg.Header)

	ack, err := p.js.PublishMsg(ctx, natsMsg)
	if err != nil {
		err = translateError(fmt.Sprintf("publish job %s", msg.JobID), err)
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return err
	}
	span.SetAttributes(attribute.Bool("messaging.nats.duplicate", ack.Duplicate))

	p.log.DebugContext(ctx, "job message published",
		slog.String("job_id", msg.JobID.String()),
		slog.String("subject", subject),
		slog.Uint64("stream_seq", ack.Sequence),
		slog.Bool("duplicate", ack.Duplicate),
	)

	// A duplicate is not an error — it is the deduplication doing its job —
	// but it means no new work was queued, which is worth seeing in the log.
	if ack.Duplicate {
		p.log.InfoContext(ctx, "job message deduplicated by broker",
			slog.String("job_id", msg.JobID.String()),
			slog.Int("attempt", msg.Attempt),
		)
	}
	return nil
}

// PublishDLQ records a job that exhausted its attempts. The dead letter keeps
// the original work item, so it can be replayed once the cause is fixed, and
// carries the trace of the attempt that gave up.
func (p *Publisher) PublishDLQ(ctx context.Context, msg queue.DLQMessage) error {
	if msg.TraceID == "" {
		if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
			msg.TraceID = sc.TraceID().String()
		}
	}

	body, err := queue.Marshal(msg)
	if err != nil {
		return err
	}

	subject := DLQSubject(p.cfg)

	ctx, span := p.tracer.Start(ctx, "queue.publish_dlq",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "nats"),
			attribute.String("messaging.destination.name", subject),
			attribute.String("job.id", msg.Job.JobID.String()),
			attribute.Int("job.attempts", msg.Attempts),
		))
	defer span.End()

	natsMsg := &nats.Msg{
		Subject: subject,
		Data:    body,
		Header: nats.Header{
			// The dead letter is keyed by the job and its attempt count, so
			// a retried Term does not pile up duplicates in the DLQ.
			headerMsgID:  []string{fmt.Sprintf("%s:dlq:%d", msg.Job.JobID, msg.Attempts)},
			headerJobID:  []string{msg.Job.JobID.String()},
			headerReason: []string{msg.Reason},
		},
	}
	injectTrace(ctx, natsMsg.Header)

	if _, err := p.js.PublishMsg(ctx, natsMsg); err != nil {
		err = translateError(fmt.Sprintf("publish dead letter for job %s", msg.Job.JobID), err)
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return err
	}

	p.log.WarnContext(ctx, "job moved to dead letter queue",
		slog.String("job_id", msg.Job.JobID.String()),
		slog.Int("attempts", msg.Attempts),
		slog.String("reason", msg.Reason),
	)
	return nil
}
