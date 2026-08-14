package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/oooiik/payload-service/internal/domain"
	"github.com/oooiik/payload-service/internal/observability"
	"github.com/oooiik/payload-service/internal/processor"
	"github.com/oooiik/payload-service/internal/queue"
)

// maxReasonLen bounds the failure reason stored in jobs.last_error and sent to
// the dead-letter stream. Like the processor's error snippets, it shapes a
// message rather than the behaviour of a request, so it is a constant here and
// not another environment variable.
const maxReasonLen = 512

// Handle processes one delivery from start to acknowledgement.
//
// It never returns an unacknowledged message: every path below ends in Ack,
// Nak or Term, including the one where the job's own code panics.
func (h *Handler) Handle(ctx context.Context, d Delivery) {
	msg := d.Message()
	attempt := d.Attempt()

	// The context already carries the trace the API published in — the
	// consumer extracted it from the message headers — so this span continues
	// that trace instead of starting a new one (invariant 4).
	ctx, span := h.tracer.Start(ctx, "job.process",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("job.id", msg.JobID.String()),
			attribute.String("job.type", msg.Type.String()),
			attribute.Int("job.attempt", attempt),
		))
	defer span.End()

	log := h.log.With(
		slog.String("job_id", msg.JobID.String()),
		slog.String("type", msg.Type.String()),
		slog.Int("attempt", attempt),
	)

	started := h.now()

	// A bug in one message must not take the worker down with it, and must not
	// leave the message unacknowledged either.
	defer h.recoverPanic(ctx, d, log, started)

	err := h.process(ctx, d, log)
	elapsed := h.now().Sub(started)

	switch {
	case err == nil:
		h.metrics.JobAttempt(ctx, msg.Type.String(), observability.OutcomeSucceeded, elapsed, attempt > 1)
		h.metrics.JobCompleted(ctx, msg.Type.String(), domain.StatusSucceeded.String())
		log.InfoContext(ctx, "job processed",
			slog.Int64("duration_ms", elapsed.Milliseconds()))
		h.ack(ctx, d, log)

	case errors.Is(err, errSettled):
		// Nothing to do and nothing to blame: the job is finished or belongs
		// to another worker now. Acknowledging removes the redundant copy, and
		// counting it as an attempt would inflate every rate on the dashboard.
		log.InfoContext(ctx, "delivery settled without processing", slog.Any("reason", err))
		h.ack(ctx, d, log)

	default:
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		h.fail(ctx, d, log, err, elapsed)
	}
}

// process runs the job and reports the outcome. It acknowledges nothing: the
// answer to the broker is chosen by Handle from the error it returns, which is
// what keeps the retry, dead-letter and terminate rules in one place.
func (h *Handler) process(ctx context.Context, d Delivery, log *slog.Logger) error {
	msg := d.Message()

	job, err := h.repo.GetByID(ctx, msg.JobID)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			// No row, no work: redelivering will not conjure one.
			return fmt.Errorf("worker: job %s is unknown to the database: %w: %w",
				msg.JobID, err, domain.ErrNonRetryable)
		}
		return fmt.Errorf("worker: load job %s: %w: %w", msg.JobID, err, domain.ErrRetryable)
	}

	// Idempotency under at-least-once delivery: a finished job is never
	// processed again, whatever the broker replays (invariant 1).
	if domain.IsTerminal(job.Status) {
		return fmt.Errorf("worker: job %s is already %s: %w", job.ID, job.Status, errSettled)
	}

	if claimErr := h.repo.MarkProcessing(ctx, job.ID); claimErr != nil {
		if errors.Is(claimErr, domain.ErrInvalidTransition) {
			// The job reached a terminal status between the read and the
			// claim — another worker finished it first.
			return fmt.Errorf("worker: job %s was settled by another worker: %w: %w",
				job.ID, claimErr, errSettled)
		}
		return fmt.Errorf("worker: claim job %s: %w: %w", job.ID, claimErr, domain.ErrRetryable)
	}

	// The queued → processing leg of SYSTEM_DESIGN.md 9.3, measured from the
	// moment the message was published. On a redelivery it therefore includes
	// the backoff the job waited out, which is exactly what a queue that is
	// falling behind looks like from the outside.
	h.metrics.JobQueueWait(ctx, msg.Type.String(), h.now().Sub(msg.EnqueuedAt))

	// From here on the job is ours, and the broker has to be told we are still
	// working: with a backoff table configured the effective ack window is the
	// first backoff entry (5s by default), which even a small image can
	// outlive — so the heartbeat runs on every job, not only on video
	// (docs/adr/0011).
	stopHeartbeat := d.Heartbeat(ctx)
	defer stopHeartbeat()

	req, err := h.buildRequest(ctx, job)
	if err != nil {
		return err
	}

	result, err := h.proc.Process(ctx, req)
	if err != nil {
		// Already classified as retryable or non-retryable by the client.
		return err
	}

	if err := h.repo.MarkSucceeded(ctx, job.ID, result.Result); err != nil {
		if errors.Is(err, domain.ErrInvalidTransition) {
			return fmt.Errorf("worker: job %s changed status while it was being processed: %w: %w",
				job.ID, err, errSettled)
		}
		// The work is done but unrecorded. Retrying repeats the call to the
		// processing service, which is the price of not losing the result.
		log.ErrorContext(ctx, "processed job could not be recorded", slog.Any("error", err))
		return fmt.Errorf("worker: record result of job %s: %w: %w", job.ID, err, domain.ErrRetryable)
	}

	return nil
}

// buildRequest assembles the call to the processing service. A file payload
// travels as a short-lived presigned URL the service fetches itself, so the
// worker never reads the bytes.
func (h *Handler) buildRequest(ctx context.Context, job domain.Job) (processor.ProcessRequest, error) {
	req := processor.ProcessRequest{
		JobID:       job.ID,
		Type:        job.Type,
		ContentType: job.ContentType,
		SizeBytes:   job.SizeBytes,
		Text:        job.PayloadText,
	}
	if job.ObjectKey == nil {
		return req, nil
	}

	// Checking the object exists before handing out a URL for it is what makes
	// "file not found in MinIO" the non-retryable failure SYSTEM_DESIGN.md 4.2
	// calls for, instead of five identical attempts against a service that
	// cannot fetch it either (docs/adr/0015).
	if _, err := h.store.Stat(ctx, *job.ObjectKey); err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return req, fmt.Errorf("worker: payload of job %s is missing from the object store: %w: %w",
				job.ID, err, domain.ErrNonRetryable)
		}
		return req, fmt.Errorf("worker: stat payload of job %s: %w: %w", job.ID, err, domain.ErrRetryable)
	}

	url, err := h.store.Presign(ctx, *job.ObjectKey)
	if err != nil {
		return req, fmt.Errorf("worker: presign payload of job %s: %w: %w", job.ID, err, domain.ErrRetryable)
	}
	req.DownloadURL = &url

	return req, nil
}

// fail picks the answer to a failed delivery: the three branches of
// SYSTEM_DESIGN.md 4.2, plus the one for a worker that is shutting down.
func (h *Handler) fail(ctx context.Context, d Delivery, log *slog.Logger, cause error, elapsed time.Duration) {
	msg := d.Message()
	jobID := msg.JobID
	payloadType := msg.Type.String()
	redelivered := d.Attempt() > 1
	reason := truncate(cause.Error(), maxReasonLen)

	// A cancelled context cannot carry a database write, and the reason a job
	// stopped is worth recording even while the process is leaving — the same
	// detachment the API's compensations use.
	book := ctx
	if ctx.Err() != nil {
		book = context.WithoutCancel(ctx)
	}

	switch {
	case ctx.Err() != nil:
		// Not the job's failure but ours: hand it straight back rather than
		// making it wait out a backoff meant for a broken processor
		// (docs/adr/0015). It is not counted as an attempt either — the job was
		// never judged, and a rolling update would otherwise show up on the
		// dashboard as a wave of failures.
		log.WarnContext(book, "job interrupted by shutdown, returning it to the queue",
			slog.Any("error", cause))
		h.requeue(book, jobID, reason, log)
		h.nak(book, d, log, 0)

	case errors.Is(cause, domain.ErrNonRetryable):
		h.metrics.JobAttempt(ctx, payloadType, observability.OutcomeNonRetryable, elapsed, redelivered)
		h.metrics.JobCompleted(ctx, payloadType, domain.StatusFailed.String())
		log.ErrorContext(ctx, "job failed permanently", slog.Any("error", cause))
		if err := h.repo.MarkFailed(ctx, jobID, reason); err != nil {
			h.logMarkFailure(ctx, log, domain.StatusFailed, err)
		}
		h.term(ctx, d, log, reason)

	case d.IsLastAttempt():
		h.metrics.JobAttempt(ctx, payloadType, observability.OutcomeDeadLetter, elapsed, redelivered)
		h.metrics.JobCompleted(ctx, payloadType, domain.StatusDeadLetter.String())
		log.ErrorContext(ctx, "job exhausted its attempts", slog.Any("error", cause))
		h.deadLetter(ctx, d, log, reason)

	default:
		h.metrics.JobAttempt(ctx, payloadType, observability.OutcomeRetryable, elapsed, redelivered)
		log.WarnContext(ctx, "job failed, scheduling a retry",
			slog.Any("error", cause),
			slog.Duration("retry_in", d.Backoff()))
		h.requeue(ctx, jobID, reason, log)
		if err := d.NakWithBackoff(); err != nil {
			log.ErrorContext(ctx, "failed to nak the message", slog.Any("error", err))
		}
	}
}

// deadLetter closes a job that used up its deliveries and records it in the
// dead-letter stream.
func (h *Handler) deadLetter(ctx context.Context, d Delivery, log *slog.Logger, reason string) {
	msg := d.Message()

	if err := h.repo.MarkDeadLetter(ctx, msg.JobID, reason); err != nil {
		h.logMarkFailure(ctx, log, domain.StatusDeadLetter, err)
	}

	h.metrics.DeadLettered(ctx)

	if err := h.dlq.PublishDLQ(ctx, queue.DLQMessage{
		Job:      msg,
		Reason:   reason,
		Attempts: d.Attempt(),
		FailedAt: h.now().UTC(),
	}); err != nil {
		// The row in the database is the source of truth and already says
		// dead_letter; the stream entry is evidence on top of it. Losing the
		// evidence is loud, but it does not justify keeping the message alive
		// for a retry that would land in this same branch (docs/adr/0015).
		log.ErrorContext(ctx, "failed to publish the dead letter", slog.Any("error", err))
	}

	h.term(ctx, d, log, reason)
}

// requeue returns a job to the queue, keeping the reason for the next
// attempt's diagnostics.
func (h *Handler) requeue(ctx context.Context, jobID uuid.UUID, reason string, log *slog.Logger) {
	if err := h.repo.MarkQueued(ctx, jobID, reason); err != nil {
		h.logMarkFailure(ctx, log, domain.StatusQueued, err)
	}
}

// recoverPanic turns a panicking handler into an ordinary retryable failure:
// the worker survives, and the message is retried and eventually dead-lettered
// like any other failing job.
func (h *Handler) recoverPanic(ctx context.Context, d Delivery, log *slog.Logger, started time.Time) {
	rec := recover()
	if rec == nil {
		return
	}

	log.ErrorContext(ctx, "panic while processing a job",
		slog.Any("panic", rec),
		slog.String("stack", string(debug.Stack())))

	h.fail(ctx, d, log,
		fmt.Errorf("worker: panic while processing: %v: %w", rec, domain.ErrRetryable),
		h.now().Sub(started))
}

func (h *Handler) ack(ctx context.Context, d Delivery, log *slog.Logger) {
	if err := d.Ack(); err != nil {
		log.ErrorContext(ctx, "failed to ack the message", slog.Any("error", err))
	}
}

func (h *Handler) nak(ctx context.Context, d Delivery, log *slog.Logger, delay time.Duration) {
	if err := d.NakWithDelay(delay); err != nil {
		log.ErrorContext(ctx, "failed to nak the message", slog.Any("error", err))
	}
}

func (h *Handler) term(ctx context.Context, d Delivery, log *slog.Logger, reason string) {
	if err := d.Term(reason); err != nil {
		log.ErrorContext(ctx, "failed to terminate the message", slog.Any("error", err))
	}
}

// logMarkFailure reports a status change that did not happen. A lost race is
// expected and only worth a debug line; anything else means the database is
// unreachable, and the job's recorded status now lags behind reality.
func (h *Handler) logMarkFailure(ctx context.Context, log *slog.Logger, to domain.JobStatus, err error) {
	if errors.Is(err, domain.ErrInvalidTransition) {
		log.DebugContext(ctx, "status change refused by the state machine",
			slog.String("to", to.String()), slog.Any("error", err))
		return
	}
	log.ErrorContext(ctx, "failed to record the job status",
		slog.String("to", to.String()), slog.Any("error", err))
}

// truncate bounds a reason to n bytes without splitting a rune, so what lands
// in last_error stays valid UTF-8.
func truncate(text string, n int) string {
	text = strings.TrimSpace(text)
	if len(text) <= n {
		return text
	}

	text = text[:n]
	for len(text) > 0 && !utf8.ValidString(text) {
		text = text[:len(text)-1]
	}
	return text + "…"
}
