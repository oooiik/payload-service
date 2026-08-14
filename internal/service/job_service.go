// Package service holds the use cases of the API: accepting a payload,
// reading a job back, listing, downloading and retrying. It orchestrates the
// repository, the object store and the queue, and owns the compensations that
// keep those three from drifting apart.
//
// It knows nothing about HTTP — no Gin, no status codes, no multipart. What it
// reports are domain errors, and translating them into a protocol is the
// caller's job.
package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/domain"
	"github.com/oooiik/payload-service/internal/objectstore"
	"github.com/oooiik/payload-service/internal/observability"
	"github.com/oooiik/payload-service/internal/queue"
)

// tracerName identifies the instrumentation scope of the spans this package
// opens.
const tracerName = "github.com/oooiik/payload-service/internal/service"

// ErrNotEnqueued means the job was stored but its message never reached the
// broker. The job is marked failed and can be revived with a retry; the API
// answers 503, because the failure is on our side and the client's request
// was otherwise valid.
var ErrNotEnqueued = errors.New("job stored but not enqueued")

// JobRepository is the persistence this service needs. It is declared here,
// on the consumer's side, so the repository package stays free to expose more
// than the API happens to use.
type JobRepository interface {
	Create(ctx context.Context, job *domain.Job) error
	GetByID(ctx context.Context, id uuid.UUID) (domain.Job, error)
	GetByIdempotencyKey(ctx context.Context, key string) (domain.Job, error)
	List(ctx context.Context, filter domain.ListFilter) ([]domain.Job, *domain.Cursor, error)
	MarkNotEnqueued(ctx context.Context, id uuid.UUID, reason string) error
	MarkQueuedForRetry(ctx context.Context, id uuid.UUID) error
}

// ObjectStore is the slice of object storage the API uses: it uploads, it
// hands out download URLs, and it deletes what it could not finish storing.
type ObjectStore interface {
	Put(ctx context.Context, key string, r io.Reader, size int64, contentType string) (objectstore.PutResult, error)
	Presign(ctx context.Context, key string) (string, error)
	Delete(ctx context.Context, key string) error
}

// Publisher enqueues accepted work.
type Publisher interface {
	Publish(ctx context.Context, msg queue.JobMessage) error
}

// JobService implements the API's use cases.
type JobService struct {
	repo      JobRepository
	store     ObjectStore
	publisher Publisher
	mime      *MIMEResolver

	limits      config.LimitsConfig
	maxAttempts int
	log         *slog.Logger
	metrics     *observability.Metrics
	tracer      trace.Tracer

	// now is the clock, injected so tests can pin the date an object key is
	// built from.
	now func() time.Time
}

// New builds the job service. maxAttempts is the broker's delivery limit,
// recorded on the job so a reader of the row can tell how many tries it had.
// A nil metrics value records nothing, which is what the unit tests pass.
func New(
	repo JobRepository,
	store ObjectStore,
	publisher Publisher,
	limits config.LimitsConfig,
	maxAttempts int,
	log *slog.Logger,
	metrics *observability.Metrics,
) *JobService {
	return &JobService{
		repo:        repo,
		store:       store,
		publisher:   publisher,
		mime:        NewMIMEResolver(limits),
		limits:      limits,
		maxAttempts: maxAttempts,
		log:         log,
		metrics:     metrics,
		tracer:      otel.Tracer(tracerName),
		now:         time.Now,
	}
}

// FileInput is an uploaded file as it arrives: a stream, plus what the client
// says about it. Content is read once and never held in full.
type FileInput struct {
	Filename            string
	DeclaredContentType string
	Content             io.Reader
}

// CreateJobInput is one create request.
//
// TrailingText exists because a multipart body is read in order: when the
// file part comes first, the text part has not been seen by the time the
// upload starts. The service calls it once the file is stored, and the caller
// returns whatever text turned up after it. It may be nil when there is
// nothing left to read.
type CreateJobInput struct {
	IdempotencyKey string
	Text           *string
	File           *FileInput
	TrailingText   func() (*string, error)
}

// CreateResult is the outcome of a create request. Existing is true when the
// Idempotency-Key matched a job that was already accepted, in which case the
// API answers 200 with that job instead of 202 with a new one.
type CreateResult struct {
	Job      domain.Job
	Existing bool
}

// Create accepts a payload: it validates it, streams the file into object
// storage, records the job and enqueues it.
//
// The three writes are not one transaction, so each one compensates for the
// step before it. An upload that cannot be recorded is deleted again; a job
// that cannot be enqueued is marked failed rather than left waiting for a
// message that will never come (docs/adr/0013).
func (s *JobService) Create(ctx context.Context, in CreateJobInput) (CreateResult, error) {
	// Checking the key before the upload turns a client's retry into a cheap
	// lookup instead of a repeated transfer. It is not the guarantee — the
	// unique index below is — only the shortcut.
	if in.IdempotencyKey != "" {
		existing, err := s.repo.GetByIdempotencyKey(ctx, in.IdempotencyKey)
		switch {
		case err == nil:
			return CreateResult{Job: existing, Existing: true}, nil
		case errors.Is(err, domain.ErrNotFound):
			// Not seen before; carry on and create it.
		default:
			return CreateResult{}, err
		}
	}

	if in.File != nil {
		return s.createWithFile(ctx, in)
	}
	return s.createTextOnly(ctx, in)
}

// createTextOnly handles the application/json variant of POST /jobs.
func (s *JobService) createTextOnly(ctx context.Context, in CreateJobInput) (CreateResult, error) {
	text, err := s.validateText(in.Text)
	if err != nil {
		return CreateResult{}, err
	}
	if text == nil {
		return CreateResult{}, fmt.Errorf("service: request carries neither text nor a file: %w", domain.ErrValidation)
	}

	job := s.newJob(in.IdempotencyKey, domain.PayloadTypeText)
	job.PayloadText = text

	return s.persistAndEnqueue(ctx, job, nil)
}

// createWithFile handles the multipart variant: the file streams straight
// into storage, hashed on the way through, and only then is anything written
// to the database.
func (s *JobService) createWithFile(ctx context.Context, in CreateJobInput) (CreateResult, error) {
	head, err := readHead(in.File.Content)
	if err != nil {
		return CreateResult{}, fmt.Errorf("service: read payload head: %w", err)
	}
	if len(head) == 0 {
		return CreateResult{}, fmt.Errorf("service: uploaded file is empty: %w", domain.ErrValidation)
	}

	resolved, err := s.resolveMIME(ctx, in.File.DeclaredContentType, head)
	if err != nil {
		return CreateResult{}, err
	}

	// The key is derived from the clock and a UUID only — the client's
	// filename never takes part in it.
	key := objectstore.NewObjectKey(s.now(), resolved.ContentType)

	// The sniffed head is put back in front of the rest of the stream, so the
	// object is stored whole without ever having been buffered whole.
	body := &captureReader{r: io.MultiReader(bytes.NewReader(head), in.File.Content)}

	// Length unknown: the store chunks the upload into parts of the
	// configured size, which is what bounds the memory one upload can hold.
	put, err := s.store.Put(ctx, key, body, -1, resolved.ContentType)
	if err != nil {
		// A read failure is the client's, not the storage's, and it already
		// carries the domain error the caller wrapped it in — a body over the
		// limit, say. Report that instead of the storage's version of it.
		if body.err != nil {
			return CreateResult{}, body.err
		}
		return CreateResult{}, fmt.Errorf("service: upload payload: %w", err)
	}

	// Whatever failure follows, the object must not outlive the request that
	// could not finish storing it.
	compensate := func(cause error) {
		if delErr := s.store.Delete(context.WithoutCancel(ctx), key); delErr != nil {
			s.log.ErrorContext(ctx, "failed to delete orphaned object",
				slog.String("object_key", key),
				slog.Any("error", delErr),
				slog.Any("cause", cause))
			return
		}
		s.log.WarnContext(ctx, "orphaned object deleted after failed create",
			slog.String("object_key", key), slog.Any("cause", cause))
	}

	text := in.Text
	if in.TrailingText != nil {
		trailing, trailErr := in.TrailingText()
		if trailErr != nil {
			compensate(trailErr)
			return CreateResult{}, trailErr
		}
		if trailing != nil {
			if text != nil {
				dupErr := fmt.Errorf("service: text supplied more than once: %w", domain.ErrValidation)
				compensate(dupErr)
				return CreateResult{}, dupErr
			}
			text = trailing
		}
	}

	validated, err := s.validateText(text)
	if err != nil {
		compensate(err)
		return CreateResult{}, err
	}

	job := s.newJob(in.IdempotencyKey, resolved.PayloadType)
	job.PayloadText = validated
	job.ObjectKey = &put.Key
	job.ContentType = &put.ContentType
	job.SizeBytes = &put.SizeBytes
	job.ChecksumSHA256 = &put.ChecksumSHA256
	if name := sanitiseFilename(in.File.Filename); name != "" {
		job.OriginalFilename = &name
	}

	return s.persistAndEnqueue(ctx, job, compensate)
}

// resolveMIME decides the payload's type from its first bytes, under a span of
// its own: it is the validate.payload step of SYSTEM_DESIGN.md 9.2, and a
// rejected upload is the one case where the trace has to say why the request
// never reached the storage.
func (s *JobService) resolveMIME(ctx context.Context, declared string, head []byte) (Resolution, error) {
	_, span := s.tracer.Start(ctx, "validate.payload")
	defer span.End()

	resolved, err := s.mime.Resolve(declared, head)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return resolved, err
	}

	span.SetAttributes(
		attribute.String("payload.type", resolved.PayloadType.String()),
		attribute.String("payload.content_type", resolved.ContentType),
	)
	return resolved, nil
}

// persistAndEnqueue writes the job and publishes its message, compensating
// for whichever of the two fails.
func (s *JobService) persistAndEnqueue(ctx context.Context, job domain.Job, compensate func(error)) (CreateResult, error) {
	if err := s.repo.Create(ctx, &job); err != nil {
		if compensate != nil {
			compensate(err)
		}
		// Two requests raced on the same key and this one lost. The winner's
		// job is the answer, exactly as if the pre-check had caught it.
		if errors.Is(err, domain.ErrDuplicateIdempotencyKey) && job.IdempotencyKey != nil {
			existing, getErr := s.repo.GetByIdempotencyKey(ctx, *job.IdempotencyKey)
			if getErr != nil {
				return CreateResult{}, err
			}
			return CreateResult{Job: existing, Existing: true}, nil
		}
		return CreateResult{}, err
	}

	if err := s.publish(ctx, job, job.Attempts); err != nil {
		reason := fmt.Sprintf("could not enqueue job: %v", err)
		// The object stays: the job row survives and a retry can publish it
		// again, which it could not do without the payload.
		if markErr := s.repo.MarkNotEnqueued(context.WithoutCancel(ctx), job.ID, reason); markErr != nil {
			s.log.ErrorContext(ctx, "failed to mark unqueued job as failed",
				slog.String("job_id", job.ID.String()), slog.Any("error", markErr))
		}
		s.log.ErrorContext(ctx, "job stored but not enqueued",
			slog.String("job_id", job.ID.String()), slog.Any("error", err))
		return CreateResult{}, fmt.Errorf("%w: %w", ErrNotEnqueued, err)
	}

	s.metrics.JobCreated(ctx, job.Type.String(), payloadBytes(job))

	s.log.InfoContext(ctx, "job accepted",
		slog.String("job_id", job.ID.String()),
		slog.String("type", job.Type.String()),
	)
	return CreateResult{Job: job}, nil
}

// payloadBytes is what job_payload_bytes records: the stored file's size, or
// the length of the text when there is no file. A job carries one or the other
// — the payload_present constraint sees to that.
func payloadBytes(job domain.Job) int64 {
	if job.SizeBytes != nil {
		return *job.SizeBytes
	}
	if job.PayloadText != nil {
		return int64(len(*job.PayloadText))
	}
	return 0
}

// publish hands the job to the queue. attempt distinguishes a manual retry
// from the original publish for the broker's deduplication (docs/adr/0011).
func (s *JobService) publish(ctx context.Context, job domain.Job, attempt int) error {
	return s.publisher.Publish(ctx, queue.JobMessage{
		JobID:       job.ID,
		Type:        job.Type,
		ObjectKey:   job.ObjectKey,
		ContentType: job.ContentType,
		SizeBytes:   job.SizeBytes,
		Text:        job.PayloadText,
		EnqueuedAt:  s.now().UTC(),
		Attempt:     attempt,
	})
}

// Get returns a job by id.
func (s *JobService) Get(ctx context.Context, id uuid.UUID) (domain.Job, error) {
	return s.repo.GetByID(ctx, id)
}

// List returns one page of jobs and the cursor of the next one. A limit of
// zero means the configured default; anything above the configured maximum is
// capped rather than rejected, so a client cannot ask for the whole table.
func (s *JobService) List(ctx context.Context, filter domain.ListFilter) ([]domain.Job, *domain.Cursor, error) {
	switch {
	case filter.Limit <= 0:
		filter.Limit = s.limits.ListDefaultLimit
	case filter.Limit > s.limits.ListMaxLimit:
		filter.Limit = s.limits.ListMaxLimit
	}
	return s.repo.List(ctx, filter)
}

// DownloadURL returns a short-lived presigned URL for a job's file. A job
// without a file has nothing to download, which is reported as not found.
func (s *JobService) DownloadURL(ctx context.Context, id uuid.UUID) (string, error) {
	job, err := s.repo.GetByID(ctx, id)
	if err != nil {
		return "", err
	}
	if job.ObjectKey == nil {
		return "", fmt.Errorf("service: job %s carries no file: %w", id, domain.ErrNotFound)
	}

	url, err := s.store.Presign(ctx, *job.ObjectKey)
	if err != nil {
		return "", err
	}

	// The signature is a bearer credential; only its redacted form may reach
	// a log (invariant 10).
	s.log.DebugContext(ctx, "presigned download url issued",
		slog.String("job_id", id.String()),
		slog.String("url", objectstore.RedactPresigned(url)),
	)
	return url, nil
}

// Retry re-enqueues a job that ended in failed or dead_letter. The repository
// rejects any other starting status with domain.ErrInvalidTransition, which
// the API reports as a conflict.
func (s *JobService) Retry(ctx context.Context, id uuid.UUID) (domain.Job, error) {
	job, err := s.repo.GetByID(ctx, id)
	if err != nil {
		return domain.Job{}, err
	}

	if retryErr := s.repo.MarkQueuedForRetry(ctx, id); retryErr != nil {
		return domain.Job{}, retryErr
	}

	// Re-read so the caller sees the status and timestamps the transition
	// actually wrote, not the ones from before it.
	job, err = s.repo.GetByID(ctx, id)
	if err != nil {
		return domain.Job{}, err
	}

	if err := s.publish(ctx, job, job.Attempts); err != nil {
		reason := fmt.Sprintf("could not enqueue job on retry: %v", err)
		if markErr := s.repo.MarkNotEnqueued(context.WithoutCancel(ctx), id, reason); markErr != nil {
			s.log.ErrorContext(ctx, "failed to mark unqueued job as failed",
				slog.String("job_id", id.String()), slog.Any("error", markErr))
		}
		return domain.Job{}, fmt.Errorf("%w: %w", ErrNotEnqueued, err)
	}

	s.log.InfoContext(ctx, "job re-enqueued",
		slog.String("job_id", id.String()), slog.Int("attempts", job.Attempts))
	return job, nil
}

// newJob builds a queued job with the server-owned fields filled in.
func (s *JobService) newJob(idempotencyKey string, payloadType domain.PayloadType) domain.Job {
	job := domain.Job{
		ID:          uuid.New(),
		Type:        payloadType,
		Status:      domain.StatusQueued,
		MaxAttempts: s.maxAttempts,
	}
	if idempotencyKey != "" {
		job.IdempotencyKey = &idempotencyKey
	}
	return job
}

// validateText checks the text payload against MAX_TEXT_BYTES and normalises
// an empty one to absent, so the payload_present constraint sees the truth.
func (s *JobService) validateText(text *string) (*string, error) {
	if text == nil {
		return nil, nil
	}
	if int64(len(*text)) > s.limits.MaxTextBytes {
		return nil, fmt.Errorf("service: text of %d bytes exceeds the limit of %d: %w",
			len(*text), s.limits.MaxTextBytes, domain.ErrPayloadTooLarge)
	}
	if strings.TrimSpace(*text) == "" {
		return nil, nil
	}
	return text, nil
}

// readHead reads up to SniffLen bytes for content sniffing. A short file is
// not an error: the sniffer works on whatever it gets.
func readHead(r io.Reader) ([]byte, error) {
	head := make([]byte, SniffLen)
	n, err := io.ReadFull(r, head)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, err
	}
	return head[:n], nil
}

// sanitiseFilename keeps the client's file name presentable without letting
// it mean anything: it is stored for display only and never touches the
// object key, so stripping the path is about readability, not safety.
func sanitiseFilename(name string) string {
	name = strings.TrimSpace(name)
	if idx := strings.LastIndexAny(name, `/\`); idx >= 0 {
		name = name[idx+1:]
	}
	const maxFilenameLen = 255
	if len(name) > maxFilenameLen {
		name = name[:maxFilenameLen]
	}
	return name
}

// captureReader remembers the first error its source produced. The storage
// client wraps read failures in its own vocabulary, which would hide the
// domain error the caller attached to the request body — the size limit above
// all. Keeping the original lets the API answer 413 instead of 500.
type captureReader struct {
	r   io.Reader
	err error
}

func (c *captureReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) && c.err == nil {
		c.err = err
	}
	return n, err
}
