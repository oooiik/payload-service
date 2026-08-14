package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oooiik/payload-service/internal/domain"
	"github.com/oooiik/payload-service/internal/objectstore"
	"github.com/oooiik/payload-service/internal/processor"
	"github.com/oooiik/payload-service/internal/processor/processortest"
	"github.com/oooiik/payload-service/internal/queue"
	"github.com/oooiik/payload-service/internal/worker"
)

// --- fakes -----------------------------------------------------------------

// fakeRepo is an in-memory job store that records every status it was moved
// through. Transitions are not validated here — the state machine has its own
// tests; what these tests assert is which transition the worker asked for.
type fakeRepo struct {
	mu  sync.Mutex
	job domain.Job

	getErr        error
	processingErr error
	succeededErr  error
	queuedErr     error
	failedErr     error
	deadLetterErr error

	result   json.RawMessage
	moves    []domain.JobStatus
	reasons  map[domain.JobStatus]string
	attempts int
}

func newFakeRepo(job domain.Job) *fakeRepo {
	return &fakeRepo{job: job, reasons: map[domain.JobStatus]string{}}
}

func (r *fakeRepo) GetByID(_ context.Context, _ uuid.UUID) (domain.Job, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.getErr != nil {
		return domain.Job{}, r.getErr
	}
	return r.job, nil
}

func (r *fakeRepo) MarkProcessing(_ context.Context, _ uuid.UUID) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.processingErr != nil {
		return r.processingErr
	}
	r.attempts++
	r.job.Status = domain.StatusProcessing
	r.moves = append(r.moves, domain.StatusProcessing)
	return nil
}

func (r *fakeRepo) MarkSucceeded(_ context.Context, _ uuid.UUID, result json.RawMessage) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.succeededErr != nil {
		return r.succeededErr
	}
	r.result = result
	r.job.Status = domain.StatusSucceeded
	r.moves = append(r.moves, domain.StatusSucceeded)
	return nil
}

func (r *fakeRepo) MarkQueued(_ context.Context, _ uuid.UUID, reason string) error {
	return r.record(domain.StatusQueued, reason, r.queuedErr)
}

func (r *fakeRepo) MarkFailed(_ context.Context, _ uuid.UUID, reason string) error {
	return r.record(domain.StatusFailed, reason, r.failedErr)
}

func (r *fakeRepo) MarkDeadLetter(_ context.Context, _ uuid.UUID, reason string) error {
	return r.record(domain.StatusDeadLetter, reason, r.deadLetterErr)
}

func (r *fakeRepo) record(to domain.JobStatus, reason string, err error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err != nil {
		return err
	}
	r.job.Status = to
	r.moves = append(r.moves, to)
	r.reasons[to] = reason
	return nil
}

func (r *fakeRepo) movedTo() []domain.JobStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]domain.JobStatus(nil), r.moves...)
}

func (r *fakeRepo) reason(to domain.JobStatus) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reasons[to]
}

// fakeStore stands in for the object store.
type fakeStore struct {
	url          string
	statErr      error
	presignErr   error
	statCalls    int
	presignCalls int
}

func (s *fakeStore) Stat(_ context.Context, key string) (objectstore.ObjectInfo, error) {
	s.statCalls++
	if s.statErr != nil {
		return objectstore.ObjectInfo{}, s.statErr
	}
	return objectstore.ObjectInfo{Key: key, SizeBytes: 42}, nil
}

func (s *fakeStore) Presign(_ context.Context, _ string) (string, error) {
	s.presignCalls++
	if s.presignErr != nil {
		return "", s.presignErr
	}
	return s.url, nil
}

// fakeDLQ records what was published to the dead-letter stream.
type fakeDLQ struct {
	err      error
	messages []queue.DLQMessage
}

func (p *fakeDLQ) PublishDLQ(_ context.Context, msg queue.DLQMessage) error {
	p.messages = append(p.messages, msg)
	return p.err
}

// fakeDelivery records the acknowledgement the handler chose. It is the whole
// point of the Delivery interface: these tests drive every retry, dead-letter
// and terminate branch without a broker (docs/adr/0015).
type fakeDelivery struct {
	msg     queue.JobMessage
	attempt int
	last    bool
	backoff time.Duration

	acks       int
	naks       []time.Duration
	terms      []string
	heartbeats int
	stopped    int
}

func (d *fakeDelivery) Message() queue.JobMessage { return d.msg }
func (d *fakeDelivery) Attempt() int              { return d.attempt }
func (d *fakeDelivery) IsLastAttempt() bool       { return d.last }
func (d *fakeDelivery) Backoff() time.Duration    { return d.backoff }

func (d *fakeDelivery) Ack() error {
	d.acks++
	return nil
}

func (d *fakeDelivery) NakWithBackoff() error { return d.NakWithDelay(d.backoff) }

func (d *fakeDelivery) NakWithDelay(delay time.Duration) error {
	d.naks = append(d.naks, delay)
	return nil
}

func (d *fakeDelivery) Term(reason string) error {
	d.terms = append(d.terms, reason)
	return nil
}

func (d *fakeDelivery) Heartbeat(_ context.Context) func() {
	d.heartbeats++
	return func() { d.stopped++ }
}

// settled asserts that exactly one acknowledgement was sent, which is what the
// broker requires of every delivery.
func (d *fakeDelivery) settled(t *testing.T) {
	t.Helper()
	assert.Equal(t, 1, d.acks+len(d.naks)+len(d.terms),
		"exactly one of ack/nak/term must be sent: acks=%d naks=%v terms=%v", d.acks, d.naks, d.terms)
}

// --- fixtures --------------------------------------------------------------

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func textJob(status domain.JobStatus) domain.Job {
	text := "hello"
	return domain.Job{
		ID:          uuid.New(),
		Type:        domain.PayloadTypeText,
		Status:      status,
		PayloadText: &text,
		MaxAttempts: 5,
	}
}

func fileJob(status domain.JobStatus) domain.Job {
	key := "payloads/2026/08/14/" + uuid.NewString() + ".jpg"
	contentType := "image/jpeg"
	size := int64(2048)
	return domain.Job{
		ID:          uuid.New(),
		Type:        domain.PayloadTypeImage,
		Status:      status,
		ObjectKey:   &key,
		ContentType: &contentType,
		SizeBytes:   &size,
		MaxAttempts: 5,
	}
}

func deliveryFor(job domain.Job, attempt int, last bool) *fakeDelivery {
	return &fakeDelivery{
		msg: queue.JobMessage{
			JobID:      job.ID,
			Type:       job.Type,
			ObjectKey:  job.ObjectKey,
			Text:       job.PayloadText,
			EnqueuedAt: time.Now().UTC(),
		},
		attempt: attempt,
		last:    last,
		backoff: 15 * time.Second,
	}
}

// harness bundles the fakes so a test only names what it cares about.
type harness struct {
	repo  *fakeRepo
	store *fakeStore
	proc  *processortest.Mock
	dlq   *fakeDLQ
	h     *worker.Handler
}

func newHarness(job domain.Job, proc *processortest.Mock) *harness {
	repo := newFakeRepo(job)
	store := &fakeStore{url: "https://minio.example/payloads/object?X-Amz-Signature=abc"}
	dlq := &fakeDLQ{}

	return &harness{
		repo:  repo,
		store: store,
		proc:  proc,
		dlq:   dlq,
		h:     worker.NewHandler(repo, store, proc, dlq, discardLogger(), nil),
	}
}

// --- happy path ------------------------------------------------------------

func TestHandleTextJobSucceeds(t *testing.T) {
	job := textJob(domain.StatusQueued)
	result := `{"summary":"ok","tokens":12}`
	h := newHarness(job, processortest.NewSucceeding(result))
	d := deliveryFor(job, 1, false)

	h.h.Handle(context.Background(), d)

	assert.Equal(t, []domain.JobStatus{domain.StatusProcessing, domain.StatusSucceeded}, h.repo.movedTo())
	assert.JSONEq(t, result, string(h.repo.result))
	assert.Equal(t, 1, d.acks)
	d.settled(t)

	// A text payload has nothing to fetch, so the store is never touched.
	assert.Zero(t, h.store.statCalls)
	assert.Zero(t, h.store.presignCalls)

	req, ok := h.proc.LastRequest()
	require.True(t, ok)
	assert.Nil(t, req.DownloadURL)
	require.NotNil(t, req.Text)
	assert.Equal(t, "hello", *req.Text)
}

func TestHandleFileJobSendsAPresignedURL(t *testing.T) {
	job := fileJob(domain.StatusQueued)
	h := newHarness(job, processortest.NewSucceeding(`{"labels":["cat"]}`))
	d := deliveryFor(job, 1, false)

	h.h.Handle(context.Background(), d)

	assert.Equal(t, 1, h.store.statCalls)
	assert.Equal(t, 1, h.store.presignCalls)

	req, ok := h.proc.LastRequest()
	require.True(t, ok)
	require.NotNil(t, req.DownloadURL)
	assert.Equal(t, h.store.url, *req.DownloadURL)
	require.NotNil(t, req.ContentType)
	assert.Equal(t, "image/jpeg", *req.ContentType)

	assert.Equal(t, 1, d.acks)
	d.settled(t)
}

// The heartbeat is what keeps a delivery alive past the effective ack window,
// which with a backoff table is 5s — short enough that every job needs it, not
// only video (docs/adr/0011).
func TestHandleKeepsEveryDeliveryAlive(t *testing.T) {
	job := textJob(domain.StatusQueued)
	h := newHarness(job, processortest.NewSucceeding(`{}`))
	d := deliveryFor(job, 1, false)

	h.h.Handle(context.Background(), d)

	assert.Equal(t, 1, d.heartbeats, "a heartbeat must be started for every job")
	assert.Equal(t, 1, d.stopped, "the heartbeat must be stopped once the job is done")
}

// --- idempotency -----------------------------------------------------------

func TestHandleSkipsAFinishedJob(t *testing.T) {
	for _, status := range []domain.JobStatus{
		domain.StatusSucceeded,
		domain.StatusFailed,
		domain.StatusDeadLetter,
	} {
		t.Run(status.String(), func(t *testing.T) {
			job := textJob(status)
			h := newHarness(job, processortest.NewSucceeding(`{}`))
			d := deliveryFor(job, 2, false)

			h.h.Handle(context.Background(), d)

			assert.Zero(t, h.proc.Calls(), "a finished job must never be processed again")
			assert.Empty(t, h.repo.movedTo(), "a finished job must not change status")
			assert.Equal(t, 1, d.acks)
			d.settled(t)
		})
	}
}

func TestHandleAcksWhenAnotherWorkerWonTheClaim(t *testing.T) {
	job := textJob(domain.StatusQueued)
	h := newHarness(job, processortest.NewSucceeding(`{}`))
	h.repo.processingErr = fmt.Errorf("postgres: %w", domain.ErrInvalidTransition)
	d := deliveryFor(job, 1, false)

	h.h.Handle(context.Background(), d)

	assert.Zero(t, h.proc.Calls())
	assert.Equal(t, 1, d.acks)
	d.settled(t)
}

func TestHandleAcksWhenTheResultCanNoLongerBeRecorded(t *testing.T) {
	job := textJob(domain.StatusQueued)
	h := newHarness(job, processortest.NewSucceeding(`{}`))
	h.repo.succeededErr = fmt.Errorf("postgres: %w", domain.ErrInvalidTransition)
	d := deliveryFor(job, 1, false)

	h.h.Handle(context.Background(), d)

	assert.Equal(t, 1, d.acks)
	d.settled(t)
}

// --- retry -----------------------------------------------------------------

func TestHandleRetriesARetryableFailure(t *testing.T) {
	job := textJob(domain.StatusQueued)
	h := newHarness(job, processortest.NewFailing(
		fmt.Errorf("processor: service answered 503: %w", domain.ErrRetryable)))
	d := deliveryFor(job, 2, false)

	h.h.Handle(context.Background(), d)

	assert.Equal(t, []domain.JobStatus{domain.StatusProcessing, domain.StatusQueued}, h.repo.movedTo())
	assert.Contains(t, h.repo.reason(domain.StatusQueued), "503")
	assert.Equal(t, []time.Duration{15 * time.Second}, d.naks, "the nak must carry the delivery's backoff")
	assert.Empty(t, d.terms)
	d.settled(t)
}

// A database that is unreachable is infrastructure, not a verdict on the
// payload: the message goes back for another attempt (SYSTEM_DESIGN.md 4.2).
func TestHandleRetriesWhenTheDatabaseIsDown(t *testing.T) {
	job := textJob(domain.StatusQueued)
	h := newHarness(job, processortest.NewSucceeding(`{}`))
	h.repo.getErr = errors.New("dial tcp: connection refused")
	d := deliveryFor(job, 1, false)

	h.h.Handle(context.Background(), d)

	assert.Zero(t, h.proc.Calls())
	assert.Len(t, d.naks, 1)
	d.settled(t)
}

func TestHandleRetriesWhenTheStoreIsUnreachable(t *testing.T) {
	job := fileJob(domain.StatusQueued)
	h := newHarness(job, processortest.NewSucceeding(`{}`))
	h.store.statErr = errors.New("minio: i/o timeout")
	d := deliveryFor(job, 1, false)

	h.h.Handle(context.Background(), d)

	assert.Zero(t, h.proc.Calls())
	assert.Equal(t, []domain.JobStatus{domain.StatusProcessing, domain.StatusQueued}, h.repo.movedTo())
	assert.Len(t, d.naks, 1)
	d.settled(t)
}

// --- dead letter -----------------------------------------------------------

func TestHandleDeadLettersTheLastAttempt(t *testing.T) {
	job := textJob(domain.StatusQueued)
	h := newHarness(job, processortest.NewFailing(
		fmt.Errorf("processor: service answered 503: %w", domain.ErrRetryable)))
	d := deliveryFor(job, 5, true)

	h.h.Handle(context.Background(), d)

	assert.Equal(t, []domain.JobStatus{domain.StatusProcessing, domain.StatusDeadLetter}, h.repo.movedTo())
	require.Len(t, h.dlq.messages, 1)
	assert.Equal(t, job.ID, h.dlq.messages[0].Job.JobID)
	assert.Equal(t, 5, h.dlq.messages[0].Attempts)
	assert.Contains(t, h.dlq.messages[0].Reason, "503")

	require.Len(t, d.terms, 1)
	assert.Empty(t, d.naks, "an exhausted job must not be redelivered")
	d.settled(t)
}

// The row in the database is the source of truth; a dead letter that could not
// be published is loud but does not keep the message alive (docs/adr/0015).
func TestHandleTerminatesEvenWhenTheDeadLetterCannotBePublished(t *testing.T) {
	job := textJob(domain.StatusQueued)
	h := newHarness(job, processortest.NewFailing(
		fmt.Errorf("processor: timed out: %w", domain.ErrRetryable)))
	h.dlq.err = errors.New("nats: no responders")
	d := deliveryFor(job, 5, true)

	h.h.Handle(context.Background(), d)

	assert.Contains(t, h.repo.movedTo(), domain.StatusDeadLetter)
	require.Len(t, d.terms, 1)
	d.settled(t)
}

// --- non-retryable ---------------------------------------------------------

func TestHandleFailsANonRetryableJobWithoutRetrying(t *testing.T) {
	job := textJob(domain.StatusQueued)
	h := newHarness(job, processortest.NewFailing(
		fmt.Errorf("processor: service answered 422: unsupported payload: %w", domain.ErrNonRetryable)))
	d := deliveryFor(job, 1, false)

	h.h.Handle(context.Background(), d)

	assert.Equal(t, []domain.JobStatus{domain.StatusProcessing, domain.StatusFailed}, h.repo.movedTo())
	assert.Contains(t, h.repo.reason(domain.StatusFailed), "422")
	require.Len(t, d.terms, 1)
	assert.Empty(t, d.naks)
	assert.Empty(t, h.dlq.messages, "a non-retryable failure is not a dead letter")
	d.settled(t)
}

// "File not found in MinIO" is listed as non-retryable in SYSTEM_DESIGN.md 4.2,
// which is only reachable because the worker checks the object before handing
// out a URL for it.
func TestHandleFailsWhenThePayloadIsMissingFromTheStore(t *testing.T) {
	job := fileJob(domain.StatusQueued)
	h := newHarness(job, processortest.NewSucceeding(`{}`))
	h.store.statErr = fmt.Errorf("objectstore: stat: %w", domain.ErrNotFound)
	d := deliveryFor(job, 1, false)

	h.h.Handle(context.Background(), d)

	assert.Zero(t, h.proc.Calls(), "a missing payload must not reach the processing service")
	assert.Zero(t, h.store.presignCalls)
	assert.Equal(t, []domain.JobStatus{domain.StatusProcessing, domain.StatusFailed}, h.repo.movedTo())
	require.Len(t, d.terms, 1)
	d.settled(t)
}

func TestHandleTerminatesAJobThatIsNotInTheDatabase(t *testing.T) {
	job := textJob(domain.StatusQueued)
	h := newHarness(job, processortest.NewSucceeding(`{}`))
	h.repo.getErr = fmt.Errorf("postgres: %w", domain.ErrNotFound)
	d := deliveryFor(job, 1, false)

	h.h.Handle(context.Background(), d)

	assert.Zero(t, h.proc.Calls())
	require.Len(t, d.terms, 1)
	assert.Empty(t, d.naks)
	d.settled(t)
}

// --- shutdown and panics ---------------------------------------------------

// Shutdown is the worker's failure, not the job's: the message goes back
// immediately instead of waiting out a backoff (docs/adr/0015).
func TestHandleReturnsAnInterruptedJobWithoutDelay(t *testing.T) {
	job := textJob(domain.StatusQueued)
	ctx, cancel := context.WithCancel(context.Background())

	proc := &processortest.Mock{
		ProcessFunc: func(ctx context.Context, _ processor.ProcessRequest, _ int) (processor.ProcessResult, error) {
			cancel()
			return processor.ProcessResult{}, fmt.Errorf("processor: request cancelled: %w: %w",
				ctx.Err(), domain.ErrRetryable)
		},
	}
	h := newHarness(job, proc)
	d := deliveryFor(job, 1, false)

	h.h.Handle(ctx, d)

	assert.Equal(t, []domain.JobStatus{domain.StatusProcessing, domain.StatusQueued}, h.repo.movedTo())
	assert.Equal(t, []time.Duration{0}, d.naks, "an interrupted job must be redelivered at once")
	d.settled(t)
}

// A panic in one message is a bug, not a reason to lose the worker — or the
// message: it is handled as a retryable failure like any other.
func TestHandleRecoversFromAPanic(t *testing.T) {
	job := textJob(domain.StatusQueued)
	proc := &processortest.Mock{
		ProcessFunc: func(_ context.Context, _ processor.ProcessRequest, _ int) (processor.ProcessResult, error) {
			panic("boom")
		},
	}
	h := newHarness(job, proc)
	d := deliveryFor(job, 1, false)

	require.NotPanics(t, func() { h.h.Handle(context.Background(), d) })

	assert.Equal(t, []domain.JobStatus{domain.StatusProcessing, domain.StatusQueued}, h.repo.movedTo())
	assert.Contains(t, h.repo.reason(domain.StatusQueued), "panic")
	assert.Equal(t, []time.Duration{15 * time.Second}, d.naks)
	d.settled(t)
}

// A panic on the last attempt still ends in the dead-letter branch, so a
// deterministic crash cannot loop forever.
func TestHandleDeadLettersAPanicOnTheLastAttempt(t *testing.T) {
	job := textJob(domain.StatusQueued)
	proc := &processortest.Mock{
		ProcessFunc: func(_ context.Context, _ processor.ProcessRequest, _ int) (processor.ProcessResult, error) {
			panic("boom")
		},
	}
	h := newHarness(job, proc)
	d := deliveryFor(job, 5, true)

	require.NotPanics(t, func() { h.h.Handle(context.Background(), d) })

	assert.Contains(t, h.repo.movedTo(), domain.StatusDeadLetter)
	require.Len(t, h.dlq.messages, 1)
	require.Len(t, d.terms, 1)
	d.settled(t)
}

// --- bookkeeping -----------------------------------------------------------

// A reason that cannot be written must not keep the broker waiting: the
// acknowledgement is sent regardless.
func TestHandleAcknowledgesEvenWhenTheStatusCannotBeRecorded(t *testing.T) {
	job := textJob(domain.StatusQueued)
	h := newHarness(job, processortest.NewFailing(
		fmt.Errorf("processor: service answered 422: %w", domain.ErrNonRetryable)))
	h.repo.failedErr = errors.New("dial tcp: connection refused")
	d := deliveryFor(job, 1, false)

	h.h.Handle(context.Background(), d)

	require.Len(t, d.terms, 1)
	d.settled(t)
}
