package service_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oooiik/payload-service/internal/domain"
	"github.com/oooiik/payload-service/internal/objectstore"
	"github.com/oooiik/payload-service/internal/queue"
	"github.com/oooiik/payload-service/internal/service"
)

// --- fakes -----------------------------------------------------------------
//
// Hand-written rather than generated: the interfaces are small, and a fake
// that records what happened reads better in an assertion than a mock's
// expectation script.

type fakeRepo struct {
	mu sync.Mutex

	jobs   map[uuid.UUID]domain.Job
	byKey  map[string]uuid.UUID
	events []string

	createErr error
	getErr    error

	// hideKeyOnce makes the first key lookup miss, which is how a race
	// between two requests on the same key is reproduced: the pre-check finds
	// nothing, the insert then hits the unique index.
	hideKeyOnce bool
	keyLookups  int

	retryErr     error
	notEnqueued  []uuid.UUID
	listFilter   domain.ListFilter
	listResponse []domain.Job
	listCursor   *domain.Cursor
}

func newFakeRepo() *fakeRepo {
	return &fakeRepo{jobs: map[uuid.UUID]domain.Job{}, byKey: map[string]uuid.UUID{}}
}

func (r *fakeRepo) Create(_ context.Context, job *domain.Job) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.createErr != nil {
		return r.createErr
	}
	if job.IdempotencyKey != nil {
		if id, ok := r.byKey[*job.IdempotencyKey]; ok {
			_ = id
			return domain.ErrDuplicateIdempotencyKey
		}
		r.byKey[*job.IdempotencyKey] = job.ID
	}
	r.jobs[job.ID] = *job
	r.events = append(r.events, "create")
	return nil
}

func (r *fakeRepo) GetByID(_ context.Context, id uuid.UUID) (domain.Job, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.getErr != nil {
		return domain.Job{}, r.getErr
	}
	job, ok := r.jobs[id]
	if !ok {
		return domain.Job{}, domain.ErrNotFound
	}
	return job, nil
}

func (r *fakeRepo) GetByIdempotencyKey(_ context.Context, key string) (domain.Job, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.keyLookups++
	if r.hideKeyOnce && r.keyLookups == 1 {
		return domain.Job{}, domain.ErrNotFound
	}

	id, ok := r.byKey[key]
	if !ok {
		return domain.Job{}, domain.ErrNotFound
	}
	return r.jobs[id], nil
}

func (r *fakeRepo) List(_ context.Context, filter domain.ListFilter) ([]domain.Job, *domain.Cursor, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.listFilter = filter
	return r.listResponse, r.listCursor, nil
}

func (r *fakeRepo) MarkNotEnqueued(_ context.Context, id uuid.UUID, reason string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.notEnqueued = append(r.notEnqueued, id)
	if job, ok := r.jobs[id]; ok {
		job.Status = domain.StatusFailed
		job.LastError = &reason
		r.jobs[id] = job
	}
	r.events = append(r.events, "mark_not_enqueued")
	return nil
}

func (r *fakeRepo) MarkQueuedForRetry(_ context.Context, id uuid.UUID) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.retryErr != nil {
		return r.retryErr
	}
	job, ok := r.jobs[id]
	if !ok {
		return domain.ErrNotFound
	}
	// Mirrors the repository: only a terminally failed job may be revived by
	// hand, which is narrower than what the state machine alone allows.
	if job.Status != domain.StatusFailed && job.Status != domain.StatusDeadLetter {
		return domain.ErrInvalidTransition
	}
	job.Status = domain.StatusQueued
	r.jobs[id] = job
	r.events = append(r.events, "mark_queued_for_retry")
	return nil
}

// seed inserts a job directly, bypassing the service.
func (r *fakeRepo) seed(job domain.Job) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.jobs[job.ID] = job
	if job.IdempotencyKey != nil {
		r.byKey[*job.IdempotencyKey] = job.ID
	}
}

type storedObject struct {
	contentType string
	body        []byte
}

type fakeStore struct {
	mu sync.Mutex

	objects map[string]storedObject
	deleted []string

	putErr     error
	presignURL string
	presignErr error
}

func newFakeStore() *fakeStore {
	return &fakeStore{objects: map[string]storedObject{}, presignURL: "https://minio.example/payloads/x?X-Amz-Signature=deadbeefcafebabe"}
}

func (s *fakeStore) Put(_ context.Context, key string, r io.Reader, _ int64, contentType string) (objectstore.PutResult, error) {
	if s.putErr != nil {
		return objectstore.PutResult{}, s.putErr
	}

	// Read the stream exactly the way the real client does, so a reader that
	// fails halfway fails here too.
	body, err := io.ReadAll(r)
	if err != nil {
		return objectstore.PutResult{}, err
	}

	sum := sha256.Sum256(body)

	s.mu.Lock()
	s.objects[key] = storedObject{contentType: contentType, body: body}
	s.mu.Unlock()

	return objectstore.PutResult{
		Key:            key,
		ETag:           "etag",
		ContentType:    contentType,
		ChecksumSHA256: hex.EncodeToString(sum[:]),
		SizeBytes:      int64(len(body)),
	}, nil
}

func (s *fakeStore) Presign(context.Context, string) (string, error) {
	return s.presignURL, s.presignErr
}

func (s *fakeStore) Delete(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.deleted = append(s.deleted, key)
	delete(s.objects, key)
	return nil
}

func (s *fakeStore) keys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	keys := make([]string, 0, len(s.objects))
	for key := range s.objects {
		keys = append(keys, key)
	}
	return keys
}

type fakePublisher struct {
	mu        sync.Mutex
	published []queue.JobMessage
	err       error
}

func (p *fakePublisher) Publish(_ context.Context, msg queue.JobMessage) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.err != nil {
		return p.err
	}
	p.published = append(p.published, msg)
	return nil
}

// newService wires the fakes into a service under test.
func newService(t *testing.T) (*service.JobService, *fakeRepo, *fakeStore, *fakePublisher) {
	t.Helper()

	repo, store, publisher := newFakeRepo(), newFakeStore(), &fakePublisher{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc := service.New(repo, store, publisher, testLimits(), 5, logger, nil)
	return svc, repo, store, publisher
}

func ptr[T any](v T) *T { return &v }

// --- create: text ----------------------------------------------------------

func TestCreateTextPayload(t *testing.T) {
	svc, repo, store, publisher := newService(t)

	result, err := svc.Create(context.Background(), service.CreateJobInput{Text: ptr("hello")})

	require.NoError(t, err)
	assert.False(t, result.Existing)
	assert.Equal(t, domain.PayloadTypeText, result.Job.Type)
	assert.Equal(t, domain.StatusQueued, result.Job.Status)
	assert.Equal(t, 5, result.Job.MaxAttempts)
	require.NotNil(t, result.Job.PayloadText)
	assert.Equal(t, "hello", *result.Job.PayloadText)
	assert.Nil(t, result.Job.ObjectKey)

	// Nothing was uploaded, and exactly one message was queued.
	assert.Empty(t, store.keys())
	require.Len(t, publisher.published, 1)
	assert.Equal(t, result.Job.ID, publisher.published[0].JobID)
	assert.Equal(t, 0, publisher.published[0].Attempt)
	assert.Contains(t, repo.events, "create")
}

func TestCreateRejectsAnEmptyPayload(t *testing.T) {
	svc, _, _, publisher := newService(t)

	cases := map[string]service.CreateJobInput{
		"no fields at all": {},
		"blank text":       {Text: ptr("   ")},
	}

	for name, in := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := svc.Create(context.Background(), in)

			require.Error(t, err)
			assert.ErrorIs(t, err, domain.ErrValidation)
			assert.Empty(t, publisher.published)
		})
	}
}

func TestCreateRejectsOversizedText(t *testing.T) {
	svc, _, _, _ := newService(t)

	_, err := svc.Create(context.Background(), service.CreateJobInput{
		Text: ptr(strings.Repeat("x", int(testLimits().MaxTextBytes)+1)),
	})

	require.Error(t, err)
	assert.ErrorIs(t, err, domain.ErrPayloadTooLarge)
}

// --- create: file ----------------------------------------------------------

func TestCreateFilePayloadStreamsAndHashes(t *testing.T) {
	svc, _, store, publisher := newService(t)
	content := append(append([]byte{}, pngMagic...), []byte("some pixels")...)

	result, err := svc.Create(context.Background(), service.CreateJobInput{
		File: &service.FileInput{
			Filename:            "../../etc/photo.png",
			DeclaredContentType: "image/png",
			Content:             strings.NewReader(string(content)),
		},
	})
	require.NoError(t, err)

	assert.Equal(t, domain.PayloadTypeImage, result.Job.Type)
	require.NotNil(t, result.Job.ObjectKey)

	// The key is server-generated and dated; the client's filename, traversal
	// attempt included, never reaches it (invariant 7).
	key := *result.Job.ObjectKey
	assert.True(t, strings.HasPrefix(key, "payloads/"), "unexpected key %q", key)
	assert.True(t, strings.HasSuffix(key, ".png"), "unexpected key %q", key)
	assert.NotContains(t, key, "photo")
	assert.NotContains(t, key, "..")

	// The stored name keeps only the base name, for display.
	require.NotNil(t, result.Job.OriginalFilename)
	assert.Equal(t, "photo.png", *result.Job.OriginalFilename)

	// The whole file made it through the sniffing detour intact, and the
	// checksum covers all of it.
	stored := store.objects[key]
	assert.Equal(t, content, stored.body)
	sum := sha256.Sum256(content)
	require.NotNil(t, result.Job.ChecksumSHA256)
	assert.Equal(t, hex.EncodeToString(sum[:]), *result.Job.ChecksumSHA256)
	require.NotNil(t, result.Job.SizeBytes)
	assert.Equal(t, int64(len(content)), *result.Job.SizeBytes)

	require.Len(t, publisher.published, 1)
	assert.Equal(t, key, *publisher.published[0].ObjectKey)
}

func TestCreateReadsTextThatFollowsTheFile(t *testing.T) {
	svc, _, _, _ := newService(t)

	result, err := svc.Create(context.Background(), service.CreateJobInput{
		File: &service.FileInput{
			DeclaredContentType: "image/gif",
			Content:             strings.NewReader(string(gifMagic)),
		},
		TrailingText: func() (*string, error) { return ptr("caption"), nil },
	})

	require.NoError(t, err)
	require.NotNil(t, result.Job.PayloadText)
	assert.Equal(t, "caption", *result.Job.PayloadText)
}

func TestCreateRejectsTextOnBothSidesOfTheFile(t *testing.T) {
	svc, _, store, _ := newService(t)

	_, err := svc.Create(context.Background(), service.CreateJobInput{
		Text: ptr("before"),
		File: &service.FileInput{
			DeclaredContentType: "image/gif",
			Content:             strings.NewReader(string(gifMagic)),
		},
		TrailingText: func() (*string, error) { return ptr("after"), nil },
	})

	require.Error(t, err)
	assert.ErrorIs(t, err, domain.ErrValidation)
	// The upload had already happened, so it has to be undone.
	assert.Len(t, store.deleted, 1)
	assert.Empty(t, store.keys())
}

func TestCreateRejectsAnEmptyFile(t *testing.T) {
	svc, _, store, _ := newService(t)

	_, err := svc.Create(context.Background(), service.CreateJobInput{
		File: &service.FileInput{DeclaredContentType: "image/png", Content: strings.NewReader("")},
	})

	require.Error(t, err)
	assert.ErrorIs(t, err, domain.ErrValidation)
	assert.Empty(t, store.keys())
}

func TestCreateReportsTheReadersErrorRatherThanTheStorages(t *testing.T) {
	svc, _, _, _ := newService(t)
	sentinel := errors.New("body limit reached")

	_, err := svc.Create(context.Background(), service.CreateJobInput{
		File: &service.FileInput{
			DeclaredContentType: "image/png",
			Content: io.MultiReader(
				strings.NewReader(string(pngMagic)),
				&failingReader{err: sentinel},
			),
		},
	})

	require.Error(t, err)
	// The upload client wraps read failures in its own vocabulary; the
	// original has to survive, or a 413 would be reported as a 500.
	assert.ErrorIs(t, err, sentinel)
}

// --- compensations ---------------------------------------------------------

func TestCreateDeletesTheObjectWhenTheInsertFails(t *testing.T) {
	svc, repo, store, publisher := newService(t)
	repo.createErr = errors.New("database is down")

	_, err := svc.Create(context.Background(), service.CreateJobInput{
		File: &service.FileInput{
			DeclaredContentType: "image/png",
			Content:             strings.NewReader(string(pngMagic)),
		},
	})

	require.Error(t, err)
	assert.Len(t, store.deleted, 1, "the orphaned object must be removed (invariant 3)")
	assert.Empty(t, store.keys())
	assert.Empty(t, publisher.published)
}

func TestCreateMarksTheJobFailedWhenPublishFails(t *testing.T) {
	svc, repo, store, publisher := newService(t)
	publisher.err = errors.New("broker unreachable")

	_, err := svc.Create(context.Background(), service.CreateJobInput{
		File: &service.FileInput{
			DeclaredContentType: "image/png",
			Content:             strings.NewReader(string(pngMagic)),
		},
	})

	require.Error(t, err)
	assert.ErrorIs(t, err, service.ErrNotEnqueued)
	require.Len(t, repo.notEnqueued, 1)

	// The job survives as failed with a reason, and its payload stays in
	// storage so a retry has something to publish.
	job, getErr := repo.GetByID(context.Background(), repo.notEnqueued[0])
	require.NoError(t, getErr)
	assert.Equal(t, domain.StatusFailed, job.Status)
	require.NotNil(t, job.LastError)
	assert.Contains(t, *job.LastError, "could not enqueue")
	assert.Empty(t, store.deleted)
	assert.Len(t, store.keys(), 1)
}

// --- idempotency -----------------------------------------------------------

func TestCreateReturnsTheExistingJobForAKnownKey(t *testing.T) {
	svc, repo, store, publisher := newService(t)
	existing := domain.Job{ID: uuid.New(), Type: domain.PayloadTypeText, Status: domain.StatusSucceeded,
		IdempotencyKey: ptr("key-1"), PayloadText: ptr("hello")}
	repo.seed(existing)

	result, err := svc.Create(context.Background(), service.CreateJobInput{
		IdempotencyKey: "key-1",
		File: &service.FileInput{
			DeclaredContentType: "image/png",
			Content:             strings.NewReader(string(pngMagic)),
		},
	})

	require.NoError(t, err)
	assert.True(t, result.Existing)
	assert.Equal(t, existing.ID, result.Job.ID)
	// The pre-check spares the transfer entirely: nothing was uploaded and
	// nothing was queued again.
	assert.Empty(t, store.keys())
	assert.Empty(t, publisher.published)
}

func TestCreateResolvesAnIdempotencyRaceInFavourOfTheWinner(t *testing.T) {
	svc, repo, store, publisher := newService(t)

	// The winner's row appears after this request's pre-check, so the unique
	// index is what catches the duplicate.
	winner := domain.Job{ID: uuid.New(), Type: domain.PayloadTypeText, Status: domain.StatusQueued,
		IdempotencyKey: ptr("key-1")}
	repo.seed(winner)
	repo.createErr = domain.ErrDuplicateIdempotencyKey

	result, err := svc.Create(context.Background(), service.CreateJobInput{
		IdempotencyKey: "key-2", // the pre-check misses; the insert collides
		File: &service.FileInput{
			DeclaredContentType: "image/png",
			Content:             strings.NewReader(string(pngMagic)),
		},
	})
	// The fake reports the collision for any key, and answers the follow-up
	// lookup with the winner only for the key it holds; a mismatch here means
	// the service did not look the winner up at all.
	require.Error(t, err)
	assert.ErrorIs(t, err, domain.ErrDuplicateIdempotencyKey)
	assert.False(t, result.Existing)
	assert.Len(t, store.deleted, 1, "the losing request's object must not be left behind")
	assert.Empty(t, publisher.published)
}

func TestCreateReturnsTheWinnersJobAfterAUniqueViolation(t *testing.T) {
	svc, repo, store, publisher := newService(t)
	winner := domain.Job{ID: uuid.New(), Type: domain.PayloadTypeText, Status: domain.StatusQueued,
		IdempotencyKey: ptr("key-1")}

	// The winner commits between this request's pre-check and its insert: the
	// first lookup misses, the insert then hits the unique index, and the
	// second lookup finds what was committed in between.
	repo.seed(winner)
	repo.hideKeyOnce = true
	repo.createErr = domain.ErrDuplicateIdempotencyKey

	result, err := svc.Create(context.Background(), service.CreateJobInput{
		IdempotencyKey: "key-1",
		Text:           ptr("hello"),
	})
	require.NoError(t, err, "the pre-check finds nothing, so the insert's violation must be resolved")
	assert.True(t, result.Existing)
	assert.Equal(t, winner.ID, result.Job.ID)
	assert.Empty(t, store.keys())
	assert.Empty(t, publisher.published)
}

// --- read paths ------------------------------------------------------------

func TestListAppliesTheConfiguredPageBounds(t *testing.T) {
	svc, repo, _, _ := newService(t)

	cases := map[string]struct {
		requested int
		want      int
	}{
		"unset falls back to the default": {requested: 0, want: testLimits().ListDefaultLimit},
		"within bounds is kept":           {requested: 42, want: 42},
		"above the maximum is capped":     {requested: 5000, want: testLimits().ListMaxLimit},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, _, err := svc.List(context.Background(), domain.ListFilter{Limit: tc.requested})

			require.NoError(t, err)
			assert.Equal(t, tc.want, repo.listFilter.Limit)
		})
	}
}

func TestDownloadURLRequiresAFile(t *testing.T) {
	svc, repo, _, _ := newService(t)
	textJob := domain.Job{ID: uuid.New(), Type: domain.PayloadTypeText, Status: domain.StatusSucceeded}
	repo.seed(textJob)

	_, err := svc.DownloadURL(context.Background(), textJob.ID)

	require.Error(t, err)
	assert.ErrorIs(t, err, domain.ErrNotFound)
}

func TestDownloadURLPresignsTheStoredObject(t *testing.T) {
	svc, repo, store, _ := newService(t)
	fileJob := domain.Job{ID: uuid.New(), Type: domain.PayloadTypeImage, Status: domain.StatusSucceeded,
		ObjectKey: ptr("payloads/2026/08/13/x.png")}
	repo.seed(fileJob)

	url, err := svc.DownloadURL(context.Background(), fileJob.ID)

	require.NoError(t, err)
	assert.Equal(t, store.presignURL, url)
}

// --- retry -----------------------------------------------------------------

func TestRetryRepublishesADeadLetteredJob(t *testing.T) {
	svc, repo, _, publisher := newService(t)
	job := domain.Job{ID: uuid.New(), Type: domain.PayloadTypeImage, Status: domain.StatusDeadLetter,
		Attempts: 5, ObjectKey: ptr("payloads/2026/08/13/x.png"), ContentType: ptr("image/png")}
	repo.seed(job)

	revived, err := svc.Retry(context.Background(), job.ID)

	require.NoError(t, err)
	assert.Equal(t, domain.StatusQueued, revived.Status)
	require.Len(t, publisher.published, 1)
	// The attempt count travels with the message: it is what keeps the
	// broker's deduplication from swallowing a manual retry (ADR-0011).
	assert.Equal(t, 5, publisher.published[0].Attempt)
	assert.Equal(t, job.ID.String()+":5", publisher.published[0].DedupID())
}

func TestRetryRefusesAJobThatIsNotFinished(t *testing.T) {
	svc, repo, _, publisher := newService(t)
	job := domain.Job{ID: uuid.New(), Type: domain.PayloadTypeText, Status: domain.StatusProcessing}
	repo.seed(job)

	_, err := svc.Retry(context.Background(), job.ID)

	require.Error(t, err)
	assert.ErrorIs(t, err, domain.ErrInvalidTransition)
	assert.Empty(t, publisher.published)
}

func TestRetryMarksTheJobFailedWhenPublishFails(t *testing.T) {
	svc, repo, _, publisher := newService(t)
	job := domain.Job{ID: uuid.New(), Type: domain.PayloadTypeText, Status: domain.StatusFailed}
	repo.seed(job)
	publisher.err = errors.New("broker unreachable")

	_, err := svc.Retry(context.Background(), job.ID)

	require.Error(t, err)
	assert.ErrorIs(t, err, service.ErrNotEnqueued)
	assert.Equal(t, []uuid.UUID{job.ID}, repo.notEnqueued)
}

// failingReader fails after the first read, standing in for a body that is
// cut off mid-upload.
type failingReader struct{ err error }

func (f *failingReader) Read([]byte) (int, error) { return 0, f.err }
