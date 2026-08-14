package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/domain"
	"github.com/oooiik/payload-service/internal/httpapi"
	"github.com/oooiik/payload-service/internal/httpapi/dto"
	"github.com/oooiik/payload-service/internal/httpapi/handler"
	"github.com/oooiik/payload-service/internal/observability"
	"github.com/oooiik/payload-service/internal/service"
)

func TestMain(m *testing.M) {
	gin.SetMode(gin.TestMode)

	// The binaries install the providers before the router; without a tracer
	// provider otelgin records nothing and no response could carry a trace id,
	// so the tests run against the same setup production does. Tests that
	// assert on a scrape install their own through testTelemetry — this one is
	// the floor under the rest.
	telemetry, err := observability.Init(context.Background(),
		config.AppConfig{Env: config.EnvDev, ServiceName: "payload-api"},
		config.OTelConfig{ServiceName: "payload-api", TracesSampler: observability.SamplerAlwaysOn, TracesSamplerArg: 1},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		panic(err)
	}

	code := m.Run()
	_ = telemetry.Shutdown(context.Background())
	os.Exit(code)
}

// --- test doubles ----------------------------------------------------------

// fakeService answers with whatever the test set up, and records the input it
// was called with so the handler's parsing can be asserted on.
type fakeService struct {
	createResult service.CreateResult
	createErr    error
	createInput  service.CreateJobInput
	uploaded     []byte
	trailingText *string

	job      domain.Job
	getErr   error
	getPanic bool

	jobs      []domain.Job
	cursor    *domain.Cursor
	listErr   error
	filter    domain.ListFilter
	url       string
	urlErr    error
	retryJob  domain.Job
	retryErr  error
	retryCall int
}

func (f *fakeService) Create(_ context.Context, in service.CreateJobInput) (service.CreateResult, error) {
	f.createInput = in

	// Consume the body the way the real service does, so the handler's
	// streaming is exercised rather than skipped.
	if in.File != nil {
		body, err := io.ReadAll(in.File.Content)
		if err != nil {
			return service.CreateResult{}, err
		}
		f.uploaded = body
	}
	if in.TrailingText != nil {
		text, err := in.TrailingText()
		if err != nil {
			return service.CreateResult{}, err
		}
		f.trailingText = text
	}

	return f.createResult, f.createErr
}

func (f *fakeService) Get(context.Context, uuid.UUID) (domain.Job, error) {
	if f.getPanic {
		panic("handler exploded")
	}
	return f.job, f.getErr
}

func (f *fakeService) List(_ context.Context, filter domain.ListFilter) ([]domain.Job, *domain.Cursor, error) {
	f.filter = filter
	return f.jobs, f.cursor, f.listErr
}

func (f *fakeService) DownloadURL(context.Context, uuid.UUID) (string, error) {
	return f.url, f.urlErr
}

func (f *fakeService) Retry(context.Context, uuid.UUID) (domain.Job, error) {
	f.retryCall++
	return f.retryJob, f.retryErr
}

// --- fixtures --------------------------------------------------------------

func testConfig() config.Config {
	return config.Config{
		App: config.AppConfig{Env: config.EnvDev, LogLevel: "error", ServiceName: "payload-api"},
		HTTP: config.HTTPConfig{
			Port: 8080, ReadTimeout: 30 * time.Second, WriteTimeout: 30 * time.Second,
			ShutdownTimeout: 30 * time.Second, ShutdownDelay: time.Second,
			ReadyzTimeout: 2 * time.Second, PollRetryAfter: 2 * time.Second,
			ProblemBaseURL: "https://docs.example.com/errors",
			TrustedProxies: []string{"10.0.0.0/8"},
		},
		Limits: config.LimitsConfig{
			MaxUploadBytes:      4096,
			MaxTextBytes:        64,
			AllowedMIMEDocument: []string{"application/pdf", "text/plain"},
			AllowedMIMEImage:    []string{"image/png", "image/gif"},
			AllowedMIMEVideo:    []string{"video/mp4"},
			ListDefaultLimit:    20,
			ListMaxLimit:        100,
		},
		// Wide enough that only the tests that mean to hit the limit do.
		RateLimit: config.RateLimitConfig{RPS: 1000, Burst: 1000, CreateRPS: 1000, CreateBurst: 1000, IdleTTL: time.Minute},
		CORS:      config.CORSConfig{AllowedMethods: []string{"GET", "POST", "OPTIONS"}, MaxAge: time.Minute},
		OTel:      config.OTelConfig{ServiceName: "payload-api", TracesSampler: "always_on", TracesSamplerArg: 1},
	}
}

// testTelemetry installs the providers for one test and returns the two
// handles the router needs: the registry behind GET /metrics and the
// instruments the middleware records into. Both are per-test, so one test's
// requests never show up in another's scrape.
func testTelemetry(t *testing.T) (*observability.Telemetry, *observability.Metrics) {
	t.Helper()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	// No endpoint: spans are recorded so responses carry a trace id, and
	// nothing is exported anywhere.
	telemetry, err := observability.Init(t.Context(),
		config.AppConfig{Env: config.EnvDev, LogLevel: "info", ServiceName: "payload-api"},
		config.OTelConfig{ServiceName: "payload-api", TracesSampler: observability.SamplerAlwaysOn, TracesSamplerArg: 1},
		logger)
	require.NoError(t, err)
	t.Cleanup(func() { _ = telemetry.Shutdown(context.Background()) })

	metrics, err := observability.NewMetrics()
	require.NoError(t, err)

	return telemetry, metrics
}

func newTestServer(t *testing.T, cfg config.Config, svc *fakeService, probes ...handler.Probe) http.Handler {
	t.Helper()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	telemetry, metrics := testTelemetry(t)
	router, err := httpapi.NewRouter(httpapi.Deps{
		Config:    cfg,
		Logger:    logger,
		Metrics:   metrics,
		Telemetry: telemetry,
		Jobs:      handler.NewJobs(svc, httpapi.BasePath, cfg.HTTP, cfg.Limits, logger),
		Health:    handler.NewHealth(cfg.HTTP.ReadyzTimeout, probes...),
	})
	require.NoError(t, err)
	return router
}

func queuedJob() domain.Job {
	return domain.Job{
		ID: uuid.New(), Type: domain.PayloadTypeText, Status: domain.StatusQueued,
		MaxAttempts: 5, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	}
}

// do sends a request and returns the recorded response.
func do(handlerUnderTest http.Handler, req *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	handlerUnderTest.ServeHTTP(rec, req)
	return rec
}

// decodeProblem reads an error response and checks its envelope.
func decodeProblem(t *testing.T, rec *httptest.ResponseRecorder) dto.Problem {
	t.Helper()

	assert.Equal(t, dto.ProblemContentType, rec.Header().Get("Content-Type"))

	var problem dto.Problem
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &problem))
	assert.Equal(t, rec.Code, problem.Status)
	assert.NotEmpty(t, problem.Type)
	return problem
}

// multipartBody builds a multipart body from the parts in the given order,
// which is what makes the field-order behaviour testable.
type part struct {
	field       string
	filename    string
	contentType string
	content     string
}

func multipartBody(t *testing.T, parts ...part) (io.Reader, string) {
	t.Helper()

	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)

	for _, p := range parts {
		var (
			w   io.Writer
			err error
		)
		if p.filename == "" {
			w, err = writer.CreateFormField(p.field)
		} else {
			header := make(map[string][]string)
			header["Content-Disposition"] = []string{
				fmt.Sprintf(`form-data; name=%q; filename=%q`, p.field, p.filename),
			}
			if p.contentType != "" {
				header["Content-Type"] = []string{p.contentType}
			}
			w, err = writer.CreatePart(header)
		}
		require.NoError(t, err)
		_, err = io.WriteString(w, p.content)
		require.NoError(t, err)
	}
	require.NoError(t, writer.Close())

	return &buf, writer.FormDataContentType()
}

// --- POST /jobs ------------------------------------------------------------

func TestCreateFromJSONAnswers202(t *testing.T) {
	job := queuedJob()
	svc := &fakeService{createResult: service.CreateResult{Job: job}}
	srv := newTestServer(t, testConfig(), svc)

	req := httptest.NewRequest(http.MethodPost, httpapi.BasePath+"/jobs",
		strings.NewReader(`{"text":"hello"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(handler.IdempotencyKeyHeader, "key-1")

	rec := do(srv, req)

	require.Equal(t, http.StatusAccepted, rec.Code)

	var body dto.AcceptedJob
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	assert.Equal(t, job.ID, body.ID)
	assert.Equal(t, "queued", body.Status)
	assert.Equal(t, httpapi.BasePath+"/jobs/"+job.ID.String(), body.Links.Self)

	require.NotNil(t, svc.createInput.Text)
	assert.Equal(t, "hello", *svc.createInput.Text)
	assert.Equal(t, "key-1", svc.createInput.IdempotencyKey)
}

func TestCreateAnswers200ForAReplayedIdempotencyKey(t *testing.T) {
	job := queuedJob()
	svc := &fakeService{createResult: service.CreateResult{Job: job, Existing: true}}
	srv := newTestServer(t, testConfig(), svc)

	req := httptest.NewRequest(http.MethodPost, httpapi.BasePath+"/jobs", strings.NewReader(`{"text":"hello"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(handler.IdempotencyKeyHeader, "key-1")

	rec := do(srv, req)

	// The job already existed, so this is not a new acceptance.
	require.Equal(t, http.StatusOK, rec.Code)
}

func TestCreateFromMultipartStreamsTheFile(t *testing.T) {
	job := queuedJob()
	job.Type = domain.PayloadTypeImage
	svc := &fakeService{createResult: service.CreateResult{Job: job}}
	srv := newTestServer(t, testConfig(), svc)

	content := "\x89PNG\r\n\x1a\nfake pixels"
	body, contentType := multipartBody(t,
		part{field: "text", content: "caption"},
		part{field: "file", filename: "photo.png", contentType: "image/png", content: content},
	)

	req := httptest.NewRequest(http.MethodPost, httpapi.BasePath+"/jobs", body)
	req.Header.Set("Content-Type", contentType)

	rec := do(srv, req)

	require.Equal(t, http.StatusAccepted, rec.Code)
	assert.Equal(t, content, string(svc.uploaded))
	require.NotNil(t, svc.createInput.File)
	assert.Equal(t, "photo.png", svc.createInput.File.Filename)
	assert.Equal(t, "image/png", svc.createInput.File.DeclaredContentType)
	require.NotNil(t, svc.createInput.Text)
	assert.Equal(t, "caption", *svc.createInput.Text)
}

func TestCreateFromMultipartReadsTextAfterTheFile(t *testing.T) {
	svc := &fakeService{createResult: service.CreateResult{Job: queuedJob()}}
	srv := newTestServer(t, testConfig(), svc)

	body, contentType := multipartBody(t,
		part{field: "file", filename: "photo.png", contentType: "image/png", content: "\x89PNG\r\n\x1a\ndata"},
		part{field: "ignored", content: "whatever"},
		part{field: "text", content: "caption after the file"},
	)

	req := httptest.NewRequest(http.MethodPost, httpapi.BasePath+"/jobs", body)
	req.Header.Set("Content-Type", contentType)

	rec := do(srv, req)

	require.Equal(t, http.StatusAccepted, rec.Code)
	// The field order is free: the text is picked up by the callback the
	// service runs once the upload is done.
	assert.Nil(t, svc.createInput.Text)
	require.NotNil(t, svc.trailingText)
	assert.Equal(t, "caption after the file", *svc.trailingText)
}

func TestCreateRejectsTextOverTheLimitWith413(t *testing.T) {
	svc := &fakeService{createResult: service.CreateResult{Job: queuedJob()}}
	cfg := testConfig()
	srv := newTestServer(t, cfg, svc)

	body, contentType := multipartBody(t,
		part{field: "text", content: strings.Repeat("x", int(cfg.Limits.MaxTextBytes)+1)},
	)
	req := httptest.NewRequest(http.MethodPost, httpapi.BasePath+"/jobs", body)
	req.Header.Set("Content-Type", contentType)

	rec := do(srv, req)

	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)
	problem := decodeProblem(t, rec)
	assert.Contains(t, problem.Type, dto.ProblemPayloadTooLarge)
}

func TestCreateRejectsABodyOverTheUploadLimitWith413(t *testing.T) {
	svc := &fakeService{createResult: service.CreateResult{Job: queuedJob()}}
	cfg := testConfig()
	srv := newTestServer(t, cfg, svc)

	oversized := strings.Repeat("x", int(cfg.Limits.MaxUploadBytes)+1)
	req := httptest.NewRequest(http.MethodPost, httpapi.BasePath+"/jobs", strings.NewReader(oversized))
	req.Header.Set("Content-Type", "application/json")

	rec := do(srv, req)

	// Refused on the announced length, before a byte of the body is read.
	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)
	decodeProblem(t, rec)
}

func TestCreateRejectsAnUnannouncedBodyOverTheLimitWith413(t *testing.T) {
	svc := &fakeService{createResult: service.CreateResult{Job: queuedJob()}}
	cfg := testConfig()
	srv := newTestServer(t, cfg, svc)

	body, contentType := multipartBody(t,
		part{field: "file", filename: "big.png", contentType: "image/png",
			content: "\x89PNG\r\n\x1a\n" + strings.Repeat("x", int(cfg.Limits.MaxUploadBytes))},
	)
	req := httptest.NewRequest(http.MethodPost, httpapi.BasePath+"/jobs", body)
	req.Header.Set("Content-Type", contentType)
	// A chunked upload announces no length: the limit has to hold while the
	// body streams.
	req.ContentLength = -1

	rec := do(srv, req)

	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)
	decodeProblem(t, rec)
}

func TestCreateRejectsAnUnsupportedContentTypeWith415(t *testing.T) {
	svc := &fakeService{createResult: service.CreateResult{Job: queuedJob()}}
	srv := newTestServer(t, testConfig(), svc)

	req := httptest.NewRequest(http.MethodPost, httpapi.BasePath+"/jobs", strings.NewReader("<payload/>"))
	req.Header.Set("Content-Type", "application/xml")

	rec := do(srv, req)

	require.Equal(t, http.StatusUnsupportedMediaType, rec.Code)
	problem := decodeProblem(t, rec)
	assert.Contains(t, problem.Type, dto.ProblemUnsupportedType)
}

func TestCreateReportsAMediaTypeMismatchWith422(t *testing.T) {
	svc := &fakeService{createErr: fmt.Errorf("declared image/png, got application/pdf: %w", domain.ErrMediaTypeMismatch)}
	srv := newTestServer(t, testConfig(), svc)

	body, contentType := multipartBody(t,
		part{field: "file", filename: "photo.png", contentType: "image/png", content: "%PDF-1.7"},
	)
	req := httptest.NewRequest(http.MethodPost, httpapi.BasePath+"/jobs", body)
	req.Header.Set("Content-Type", contentType)

	rec := do(srv, req)

	// A mismatch is not a 415: the type is supported, the claim about it is
	// what is wrong.
	require.Equal(t, http.StatusUnprocessableEntity, rec.Code)
	problem := decodeProblem(t, rec)
	assert.Contains(t, problem.Type, dto.ProblemUnprocessable)
}

func TestCreateRejectsMalformedJSONWith400(t *testing.T) {
	svc := &fakeService{createResult: service.CreateResult{Job: queuedJob()}}
	srv := newTestServer(t, testConfig(), svc)

	req := httptest.NewRequest(http.MethodPost, httpapi.BasePath+"/jobs", strings.NewReader(`{"text":`))
	req.Header.Set("Content-Type", "application/json")

	rec := do(srv, req)

	require.Equal(t, http.StatusBadRequest, rec.Code)
	problem := decodeProblem(t, rec)
	assert.Contains(t, problem.Type, dto.ProblemValidation)
	assert.Equal(t, httpapi.BasePath+"/jobs", problem.Instance)
}

func TestCreateAnswers503WhenTheJobCannotBeEnqueued(t *testing.T) {
	svc := &fakeService{createErr: fmt.Errorf("%w: broker down", service.ErrNotEnqueued)}
	srv := newTestServer(t, testConfig(), svc)

	req := httptest.NewRequest(http.MethodPost, httpapi.BasePath+"/jobs", strings.NewReader(`{"text":"hello"}`))
	req.Header.Set("Content-Type", "application/json")

	rec := do(srv, req)

	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
	decodeProblem(t, rec)
}

func TestCreateHidesInternalDetailsBehindA500(t *testing.T) {
	svc := &fakeService{createErr: errors.New("dial tcp 10.0.0.5:5432: connection refused")}
	srv := newTestServer(t, testConfig(), svc)

	req := httptest.NewRequest(http.MethodPost, httpapi.BasePath+"/jobs", strings.NewReader(`{"text":"hello"}`))
	req.Header.Set("Content-Type", "application/json")

	rec := do(srv, req)

	require.Equal(t, http.StatusInternalServerError, rec.Code)
	problem := decodeProblem(t, rec)
	// An infrastructure address must never travel to a client.
	assert.NotContains(t, problem.Detail, "10.0.0.5")
	assert.Contains(t, problem.Detail, "trace id")
}

// --- GET /jobs/{id} --------------------------------------------------------

func TestGetJobReturnsTheFullRepresentation(t *testing.T) {
	finished := time.Now().UTC()
	job := domain.Job{
		ID: uuid.New(), Type: domain.PayloadTypeImage, Status: domain.StatusSucceeded, Attempts: 1,
		ObjectKey: strPtr("payloads/2026/08/13/x.png"), OriginalFilename: strPtr("photo.png"),
		ContentType: strPtr("image/png"), SizeBytes: int64Ptr(2048), ChecksumSHA256: strPtr("abc"),
		Result: json.RawMessage(`{"labels":["cat"]}`), FinishedAt: &finished,
	}
	svc := &fakeService{job: job}
	srv := newTestServer(t, testConfig(), svc)

	rec := do(srv, httptest.NewRequest(http.MethodGet, httpapi.BasePath+"/jobs/"+job.ID.String(), nil))

	require.Equal(t, http.StatusOK, rec.Code)

	var body dto.JobResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	assert.Equal(t, job.ID, body.ID)
	assert.Equal(t, "succeeded", body.Status)
	require.NotNil(t, body.File)
	assert.Equal(t, "photo.png", body.File.OriginalFilename)
	assert.JSONEq(t, `{"labels":["cat"]}`, string(body.Result))
	assert.Equal(t, body.Links.Self+"/download", body.Links.Download)
	// A finished job has nothing more to poll for.
	assert.Empty(t, rec.Header().Get("Retry-After"))
}

func TestGetJobTellsAPollerWhenToComeBack(t *testing.T) {
	job := queuedJob()
	svc := &fakeService{job: job}
	srv := newTestServer(t, testConfig(), svc)

	rec := do(srv, httptest.NewRequest(http.MethodGet, httpapi.BasePath+"/jobs/"+job.ID.String(), nil))

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "2", rec.Header().Get("Retry-After"))

	var body dto.JobResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	// An unfinished job has no result and no file link.
	assert.Nil(t, body.File)
	assert.Equal(t, "null", string(body.Result))
	assert.Empty(t, body.Links.Download)
}

func TestGetJobReportsAFailureReason(t *testing.T) {
	job := queuedJob()
	job.Status = domain.StatusDeadLetter
	job.LastError = strPtr("processing backend unavailable")
	svc := &fakeService{job: job}
	srv := newTestServer(t, testConfig(), svc)

	rec := do(srv, httptest.NewRequest(http.MethodGet, httpapi.BasePath+"/jobs/"+job.ID.String(), nil))

	require.Equal(t, http.StatusOK, rec.Code)
	var body dto.JobResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.NotNil(t, body.Error)
	assert.Equal(t, "processing backend unavailable", *body.Error)
}

func TestGetJobAnswers404ForAnUnknownID(t *testing.T) {
	svc := &fakeService{getErr: domain.ErrNotFound}
	srv := newTestServer(t, testConfig(), svc)

	rec := do(srv, httptest.NewRequest(http.MethodGet, httpapi.BasePath+"/jobs/"+uuid.NewString(), nil))

	require.Equal(t, http.StatusNotFound, rec.Code)
	problem := decodeProblem(t, rec)
	assert.Contains(t, problem.Type, dto.ProblemNotFound)
}

func TestGetJobAnswers400ForAMalformedID(t *testing.T) {
	svc := &fakeService{}
	srv := newTestServer(t, testConfig(), svc)

	rec := do(srv, httptest.NewRequest(http.MethodGet, httpapi.BasePath+"/jobs/not-a-uuid", nil))

	require.Equal(t, http.StatusBadRequest, rec.Code)
	decodeProblem(t, rec)
}

// --- GET /jobs -------------------------------------------------------------

func TestListPassesFiltersAndReturnsACursor(t *testing.T) {
	first, second := queuedJob(), queuedJob()
	cursor := domain.Cursor{CreatedAt: second.CreatedAt, ID: second.ID}
	svc := &fakeService{jobs: []domain.Job{first, second}, cursor: &cursor}
	srv := newTestServer(t, testConfig(), svc)

	url := httpapi.BasePath + "/jobs?status=queued&type=text&limit=2"
	rec := do(srv, httptest.NewRequest(http.MethodGet, url, nil))

	require.Equal(t, http.StatusOK, rec.Code)

	var body dto.JobListResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	assert.Len(t, body.Items, 2)
	require.NotNil(t, body.NextCursor)

	require.NotNil(t, svc.filter.Status)
	assert.Equal(t, domain.StatusQueued, *svc.filter.Status)
	require.NotNil(t, svc.filter.Type)
	assert.Equal(t, domain.PayloadTypeText, *svc.filter.Type)
	assert.Equal(t, 2, svc.filter.Limit)

	// The cursor round-trips: feeding it back seeks past the last row.
	next := httptest.NewRequest(http.MethodGet, httpapi.BasePath+"/jobs?cursor="+*body.NextCursor, nil)
	require.Equal(t, http.StatusOK, do(srv, next).Code)
	require.NotNil(t, svc.filter.After)
	assert.Equal(t, second.ID, svc.filter.After.ID)
	assert.WithinDuration(t, second.CreatedAt, svc.filter.After.CreatedAt, time.Microsecond)
}

func TestListRejectsBadQueryParameters(t *testing.T) {
	svc := &fakeService{}
	srv := newTestServer(t, testConfig(), svc)

	cases := map[string]string{
		"unknown status":   "?status=pending",
		"unknown type":     "?type=audio",
		"limit not an int": "?limit=many",
		"limit is zero":    "?limit=0",
		"malformed cursor": "?cursor=not*a*cursor",
	}

	for name, query := range cases {
		t.Run(name, func(t *testing.T) {
			rec := do(srv, httptest.NewRequest(http.MethodGet, httpapi.BasePath+"/jobs"+query, nil))

			require.Equal(t, http.StatusBadRequest, rec.Code)
			decodeProblem(t, rec)
		})
	}
}

func TestListReturnsAnEmptyArrayRatherThanNull(t *testing.T) {
	svc := &fakeService{}
	srv := newTestServer(t, testConfig(), svc)

	rec := do(srv, httptest.NewRequest(http.MethodGet, httpapi.BasePath+"/jobs", nil))

	require.Equal(t, http.StatusOK, rec.Code)
	assert.JSONEq(t, `{"items":[],"next_cursor":null}`, rec.Body.String())
}

// --- download and retry ----------------------------------------------------

func TestDownloadRedirectsToThePresignedURL(t *testing.T) {
	presigned := "https://minio.example/payloads/x.png?X-Amz-Signature=abc"
	svc := &fakeService{url: presigned}
	srv := newTestServer(t, testConfig(), svc)

	rec := do(srv, httptest.NewRequest(http.MethodGet, httpapi.BasePath+"/jobs/"+uuid.NewString()+"/download", nil))

	require.Equal(t, http.StatusFound, rec.Code)
	assert.Equal(t, presigned, rec.Header().Get("Location"))
}

func TestDownloadAnswers404WhenTheJobHasNoFile(t *testing.T) {
	svc := &fakeService{urlErr: domain.ErrNotFound}
	srv := newTestServer(t, testConfig(), svc)

	rec := do(srv, httptest.NewRequest(http.MethodGet, httpapi.BasePath+"/jobs/"+uuid.NewString()+"/download", nil))

	require.Equal(t, http.StatusNotFound, rec.Code)
	decodeProblem(t, rec)
}

func TestRetryAnswers202(t *testing.T) {
	svc := &fakeService{retryJob: queuedJob()}
	srv := newTestServer(t, testConfig(), svc)

	rec := do(srv, httptest.NewRequest(http.MethodPost, httpapi.BasePath+"/jobs/"+uuid.NewString()+"/retry", nil))

	require.Equal(t, http.StatusAccepted, rec.Code)
	assert.Equal(t, 1, svc.retryCall)
}

func TestRetryAnswers409ForAJobThatCannotBeRevived(t *testing.T) {
	svc := &fakeService{retryErr: domain.ErrInvalidTransition}
	srv := newTestServer(t, testConfig(), svc)

	rec := do(srv, httptest.NewRequest(http.MethodPost, httpapi.BasePath+"/jobs/"+uuid.NewString()+"/retry", nil))

	require.Equal(t, http.StatusConflict, rec.Code)
	problem := decodeProblem(t, rec)
	assert.Contains(t, problem.Type, dto.ProblemConflict)
}

// --- rate limiting ---------------------------------------------------------

func TestCreateIsThrottledWith429(t *testing.T) {
	cfg := testConfig()
	cfg.RateLimit = config.RateLimitConfig{RPS: 100, Burst: 100, CreateRPS: 1, CreateBurst: 1, IdleTTL: time.Minute}
	svc := &fakeService{createResult: service.CreateResult{Job: queuedJob()}}
	srv := newTestServer(t, cfg, svc)

	newRequest := func() *http.Request {
		req := httptest.NewRequest(http.MethodPost, httpapi.BasePath+"/jobs", strings.NewReader(`{"text":"hi"}`))
		req.Header.Set("Content-Type", "application/json")
		return req
	}

	require.Equal(t, http.StatusAccepted, do(srv, newRequest()).Code)

	rec := do(srv, newRequest())
	require.Equal(t, http.StatusTooManyRequests, rec.Code)

	problem := decodeProblem(t, rec)
	assert.Contains(t, problem.Type, dto.ProblemRateLimited)
	assert.NotEmpty(t, rec.Header().Get("Retry-After"))
	assert.Equal(t, "1", rec.Header().Get("X-RateLimit-Limit"))
	assert.Equal(t, "0", rec.Header().Get("X-RateLimit-Remaining"))
}

func TestReadsAreNotThrottledByTheCreateBucket(t *testing.T) {
	cfg := testConfig()
	cfg.RateLimit = config.RateLimitConfig{RPS: 100, Burst: 100, CreateRPS: 1, CreateBurst: 1, IdleTTL: time.Minute}
	job := queuedJob()
	svc := &fakeService{job: job, createResult: service.CreateResult{Job: job}}
	srv := newTestServer(t, cfg, svc)

	// The stricter bucket guards POST only; polling must stay possible.
	for i := 0; i < 5; i++ {
		rec := do(srv, httptest.NewRequest(http.MethodGet, httpapi.BasePath+"/jobs/"+job.ID.String(), nil))
		require.Equal(t, http.StatusOK, rec.Code)
	}
}

func TestProbesAreNotRateLimited(t *testing.T) {
	cfg := testConfig()
	cfg.RateLimit = config.RateLimitConfig{RPS: 1, Burst: 1, CreateRPS: 1, CreateBurst: 1, IdleTTL: time.Minute}
	srv := newTestServer(t, cfg, &fakeService{})

	// A liveness probe firing every few seconds must never be throttled by
	// client traffic.
	for i := 0; i < 5; i++ {
		require.Equal(t, http.StatusOK, do(srv, httptest.NewRequest(http.MethodGet, "/healthz", nil)).Code)
	}
}

// --- probes and metrics ----------------------------------------------------

func TestReadyzReportsEachDependency(t *testing.T) {
	srv := newTestServer(t, testConfig(), &fakeService{},
		handler.Probe{Name: "postgres", Check: func(context.Context) error { return nil }},
		handler.Probe{Name: "objectstore", Check: func(context.Context) error { return errors.New("bucket unreachable") }},
	)

	rec := do(srv, httptest.NewRequest(http.MethodGet, "/readyz", nil))

	require.Equal(t, http.StatusServiceUnavailable, rec.Code)

	var body struct {
		Status string `json:"status"`
		Checks map[string]struct {
			Status string `json:"status"`
			Error  string `json:"error"`
		} `json:"checks"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	assert.Equal(t, "error", body.Status)
	assert.Equal(t, "ok", body.Checks["postgres"].Status)
	assert.Contains(t, body.Checks["objectstore"].Error, "bucket unreachable")
}

func TestReadyzFailsWhileDraining(t *testing.T) {
	cfg := testConfig()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	health := handler.NewHealth(cfg.HTTP.ReadyzTimeout,
		handler.Probe{Name: "postgres", Check: func(context.Context) error { return nil }})

	telemetry, metrics := testTelemetry(t)
	router, err := httpapi.NewRouter(httpapi.Deps{
		Config:    cfg,
		Logger:    logger,
		Metrics:   metrics,
		Telemetry: telemetry,
		Jobs:      handler.NewJobs(&fakeService{}, httpapi.BasePath, cfg.HTTP, cfg.Limits, logger),
		Health:    health,
	})
	require.NoError(t, err)

	require.Equal(t, http.StatusOK, do(router, httptest.NewRequest(http.MethodGet, "/readyz", nil)).Code)

	// From SIGTERM on, readiness fails while the server keeps serving, so the
	// load balancer stops routing here first.
	health.StartDraining()
	rec := do(router, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
	assert.Contains(t, rec.Body.String(), "shutting_down")

	// Liveness is unaffected: the process is healthy, it is just leaving.
	assert.Equal(t, http.StatusOK, do(router, httptest.NewRequest(http.MethodGet, "/healthz", nil)).Code)
}

func TestMetricsExposeTheRequestCounters(t *testing.T) {
	job := queuedJob()
	srv := newTestServer(t, testConfig(), &fakeService{job: job})

	do(srv, httptest.NewRequest(http.MethodGet, httpapi.BasePath+"/jobs/"+job.ID.String(), nil))

	rec := do(srv, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	require.Equal(t, http.StatusOK, rec.Code)
	body := rec.Body.String()
	assert.Contains(t, body, "http_requests_total")
	assert.Contains(t, body, "http_request_duration_seconds")
	// The route label is the template, never the concrete id — one series per
	// endpoint, not one per job.
	assert.Contains(t, body, `route="/api/v1/jobs/:id"`)
	assert.NotContains(t, body, job.ID.String())
}

// --- envelope --------------------------------------------------------------

func TestErrorsCarryTheTraceID(t *testing.T) {
	svc := &fakeService{getErr: domain.ErrNotFound}
	srv := newTestServer(t, testConfig(), svc)

	rec := do(srv, httptest.NewRequest(http.MethodGet, httpapi.BasePath+"/jobs/"+uuid.NewString(), nil))

	require.Equal(t, http.StatusNotFound, rec.Code)
	problem := decodeProblem(t, rec)

	// Both places, and the same value: this is how a client's report is
	// matched to a trace in Jaeger (invariant 5).
	assert.NotEmpty(t, problem.TraceID)
	assert.Equal(t, problem.TraceID, rec.Header().Get(dto.TraceIDHeader))
}

func TestPanicBecomesA500AndTheServerKeepsServing(t *testing.T) {
	job := queuedJob()
	svc := &fakeService{job: job, getPanic: true}
	srv := newTestServer(t, testConfig(), svc)

	rec := do(srv, httptest.NewRequest(http.MethodGet, httpapi.BasePath+"/jobs/"+job.ID.String(), nil))

	require.Equal(t, http.StatusInternalServerError, rec.Code)
	problem := decodeProblem(t, rec)
	// The panic message is internal detail; the client gets a trace id to
	// quote instead.
	assert.NotContains(t, problem.Detail, "exploded")
	assert.NotEmpty(t, problem.TraceID)

	// One request's panic must not take the process, or the router, down.
	svc.getPanic = false
	assert.Equal(t, http.StatusOK,
		do(srv, httptest.NewRequest(http.MethodGet, httpapi.BasePath+"/jobs/"+job.ID.String(), nil)).Code)
}

func TestEveryResponseCarriesARequestID(t *testing.T) {
	srv := newTestServer(t, testConfig(), &fakeService{job: queuedJob()})

	rec := do(srv, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	assert.NotEmpty(t, rec.Header().Get("X-Request-Id"))

	// A client-supplied id is echoed rather than replaced.
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	req.Header.Set("X-Request-Id", "from-the-client")
	assert.Equal(t, "from-the-client", do(srv, req).Header().Get("X-Request-Id"))
}

func TestUnknownRouteAndMethodAreProblemDocuments(t *testing.T) {
	srv := newTestServer(t, testConfig(), &fakeService{})

	rec := do(srv, httptest.NewRequest(http.MethodGet, "/api/v1/nothing", nil))
	require.Equal(t, http.StatusNotFound, rec.Code)
	decodeProblem(t, rec)

	rec = do(srv, httptest.NewRequest(http.MethodDelete, httpapi.BasePath+"/jobs", nil))
	require.Equal(t, http.StatusMethodNotAllowed, rec.Code)
	decodeProblem(t, rec)
}

func TestCORSIsDeniedByDefaultAndAllowedWhenConfigured(t *testing.T) {
	svc := &fakeService{job: queuedJob()}

	denied := newTestServer(t, testConfig(), svc)
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	req.Header.Set("Origin", "https://app.example.com")
	assert.Empty(t, do(denied, req).Header().Get("Access-Control-Allow-Origin"),
		"no origin is configured, so the browser must get no permission")

	cfg := testConfig()
	cfg.CORS.AllowedOrigins = []string{"https://app.example.com"}
	allowed := newTestServer(t, cfg, svc)

	req = httptest.NewRequest(http.MethodGet, "/healthz", nil)
	req.Header.Set("Origin", "https://app.example.com")
	rec := do(allowed, req)
	assert.Equal(t, "https://app.example.com", rec.Header().Get("Access-Control-Allow-Origin"))
	assert.Contains(t, rec.Header().Get("Vary"), "Origin")

	// A preflight is answered without reaching a handler.
	preflight := httptest.NewRequest(http.MethodOptions, httpapi.BasePath+"/jobs", nil)
	preflight.Header.Set("Origin", "https://app.example.com")
	preflight.Header.Set("Access-Control-Request-Method", http.MethodPost)
	rec = do(allowed, preflight)
	assert.Equal(t, http.StatusNoContent, rec.Code)
	assert.Contains(t, rec.Header().Get("Access-Control-Allow-Methods"), http.MethodPost)

	// An unlisted origin gets nothing.
	other := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	other.Header.Set("Origin", "https://evil.example.com")
	assert.Empty(t, do(allowed, other).Header().Get("Access-Control-Allow-Origin"))
}

func strPtr(s string) *string { return &s }

func int64Ptr(v int64) *int64 { return &v }
