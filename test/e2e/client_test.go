//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The wire types below are declared here rather than imported from
// internal/httpapi/dto on purpose: an e2e test is a client, and a client sees
// only the JSON on the wire. Reusing the server's structs would make a
// renamed field invisible to exactly the test that should catch it.

// jobFile is the file section of a job representation.
type jobFile struct {
	OriginalFilename string `json:"original_filename"`
	ContentType      string `json:"content_type"`
	SizeBytes        int64  `json:"size_bytes"`
	ChecksumSHA256   string `json:"checksum_sha256"`
}

// job is what GET /api/v1/jobs/{id} returns; POST /api/v1/jobs answers with a
// subset of the same field names.
type job struct {
	ID       string          `json:"id"`
	Type     string          `json:"type"`
	Status   string          `json:"status"`
	Attempts int             `json:"attempts"`
	File     *jobFile        `json:"file"`
	Result   json.RawMessage `json:"result"`
	Error    *string         `json:"error"`

	CreatedAt  time.Time  `json:"created_at"`
	StartedAt  *time.Time `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at"`

	Links struct {
		Self     string `json:"self"`
		Download string `json:"download"`
	} `json:"links"`
}

// problem is the RFC 9457 error body every failing request answers with.
type problem struct {
	Type    string `json:"type"`
	Title   string `json:"title"`
	Status  int    `json:"status"`
	Detail  string `json:"detail"`
	TraceID string `json:"trace_id"`
}

// Job statuses as they appear on the wire.
const (
	statusQueued     = "queued"
	statusProcessing = "processing"
	statusSucceeded  = "succeeded"
	statusFailed     = "failed"
	statusDeadLetter = "dead_letter"
)

// apiClient talks to the API of the e2e contour.
type apiClient struct {
	baseURL string
	http    *http.Client
}

// newAPIClient builds a client for the contour's API.
//
// The timeout is generous because one of its requests uploads a file that is
// meant to be rejected mid-stream.
func newAPIClient(baseURL string) *apiClient {
	return &apiClient{
		baseURL: baseURL,
		http:    &http.Client{Timeout: 2 * time.Minute},
	}
}

// requestOption customises a create request.
type requestOption func(*http.Request)

// withHeader sets one request header.
func withHeader(name, value string) requestOption {
	return func(r *http.Request) { r.Header.Set(name, value) }
}

// withIdempotencyKey sets the key the API deduplicates create requests by.
func withIdempotencyKey(key string) requestOption {
	return withHeader("Idempotency-Key", key)
}

// withTraceparent joins the request to a trace the caller already knows the id
// of — that is how the tracing scenario finds its own trace in Jaeger without
// the API having to report the id back.
func withTraceparent(traceID, spanID string) requestOption {
	return withHeader("traceparent", fmt.Sprintf("00-%s-%s-01", traceID, spanID))
}

// response is one HTTP answer, kept whole so a test can assert on the status,
// the headers and the body alike.
type response struct {
	status  int
	headers http.Header
	body    []byte
}

// decode unmarshals the body into v.
func (r response) decode(t *testing.T, v any) {
	t.Helper()
	require.NoErrorf(t, json.Unmarshal(r.body, v), "body: %s", r.body)
}

// problem decodes the body as an RFC 9457 document.
func (r response) problem(t *testing.T) problem {
	t.Helper()
	var p problem
	r.decode(t, &p)
	return p
}

// createText posts a text payload as application/json.
func (c *apiClient) createText(ctx context.Context, t *testing.T, text string, opts ...requestOption) response {
	t.Helper()

	body, err := json.Marshal(map[string]string{"text": text})
	require.NoError(t, err)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/v1/jobs", strings.NewReader(string(body)))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")

	return c.do(t, req, opts...)
}

// createFile posts a fixture as multipart/form-data. A declared content type
// of "" leaves the part without one, which makes the server fall back to the
// magic bytes alone.
func (c *apiClient) createFile(ctx context.Context, t *testing.T, path, declaredType string, opts ...requestOption) response {
	t.Helper()

	file, err := os.Open(path)
	require.NoError(t, err)
	defer func() { _ = file.Close() }()

	return c.createStream(ctx, t, filepath.Base(path), declaredType, file, opts...)
}

// createStream posts an arbitrary reader as the file part of a multipart
// request, streaming it through a pipe: the oversized-payload scenario sends
// more bytes than the test process should ever hold in memory.
func (c *apiClient) createStream(
	ctx context.Context,
	t *testing.T,
	filename, declaredType string,
	content io.Reader,
	opts ...requestOption,
) response {
	t.Helper()

	pr, pw := io.Pipe()
	writer := multipart.NewWriter(pw)

	go func() {
		header := make(textproto.MIMEHeader)
		header.Set("Content-Disposition",
			fmt.Sprintf(`form-data; name="file"; filename=%q`, filename))
		if declaredType != "" {
			header.Set("Content-Type", declaredType)
		}

		part, err := writer.CreatePart(header)
		if err != nil {
			_ = pw.CloseWithError(err)
			return
		}
		if _, err := io.Copy(part, content); err != nil {
			_ = pw.CloseWithError(err)
			return
		}
		if err := writer.Close(); err != nil {
			_ = pw.CloseWithError(err)
			return
		}
		_ = pw.Close()
	}()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/v1/jobs", pr)
	require.NoError(t, err)
	req.Header.Set("Content-Type", writer.FormDataContentType())

	return c.do(t, req, opts...)
}

// getJob fetches one job.
func (c *apiClient) getJob(ctx context.Context, t *testing.T, id string) response {
	t.Helper()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/api/v1/jobs/"+id, nil)
	require.NoError(t, err)
	return c.do(t, req)
}

// get performs a plain GET against an absolute URL of the contour (probes,
// /metrics, Jaeger).
func (c *apiClient) get(ctx context.Context, t *testing.T, url string) response {
	t.Helper()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	require.NoError(t, err)
	return c.do(t, req)
}

// do sends a request and reads the whole answer.
func (c *apiClient) do(t *testing.T, req *http.Request, opts ...requestOption) response {
	t.Helper()

	for _, opt := range opts {
		opt(req)
	}

	resp, err := c.http.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return response{status: resp.StatusCode, headers: resp.Header, body: body}
}

// pollInterval is how often a test asks the API for a job's status. Polling,
// not sleeping, is what keeps these tests deterministic.
const pollInterval = 200 * time.Millisecond

// waitForStatus polls a job until it reaches one of the wanted statuses and
// returns it. Reaching a terminal status that was not asked for fails
// immediately: waiting out the timeout would only hide the reason.
func (c *apiClient) waitForStatus(
	ctx context.Context,
	t *testing.T,
	id string,
	timeout time.Duration,
	wanted ...string,
) job {
	t.Helper()

	want := make(map[string]bool, len(wanted))
	for _, s := range wanted {
		want[s] = true
	}

	var last job
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp := c.getJob(ctx, t, id)
		require.Equalf(t, http.StatusOK, resp.status, "GET job %s: %s", id, resp.body)
		resp.decode(t, &last)

		if want[last.Status] {
			return last
		}
		if isTerminal(last.Status) {
			t.Fatalf("job %s reached %s, wanted one of %v (error: %s)\nworker log:\n%s",
				id, last.Status, wanted, errorText(last), workerTail(ctx))
		}
		time.Sleep(pollInterval)
	}

	t.Fatalf("job %s stayed in %q for %s, wanted one of %v\nworker log:\n%s",
		id, last.Status, timeout, wanted, workerTail(ctx))
	return last
}

// workerTail returns the tail of the worker's log. A wait that times out
// should explain itself rather than report a status and leave the reader to
// go looking for the containers.
func workerTail(ctx context.Context) string {
	return testStack.logs(ctx, "worker", 40)
}

// isTerminal reports whether a status is one the job never leaves on its own.
func isTerminal(status string) bool {
	switch status {
	case statusSucceeded, statusFailed, statusDeadLetter:
		return true
	default:
		return false
	}
}

// errorText renders a job's failure reason for an assertion message.
func errorText(j job) string {
	if j.Error == nil {
		return "<none>"
	}
	return *j.Error
}

// resultField pulls one field out of the processing service's result document.
func resultField(t *testing.T, j job, field string) any {
	t.Helper()

	var result map[string]any
	require.NotEmptyf(t, j.Result, "job %s has no result", j.ID)
	require.NoErrorf(t, json.Unmarshal(j.Result, &result), "result: %s", j.Result)

	value, ok := result[field]
	require.Truef(t, ok, "result of job %s has no field %q: %s", j.ID, field, j.Result)
	return value
}
