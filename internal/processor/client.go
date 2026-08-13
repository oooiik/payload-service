package processor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/domain"
)

// processPath is the single endpoint of the processing service (section 8.1).
const processPath = "/process"

// Client calls the external processing service over HTTP.
//
// One instance per process, shared by every worker goroutine: the transport's
// connection pool is what keeps a batch of concurrent jobs from opening a
// connection each, and it is only a pool while the client is reused.
type Client struct {
	http     *http.Client
	endpoint string
	maxBody  int64
	scenario *scenarioPicker
	log      *slog.Logger
}

// New builds the client from the configuration. The base URL is validated at
// startup (config.validateURL), so the only way it fails here is a URL that
// parses but cannot carry a path.
func New(cfg config.ProcessorConfig, log *slog.Logger) (*Client, error) {
	endpoint, err := url.JoinPath(cfg.BaseURL, processPath)
	if err != nil {
		return nil, fmt.Errorf("processor: build endpoint from %q: %w", cfg.BaseURL, err)
	}

	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, fmt.Errorf("processor: http.DefaultTransport is %T, not *http.Transport", http.DefaultTransport)
	}
	// Cloning keeps the standard proxy, dial and TLS defaults; only the pool
	// size is ours, because the default of two idle connections per host would
	// have most of WORKER_CONCURRENCY goroutines reconnecting on every job.
	transport := base.Clone()
	transport.MaxIdleConns = cfg.MaxIdleConnsPerHost
	transport.MaxIdleConnsPerHost = cfg.MaxIdleConnsPerHost

	return &Client{
		// otelhttp both times the call as a client span and injects
		// traceparent, which is what continues the trace the API started into
		// the processing service.
		http: &http.Client{
			Transport: otelhttp.NewTransport(transport),
			Timeout:   cfg.Timeout,
		},
		endpoint: endpoint,
		maxBody:  cfg.MaxResponseBytes,
		scenario: newScenarioPicker(cfg, nil),
		log:      log,
	}, nil
}

// Process sends one job to the processing service and returns its result.
//
// Every failure it reports wraps either domain.ErrRetryable or
// domain.ErrNonRetryable, so the worker decides between NAK, dead-letter and
// Term by errors.Is alone and never inspects a status code itself.
func (c *Client) Process(ctx context.Context, req ProcessRequest) (ProcessResult, error) {
	body, err := json.Marshal(req)
	if err != nil {
		// The request is built from our own database row; a payload we cannot
		// even encode will not encode on the next delivery either.
		return ProcessResult{}, fmt.Errorf("processor: encode request for job %s: %w: %w",
			req.JobID, err, domain.ErrNonRetryable)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return ProcessResult{}, fmt.Errorf("processor: build request for job %s: %w: %w",
			req.JobID, err, domain.ErrNonRetryable)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")

	// The mock plays a failure scenario only when asked to. A real processing
	// service ignores the header, so nothing here is conditional on which of
	// the two is behind PROCESSOR_BASE_URL.
	if scenario := c.scenario.pick(); scenario != ScenarioNone {
		httpReq.Header.Set(ScenarioHeader, scenario.String())
		c.log.DebugContext(ctx, "mock scenario injected",
			slog.String("job_id", req.JobID.String()),
			slog.String("scenario", scenario.String()))
	}

	resp, err := c.http.Do(httpReq)
	if err != nil {
		return ProcessResult{}, classifyTransport(ctx, err)
	}
	defer func() {
		// Draining what is left lets the connection go back to the pool
		// instead of being closed after every non-2xx answer.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, c.maxBody))
		_ = resp.Body.Close()
	}()

	payload, err := c.readBody(resp)
	if err != nil {
		return ProcessResult{}, err
	}

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return ProcessResult{}, classifyStatus(resp.StatusCode, payload)
	}

	// The body is stored verbatim in a jsonb column, so anything that is not
	// JSON is corrupt data — non-retryable by the table in section 4.2.
	if !json.Valid(payload) {
		return ProcessResult{}, fmt.Errorf("processor: job %s got a %d answer that is not valid json: %s: %w",
			req.JobID, resp.StatusCode, snippet(payload), domain.ErrNonRetryable)
	}

	return ProcessResult{Result: payload, StatusCode: resp.StatusCode}, nil
}

// readBody reads at most MaxResponseBytes and treats anything longer as a
// failure rather than truncating it: a half-read result is not a result, and
// storing one would put invalid JSON into jobs.result.
func (c *Client) readBody(resp *http.Response) ([]byte, error) {
	payload, err := io.ReadAll(io.LimitReader(resp.Body, c.maxBody+1))
	if err != nil {
		// A body that stops mid-transfer is a broken connection, not a verdict
		// on the payload.
		return nil, fmt.Errorf("processor: read response body: %w: %w", err, domain.ErrRetryable)
	}
	if int64(len(payload)) > c.maxBody {
		return nil, fmt.Errorf("processor: response body exceeds PROCESSOR_MAX_RESPONSE_BYTES (%d): %w",
			c.maxBody, domain.ErrNonRetryable)
	}
	return payload, nil
}
