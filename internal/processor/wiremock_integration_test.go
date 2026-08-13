//go:build integration

package processor

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/domain"
	"github.com/oooiik/payload-service/internal/testsupport"
)

// wiremockURL is the base URL of the container shared by every test in this
// file. One container per package, started in TestMain.
var wiremockURL string

func TestMain(m *testing.M) {
	ctx := context.Background()

	url, stop, err := testsupport.StartWireMock(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	wiremockURL = url

	code := m.Run()
	stop()
	os.Exit(code)
}

// requestFor builds a request of the given type the way the worker will in
// phase 6: a file payload travels as a presigned URL, a text one as text.
func requestFor(payloadType domain.PayloadType) ProcessRequest {
	req := ProcessRequest{JobID: uuid.New(), Type: payloadType}

	if payloadType == domain.PayloadTypeText {
		text := "мок читает это поле"
		req.Text = &text
		return req
	}

	contentType, size := "application/octet-stream", int64(204800)
	url := "http://minio:9000/payloads/2026/08/14/" + req.JobID.String() + "?X-Amz-Signature=test"
	req.ContentType, req.SizeBytes, req.DownloadURL = &contentType, &size, &url
	return req
}

// The criterion of phase 5: every payload type is matched by its own stub and
// answered with the body of SYSTEM_DESIGN.md 8.2, after a delay.
func TestWireMockAnswersEveryPayloadType(t *testing.T) {
	tests := []struct {
		payloadType domain.PayloadType
		wantFields  []string
		minDelay    time.Duration
	}{
		{payloadType: domain.PayloadTypeText, wantFields: []string{"sentiment", "tokens", "language"}},
		{payloadType: domain.PayloadTypeImage, wantFields: []string{"labels", "width", "height", "confidence"}, minDelay: 100 * time.Millisecond},
		{payloadType: domain.PayloadTypeDocument, wantFields: []string{"pages", "extracted_chars", "language"}, minDelay: 300 * time.Millisecond},
		{payloadType: domain.PayloadTypeVideo, wantFields: []string{"duration_sec", "keyframes", "codec"}, minDelay: 1 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.payloadType.String(), func(t *testing.T) {
			client := newTestClient(t, wiremockURL, func(cfg *config.ProcessorConfig) {
				// The video stub answers around 5.5 s and its tail reaches
				// further, so the client must outlast it.
				cfg.Timeout = 30 * time.Second
			})

			started := time.Now()
			got, err := client.Process(context.Background(), requestFor(tt.payloadType))
			elapsed := time.Since(started)

			require.NoError(t, err)
			assert.Equal(t, 200, got.StatusCode)

			var result map[string]any
			require.NoError(t, json.Unmarshal(got.Result, &result))
			for _, field := range tt.wantFields {
				assert.Contains(t, result, field)
			}

			// The delay bound is deliberately far below the stub's median: the
			// distribution is lognormal, so only a lower bound can be asserted
			// without inviting a flake.
			assert.GreaterOrEqual(t, elapsed, tt.minDelay)
		})
	}
}

// The response-template transformer has to actually run: a stub whose body is
// returned verbatim would answer every request with the same numbers.
func TestWireMockTemplatesTheResponse(t *testing.T) {
	// The text stub is the fastest one, which is what keeps twenty sequential
	// calls a matter of seconds.
	client := newTestClient(t, wiremockURL, nil)

	seen := map[float64]bool{}
	for range 20 {
		got, err := client.Process(context.Background(), requestFor(domain.PayloadTypeText))
		require.NoError(t, err)

		var result struct {
			Tokens float64 `json:"tokens"`
		}
		require.NoError(t, json.Unmarshal(got.Result, &result))
		// An untemplated body would leave "{{randomInt ...}}" in place, which
		// is not valid JSON at all — reaching here already proves it ran.
		assert.Positive(t, result.Tokens)
		seen[result.Tokens] = true
	}

	assert.Greater(t, len(seen), 1, "20 draws from a 380-value range should not all be equal")
}

// Each scenario stub has priority over the payload-type stubs, and the client
// classifies its answer the way the worker's branches expect.
func TestWireMockScenarios(t *testing.T) {
	tests := []struct {
		name    string
		rate    func(*config.ProcessorConfig)
		timeout time.Duration
		wantErr error
		wantMsg string
	}{
		{
			name:    "fail is retryable",
			rate:    func(cfg *config.ProcessorConfig) { cfg.FailureRate = 1 },
			timeout: 5 * time.Second,
			wantErr: domain.ErrRetryable,
			wantMsg: "processing backend unavailable",
		},
		{
			name:    "reject is not",
			rate:    func(cfg *config.ProcessorConfig) { cfg.RejectRate = 1 },
			timeout: 5 * time.Second,
			wantErr: domain.ErrNonRetryable,
			wantMsg: "unsupported payload",
		},
		{
			// The stub holds the answer for 15 s; a client timeout well below
			// that proves the delay is in effect without waiting it out.
			name:    "slow outlasts a short client timeout",
			rate:    func(cfg *config.ProcessorConfig) { cfg.SlowRate = 1 },
			timeout: time.Second,
			wantErr: domain.ErrRetryable,
			wantMsg: "timed out",
		},
		{
			name:    "timeout outlasts it too",
			rate:    func(cfg *config.ProcessorConfig) { cfg.TimeoutRate = 1 },
			timeout: time.Second,
			wantErr: domain.ErrRetryable,
			wantMsg: "timed out",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := newTestClient(t, wiremockURL, func(cfg *config.ProcessorConfig) {
				cfg.Timeout = tt.timeout
				tt.rate(cfg)
			})

			// A text payload would otherwise match its own stub and answer 200:
			// what is asserted here is that the scenario stub wins.
			_, err := client.Process(context.Background(), requestFor(domain.PayloadTypeText))
			require.Error(t, err)
			assert.ErrorIs(t, err, tt.wantErr)
			assert.Contains(t, err.Error(), tt.wantMsg)
		})
	}
}

// With every rate at zero no scenario header is sent and the mock is fully
// deterministic — the property the e2e suite of phase 10 relies on.
func TestWireMockIsDeterministicWithoutScenarios(t *testing.T) {
	client := newTestClient(t, wiremockURL, nil)

	for range 10 {
		got, err := client.Process(context.Background(), requestFor(domain.PayloadTypeText))
		require.NoError(t, err)
		assert.Equal(t, 200, got.StatusCode)
	}
}
