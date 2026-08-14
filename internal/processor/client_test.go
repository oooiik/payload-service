package processor

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/domain"
)

// newTestClient builds a client pointed at srv with the deterministic mock
// settings: no scenario is ever injected unless a test asks for one.
func newTestClient(t *testing.T, baseURL string, tweak func(*config.ProcessorConfig)) *Client {
	t.Helper()

	cfg := config.ProcessorConfig{
		BaseURL:             baseURL,
		Timeout:             2 * time.Second,
		MaxResponseBytes:    1024,
		MaxIdleConnsPerHost: 4,
	}
	if tweak != nil {
		tweak(&cfg)
	}

	client, err := New(cfg, slog.New(slog.DiscardHandler), nil)
	require.NoError(t, err)
	return client
}

func textRequest() ProcessRequest {
	text := "привет"
	return ProcessRequest{
		JobID: uuid.MustParse("018f4a2e-0000-7000-8000-000000000001"),
		Type:  domain.PayloadTypeText,
		Text:  &text,
	}
}

func TestProcessSendsTheContractOfSection81(t *testing.T) {
	t.Parallel()

	var (
		gotPath   string
		gotMethod string
		gotType   string
		gotBody   map[string]any
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotMethod, gotType = r.URL.Path, r.Method, r.Header.Get("Content-Type")
		require.NoError(t, json.NewDecoder(r.Body).Decode(&gotBody))

		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"sentiment":"neutral","tokens":42,"language":"ru"}`)
	}))
	defer srv.Close()

	key := "payloads/2026/08/14/some.jpg"
	size := int64(204800)
	contentType := "image/jpeg"
	url := "http://minio:9000/" + key + "?X-Amz-Signature=abc"

	req := ProcessRequest{
		JobID:       uuid.MustParse("018f4a2e-0000-7000-8000-000000000002"),
		Type:        domain.PayloadTypeImage,
		ContentType: &contentType,
		SizeBytes:   &size,
		DownloadURL: &url,
	}

	got, err := newTestClient(t, srv.URL, nil).Process(context.Background(), req)
	require.NoError(t, err)

	assert.Equal(t, "/process", gotPath)
	assert.Equal(t, http.MethodPost, gotMethod)
	assert.Equal(t, "application/json", gotType)

	assert.Equal(t, req.JobID.String(), gotBody["job_id"])
	assert.Equal(t, "image", gotBody["type"])
	assert.Equal(t, contentType, gotBody["content_type"])
	assert.InDelta(t, float64(size), gotBody["size_bytes"], 0)
	assert.Equal(t, url, gotBody["download_url"])
	// Absent fields travel as null rather than being omitted: the contract of
	// section 8.1 shows "text": null for a file payload.
	assert.Contains(t, gotBody, "text")
	assert.Nil(t, gotBody["text"])

	assert.Equal(t, http.StatusOK, got.StatusCode)
	assert.JSONEq(t, `{"sentiment":"neutral","tokens":42,"language":"ru"}`, string(got.Result))
}

func TestProcessClassifiesStatusCodes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		status int
		body   string
		want   error
	}{
		{name: "the fail scenario is retryable", status: 503, body: `{"error":"processing backend unavailable"}`, want: domain.ErrRetryable},
		{name: "429 is retryable", status: 429, body: `{"error":"slow down"}`, want: domain.ErrRetryable},
		{name: "the reject scenario is not", status: 422, body: `{"error":"unsupported payload"}`, want: domain.ErrNonRetryable},
		{name: "400 is not", status: 400, body: `{"error":"bad request"}`, want: domain.ErrNonRetryable},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tt.status)
				_, _ = io.WriteString(w, tt.body)
			}))
			defer srv.Close()

			_, err := newTestClient(t, srv.URL, nil).Process(context.Background(), textRequest())
			require.Error(t, err)
			assert.ErrorIs(t, err, tt.want)
			assert.Contains(t, err.Error(), tt.body)
		})
	}
}

func TestProcessRejectsABodyItCannotStore(t *testing.T) {
	t.Parallel()

	t.Run("not json", func(t *testing.T) {
		t.Parallel()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "definitely not json")
		}))
		defer srv.Close()

		_, err := newTestClient(t, srv.URL, nil).Process(context.Background(), textRequest())
		require.Error(t, err)
		// The column is jsonb: a body that is not JSON can never be stored,
		// however many times it is fetched again.
		assert.ErrorIs(t, err, domain.ErrNonRetryable)
	})

	t.Run("over the size limit", func(t *testing.T) {
		t.Parallel()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"padding":"`+strings.Repeat("x", 2048)+`"}`)
		}))
		defer srv.Close()

		client := newTestClient(t, srv.URL, func(cfg *config.ProcessorConfig) {
			cfg.MaxResponseBytes = 512
		})

		_, err := client.Process(context.Background(), textRequest())
		require.Error(t, err)
		assert.ErrorIs(t, err, domain.ErrNonRetryable)
		assert.Contains(t, err.Error(), "PROCESSOR_MAX_RESPONSE_BYTES")
	})

	t.Run("exactly at the limit is still a result", func(t *testing.T) {
		t.Parallel()

		body := `{"a":"` + strings.Repeat("x", 100) + `"}`

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, body)
		}))
		defer srv.Close()

		client := newTestClient(t, srv.URL, func(cfg *config.ProcessorConfig) {
			cfg.MaxResponseBytes = int64(len(body))
		})

		got, err := client.Process(context.Background(), textRequest())
		require.NoError(t, err)
		assert.JSONEq(t, body, string(got.Result))
	})
}

func TestProcessTimesOutAsRetryable(t *testing.T) {
	t.Parallel()

	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		<-release
		w.WriteHeader(http.StatusOK)
	}))
	defer func() {
		close(release)
		srv.Close()
	}()

	// This is the timeout scenario in miniature: the mock answers later than
	// PROCESSOR_TIMEOUT allows.
	client := newTestClient(t, srv.URL, func(cfg *config.ProcessorConfig) {
		cfg.Timeout = 50 * time.Millisecond
	})

	_, err := client.Process(context.Background(), textRequest())
	require.Error(t, err)
	assert.ErrorIs(t, err, domain.ErrRetryable)
	assert.NotErrorIs(t, err, domain.ErrNonRetryable)
}

func TestProcessTreatsAnUnreachableServiceAsRetryable(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	addr := srv.URL
	srv.Close() // nothing listens there any more

	_, err := newTestClient(t, addr, nil).Process(context.Background(), textRequest())
	require.Error(t, err)
	assert.ErrorIs(t, err, domain.ErrRetryable)
}

func TestProcessInjectsTheScenarioHeader(t *testing.T) {
	t.Parallel()

	t.Run("only when a rate asks for it", func(t *testing.T) {
		t.Parallel()

		var seen []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			seen = append(seen, r.Header.Get(ScenarioHeader))
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{}`)
		}))
		defer srv.Close()

		client := newTestClient(t, srv.URL, nil)
		for range 20 {
			_, err := client.Process(context.Background(), textRequest())
			require.NoError(t, err)
		}

		// All rates zero: the mock is never asked to misbehave, which is what
		// makes an e2e run reproducible.
		for _, header := range seen {
			assert.Empty(t, header)
		}
	})

	t.Run("with a rate of one every request carries it", func(t *testing.T) {
		t.Parallel()

		var seen string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			seen = r.Header.Get(ScenarioHeader)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `{"error":"processing backend unavailable"}`)
		}))
		defer srv.Close()

		client := newTestClient(t, srv.URL, func(cfg *config.ProcessorConfig) {
			cfg.FailureRate = 1
		})

		_, err := client.Process(context.Background(), textRequest())
		require.Error(t, err)
		assert.Equal(t, ScenarioFail.String(), seen)
	})
}

// The trace must not break at the last hop either: the call to the processing
// service belongs to the same trace as the HTTP request that created the job.
func TestProcessPropagatesTheTraceContext(t *testing.T) {
	// No t.Parallel: this test installs global OpenTelemetry state.
	previousPropagator := otel.GetTextMapPropagator()
	previousProvider := otel.GetTracerProvider()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample())))
	t.Cleanup(func() {
		otel.SetTextMapPropagator(previousPropagator)
		otel.SetTracerProvider(previousProvider)
	})

	var traceparent string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		traceparent = r.Header.Get("traceparent")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{}`)
	}))
	defer srv.Close()

	ctx, span := otel.Tracer("test").Start(context.Background(), "job.process")
	defer span.End()

	_, err := newTestClient(t, srv.URL, nil).Process(ctx, textRequest())
	require.NoError(t, err)

	require.NotEmpty(t, traceparent)
	assert.Contains(t, traceparent, span.SpanContext().TraceID().String())
}

func TestNewRejectsAnUnusableBaseURL(t *testing.T) {
	t.Parallel()

	_, err := New(config.ProcessorConfig{BaseURL: "://nope"}, slog.New(slog.DiscardHandler), nil)
	require.Error(t, err)
}
