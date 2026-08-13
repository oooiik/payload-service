package httpapi_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oooiik/payload-service/internal/httpapi"
	"github.com/oooiik/payload-service/internal/httpapi/handler"
	"github.com/oooiik/payload-service/internal/observability"
)

// newProbeRouter builds the worker's operational listener over the given
// dependency probes.
func newProbeRouter(t *testing.T, probes ...handler.Probe) (http.Handler, *handler.Health) {
	t.Helper()

	cfg := testConfig()
	health := handler.NewHealth(cfg.HTTP.ReadyzTimeout, probes...)

	return httpapi.NewProbeRouter(httpapi.ProbeDeps{
		Config:  cfg,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		Metrics: observability.NewMetrics(),
		Health:  health,
	}), health
}

func TestProbeRouterServesProbesAndMetrics(t *testing.T) {
	router, _ := newProbeRouter(t,
		handler.Probe{Name: "postgres", Check: func(context.Context) error { return nil }},
		handler.Probe{Name: "nats", Check: func(context.Context) error { return nil }},
	)

	assert.Equal(t, http.StatusOK, do(router, httptest.NewRequest(http.MethodGet, "/healthz", nil)).Code)

	ready := do(router, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	assert.Equal(t, http.StatusOK, ready.Code)
	assert.Contains(t, ready.Body.String(), "postgres")

	metrics := do(router, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	assert.Equal(t, http.StatusOK, metrics.Code)
	assert.Contains(t, metrics.Body.String(), "go_goroutines")
}

// The worker carries no business API: its listener is probes and the scrape,
// and nothing else.
func TestProbeRouterServesNothingElse(t *testing.T) {
	router, _ := newProbeRouter(t)

	for _, path := range []string{"/", httpapi.BasePath + "/jobs", "/readyz/extra"} {
		rec := do(router, httptest.NewRequest(http.MethodGet, path, nil))
		assert.Equal(t, http.StatusNotFound, rec.Code, "unexpected route %s", path)
	}
}

func TestProbeRouterReportsAFailingDependency(t *testing.T) {
	router, _ := newProbeRouter(t,
		handler.Probe{Name: "objectstore", Check: func(context.Context) error { return errors.New("i/o timeout") }},
	)

	rec := do(router, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
	assert.Contains(t, rec.Body.String(), "i/o timeout")
}

// A stopping worker fails readiness while it drains, exactly as the API does.
func TestProbeRouterFailsReadinessWhileDraining(t *testing.T) {
	router, health := newProbeRouter(t,
		handler.Probe{Name: "postgres", Check: func(context.Context) error { return nil }},
	)

	health.StartDraining()

	rec := do(router, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
	assert.Contains(t, rec.Body.String(), "shutting_down")

	assert.Equal(t, http.StatusOK, do(router, httptest.NewRequest(http.MethodGet, "/healthz", nil)).Code)
}
