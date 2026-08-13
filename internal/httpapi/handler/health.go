package handler

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
)

// Probe is one dependency the readiness check verifies.
type Probe struct {
	Name  string
	Check func(ctx context.Context) error
}

// checkResult is one dependency's verdict in the readiness response.
type checkResult struct {
	Status     string `json:"status"`
	Error      string `json:"error,omitempty"`
	DurationMs int64  `json:"duration_ms"`
}

// Statuses reported by the probes.
const (
	statusOK           = "ok"
	statusError        = "error"
	statusShuttingDown = "shutting_down"
)

// Health serves the liveness and readiness probes (SYSTEM_DESIGN.md 9.6).
//
// Liveness never touches a dependency: a database outage must not make
// Kubernetes restart a perfectly healthy pod. Readiness checks all of them in
// parallel under one deadline, and reports each by name so an operator can
// see which one is down without reading the logs.
type Health struct {
	probes  []Probe
	timeout time.Duration

	// draining flips on SIGTERM. From then on readiness fails while the
	// server keeps serving, which is what takes the pod out of the load
	// balancer before it stops accepting connections (SYSTEM_DESIGN.md 10.5).
	draining atomic.Bool
}

// NewHealth builds the health handler over the given dependency probes.
func NewHealth(timeout time.Duration, probes ...Probe) *Health {
	return &Health{probes: probes, timeout: timeout}
}

// StartDraining makes readiness report 503 from now on.
func (h *Health) StartDraining() { h.draining.Store(true) }

// Healthz answers as long as the process is alive.
func (h *Health) Healthz(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": statusOK})
}

// Readyz reports whether the service can take traffic.
func (h *Health) Readyz(c *gin.Context) {
	if h.draining.Load() {
		c.JSON(http.StatusServiceUnavailable, gin.H{"status": statusShuttingDown})
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), h.timeout)
	defer cancel()

	results := make([]checkResult, len(h.probes))
	var wg sync.WaitGroup
	for i, probe := range h.probes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			start := time.Now()
			err := probe.Check(ctx)
			result := checkResult{Status: statusOK, DurationMs: time.Since(start).Milliseconds()}
			if err != nil {
				result.Status = statusError
				result.Error = err.Error()
			}
			results[i] = result
		}()
	}
	wg.Wait()

	checks := make(map[string]checkResult, len(h.probes))
	status := http.StatusOK
	overall := statusOK
	for i, probe := range h.probes {
		checks[probe.Name] = results[i]
		if results[i].Status != statusOK {
			status = http.StatusServiceUnavailable
			overall = statusError
		}
	}

	c.JSON(status, gin.H{"status": overall, "checks": checks})
}
