//go:build e2e

package e2e

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Scenario 10 of SYSTEM_DESIGN.md 12: the run must be observable — the
// business counters are on /metrics, and the request is one trace that spans
// both services.

// TestScenario10MetricsAndTraceAreExported drives one job and then looks for
// it in the telemetry.
//
// The trace id is chosen by the test rather than read back from the API: a
// successful response carries no trace header (X-Trace-Id is an error-path
// contract), but the API accepts a W3C traceparent and continues that trace.
// The publisher then carries it into the NATS headers, so finding both
// services under one trace id is exactly the api → worker continuity that
// invariant 4 demands.
func TestScenario10MetricsAndTraceAreExported(t *testing.T) {
	ctx := t.Context()
	client := newAPIClient(testStack.apiURL)

	traceID := randomHex(t, 16)
	spanID := randomHex(t, 8)

	resp := client.createText(ctx, t, "e2e: наблюдаемость", withTraceparent(traceID, spanID))
	require.Equalf(t, http.StatusAccepted, resp.status, "body: %s", resp.body)
	var accepted job
	resp.decode(t, &accepted)

	client.waitForStatus(ctx, t, accepted.ID, time.Minute, statusSucceeded)

	t.Run("business counters are exposed", func(t *testing.T) {
		api := client.get(ctx, t, testStack.apiURL+"/metrics")
		require.Equal(t, http.StatusOK, api.status)
		assert.True(t, hasMetric(api.body, "jobs_created_total"),
			"the api must expose jobs_created_total")

		worker := client.get(ctx, t, testStack.workerURL+"/metrics")
		require.Equal(t, http.StatusOK, worker.status)
		assert.True(t, hasMetric(worker.body, "jobs_completed_total"),
			"the worker must expose jobs_completed_total")
	})

	t.Run("the trace spans both services", func(t *testing.T) {
		services := waitForTrace(ctx, t, client, traceID, time.Minute)
		assert.Contains(t, services, "payload-api")
		assert.Contains(t, services, "payload-worker",
			"the trace context must survive the queue — a worker span under a different trace is a broken trace")
	})
}

// hasMetric reports whether a Prometheus exposition body contains a sample of
// the metric. The name must start a line, so a metric that merely mentions it
// in a comment does not count.
func hasMetric(body []byte, name string) bool {
	for _, line := range strings.Split(string(body), "\n") {
		if strings.HasPrefix(line, name+"{") || strings.HasPrefix(line, name+" ") {
			return true
		}
	}
	return false
}

// jaegerTraceResponse is the part of Jaeger's query API this test reads.
type jaegerTraceResponse struct {
	Data []struct {
		TraceID string `json:"traceID"`
		Spans   []struct {
			OperationName string `json:"operationName"`
		} `json:"spans"`
		Processes map[string]struct {
			ServiceName string `json:"serviceName"`
		} `json:"processes"`
	} `json:"data"`
}

// waitForTrace polls the Jaeger query API until the trace shows up and returns
// the services that contributed spans to it.
//
// Polling is what makes this deterministic: the collector batches spans
// (batch timeout 5s), so the trace appears a few seconds after the job ends.
func waitForTrace(
	ctx context.Context,
	t *testing.T,
	client *apiClient,
	traceID string,
	timeout time.Duration,
) []string {
	t.Helper()

	var services []string
	require.Eventuallyf(t, func() bool {
		resp := client.get(ctx, t, testStack.jaegerURL+"/api/traces/"+traceID)
		if resp.status != http.StatusOK {
			return false
		}

		var decoded jaegerTraceResponse
		if err := json.Unmarshal(resp.body, &decoded); err != nil || len(decoded.Data) == 0 {
			return false
		}

		found := make([]string, 0, len(decoded.Data[0].Processes))
		for _, process := range decoded.Data[0].Processes {
			found = append(found, process.ServiceName)
		}
		// Both services have to be in, and a trace is assembled span by span:
		// keep polling until the worker's half has arrived too.
		if len(decoded.Data[0].Spans) == 0 || !contains(found, "payload-worker") {
			return false
		}

		services = found
		return true
	}, timeout, time.Second, "trace %s never became complete in Jaeger", traceID)

	return services
}

// contains reports whether the slice holds the value.
func contains(values []string, want string) bool {
	for _, v := range values {
		if v == want {
			return true
		}
	}
	return false
}

// randomHex returns n random bytes as a lowercase hex string — the shape both
// halves of a W3C traceparent take.
func randomHex(t *testing.T, n int) string {
	t.Helper()

	buf := make([]byte, n)
	_, err := rand.Read(buf)
	require.NoError(t, err)
	return hex.EncodeToString(buf)
}
