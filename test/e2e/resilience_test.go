//go:build e2e

package e2e

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Scenario 9 of SYSTEM_DESIGN.md 12: a worker killed in the middle of a job.
//
// This is the at-least-once guarantee and the idempotency rule seen from
// outside. The message was never acknowledged, so JetStream redelivers it once
// the ack window expires; the job is sitting in processing, and the new worker
// is allowed to pick it up again (docs/adr/0015). What the client sees is a
// job that still succeeds.

// TestScenario09KilledWorkerJobIsRedelivered kills the worker mid-job and
// expects the restarted one to finish the same job.
func TestScenario09KilledWorkerJobIsRedelivered(t *testing.T) {
	ctx := t.Context()
	client := newAPIClient(testStack.apiURL)

	// A video payload is the one that takes seconds to process, which is what
	// makes the middle of the job a place a test can aim at.
	resp := client.createFile(ctx, t, fixture(t, "sample.mp4"), "video/mp4")
	require.Equalf(t, 202, resp.status, "body: %s", resp.body)
	var accepted job
	resp.decode(t, &accepted)

	inFlight := client.waitForStatus(ctx, t, accepted.ID, time.Minute, statusProcessing)
	require.Equal(t, 1, inFlight.Attempts)

	require.NoError(t, testStack.killWorker(ctx), "kill the worker")
	require.NoError(t, testStack.startWorker(ctx), "start the worker again")

	finished := client.waitForStatus(ctx, t, accepted.ID, 3*time.Minute, statusSucceeded)

	assert.Greater(t, finished.Attempts, 1,
		"the job must have been attempted again after the worker died")
	assert.NotEmpty(t, resultField(t, finished, "codec"))
}
