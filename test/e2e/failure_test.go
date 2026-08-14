//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Scenarios 6 and 7 of SYSTEM_DESIGN.md 12: what the worker does when the
// processing service refuses to cooperate.
//
// Both need the mock to fail on purpose, and the failure rates are worker
// configuration rather than request data — so each test recreates the worker
// with the rate it needs and restores the contour afterwards
// (docs/adr/0022).

// Names of the streams and the dead-letter subject, as configured in .env.
const (
	dlqStream  = "PAYLOADS_DLQ"
	dlqSubject = "payloads.dlq"
	// maxDeliver mirrors NATS_MAX_DELIVER: the number of attempts a job gets
	// before it is dead-lettered.
	maxDeliver = 5
)

// withWorkerEnv recreates the worker with extra environment variables and puts
// the contour back the way it was when the test ends.
func withWorkerEnv(ctx context.Context, t *testing.T, env map[string]string) {
	t.Helper()

	require.NoError(t, testStack.recreateWorker(ctx, env), "recreate the worker with %v", env)
	t.Cleanup(func() {
		// t.Context() is already cancelled by the time cleanups run, and the
		// contour has to be restored regardless — WithoutCancel keeps the
		// values and drops the cancellation.
		restore, cancel := context.WithTimeout(context.WithoutCancel(ctx), readyTimeout)
		defer cancel()
		if err := testStack.recreateWorker(restore, nil); err != nil {
			t.Errorf("restore the worker: %v", err)
		}
	})
}

// TestScenario06ExhaustedRetriesLandInDeadLetter covers scenario 6: with the
// processor failing every call, a job burns exactly NATS_MAX_DELIVER attempts,
// ends as dead_letter and shows up in PAYLOADS_DLQ.
func TestScenario06ExhaustedRetriesLandInDeadLetter(t *testing.T) {
	ctx := t.Context()
	withWorkerEnv(ctx, t, map[string]string{"E2E_MOCK_FAILURE_RATE": "1.0"})

	client := newAPIClient(testStack.apiURL)

	resp := client.createText(ctx, t, "e2e: задача, обречённая на dead-letter")
	require.Equalf(t, 202, resp.status, "body: %s", resp.body)
	var accepted job
	resp.decode(t, &accepted)

	// The contour's backoff is 2s+3s+5s+8s between the five attempts
	// (docs/adr/0022), so three minutes is slack, not a guess.
	finished := client.waitForStatus(ctx, t, accepted.ID, 3*time.Minute, statusDeadLetter)

	assert.Equal(t, maxDeliver, finished.Attempts,
		"a dead-lettered job must have used up exactly NATS_MAX_DELIVER attempts")
	require.NotNil(t, finished.Error, "a dead-lettered job must record why it got there")
	assert.NotEmpty(t, *finished.Error)

	// The stream entry is the second half of the scenario: the job row says
	// dead_letter, PAYLOADS_DLQ holds the evidence an operator replays from.
	msg := waitForDeadLetter(ctx, t, accepted.ID, time.Minute)
	assert.Equal(t, maxDeliver, msg.Attempts)
	assert.NotEmpty(t, msg.Reason)
	assert.NotEmpty(t, msg.TraceID, "the dead letter carries the trace of the attempt that gave up")
}

// TestScenario07RejectedPayloadFailsWithoutRetry covers scenario 7: a 422 from
// the processor is non-retryable, so the job fails on its first attempt.
func TestScenario07RejectedPayloadFailsWithoutRetry(t *testing.T) {
	ctx := t.Context()
	withWorkerEnv(ctx, t, map[string]string{"E2E_MOCK_REJECT_RATE": "1.0"})

	client := newAPIClient(testStack.apiURL)

	resp := client.createText(ctx, t, "e2e: payload, который процессор отвергает")
	require.Equalf(t, 202, resp.status, "body: %s", resp.body)
	var accepted job
	resp.decode(t, &accepted)

	finished := client.waitForStatus(ctx, t, accepted.ID, time.Minute, statusFailed)

	assert.Equal(t, 1, finished.Attempts, "a 4xx from the processor must not be retried")
	require.NotNil(t, finished.Error)
	assert.Contains(t, *finished.Error, "422", "the reason must name the status the processor answered")

	// Nothing was retried, so nothing was dead-lettered either.
	assert.False(t, deadLetterExists(ctx, t, accepted.ID),
		"a non-retryable failure must not reach the dead-letter stream")
}

// dlqMessage is the dead-letter document as the worker publishes it.
type dlqMessage struct {
	Job struct {
		JobID string `json:"job_id"`
		Type  string `json:"type"`
	} `json:"job"`
	Reason   string    `json:"reason"`
	Attempts int       `json:"attempts"`
	FailedAt time.Time `json:"failed_at"`
	TraceID  string    `json:"trace_id"`
}

// waitForDeadLetter polls PAYLOADS_DLQ until it holds a message for the job.
func waitForDeadLetter(ctx context.Context, t *testing.T, jobID string, timeout time.Duration) dlqMessage {
	t.Helper()

	var found dlqMessage
	require.Eventuallyf(t, func() bool {
		msg, ok := lastDeadLetter(ctx, t)
		if !ok || msg.Job.JobID != jobID {
			return false
		}
		found = msg
		return true
	}, timeout, 500*time.Millisecond, "no dead letter for job %s appeared in %s", jobID, dlqStream)

	return found
}

// deadLetterExists reports whether the dead-letter stream currently holds a
// message for the job.
func deadLetterExists(ctx context.Context, t *testing.T, jobID string) bool {
	t.Helper()

	msg, ok := lastDeadLetter(ctx, t)
	return ok && msg.Job.JobID == jobID
}

// lastDeadLetter reads the newest message of the dead-letter stream. The
// stream is empty for most of a run, which is not an error.
func lastDeadLetter(ctx context.Context, t *testing.T) (dlqMessage, bool) {
	t.Helper()

	conn, err := nats.Connect(testStack.natsURL, nats.Timeout(5*time.Second))
	require.NoError(t, err)
	defer conn.Close()

	js, err := jetstream.New(conn)
	require.NoError(t, err)

	stream, err := js.Stream(ctx, dlqStream)
	require.NoError(t, err)

	raw, err := stream.GetLastMsgForSubject(ctx, dlqSubject)
	if err != nil {
		return dlqMessage{}, false
	}

	var msg dlqMessage
	require.NoErrorf(t, json.Unmarshal(raw.Data, &msg), "dead letter body: %s", raw.Data)
	return msg, true
}
