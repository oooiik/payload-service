//go:build integration

package worker_test

import (
	"context"
	"fmt"
	"log"
	"os"
	"sync/atomic"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/domain"
	"github.com/oooiik/payload-service/internal/processor/processortest"
	"github.com/oooiik/payload-service/internal/queue"
	queuenats "github.com/oooiik/payload-service/internal/queue/nats"
	"github.com/oooiik/payload-service/internal/testsupport"
	"github.com/oooiik/payload-service/internal/worker"
)

// These tests cover the one thing the unit tests cannot: the seam between the
// handler and the broker. What the handler decides is asserted above against a
// fake Delivery — here the same decisions travel through the real adapter to a
// real JetStream server, so an Ack wired to a Nak, or a Term that never
// reaches the stream, is caught before the e2e phase (docs/adr/0015).

// testURL points at the broker shared by every test in this file.
var testURL string

// streamSeq keeps each test in its own stream, consumer and subject space, so
// the tests neither see each other's messages nor have to run serially.
var streamSeq atomic.Int64

func TestMain(m *testing.M) {
	ctx := context.Background()

	url, stop, err := testsupport.StartNATS(ctx)
	if err != nil {
		log.Fatalf("start nats: %v", err)
	}
	testURL = url

	code := m.Run()

	stop()
	os.Exit(code)
}

// queueConfig mirrors SYSTEM_DESIGN.md 7.1 with the timings scaled down.
// maxDeliver is a parameter because it decides whether the first delivery is
// also the last one.
func queueConfig(maxDeliver int) config.NATSConfig {
	n := streamSeq.Add(1)
	return config.NATSConfig{
		URL:            testURL,
		Stream:         fmt.Sprintf("PAYLOADS_%d", n),
		DLQStream:      fmt.Sprintf("PAYLOADS_DLQ_%d", n),
		Consumer:       fmt.Sprintf("worker-durable-%d", n),
		SubjectPrefix:  fmt.Sprintf("payloads%d", n),
		AckWait:        5 * time.Second,
		MaxDeliver:     maxDeliver,
		StreamReplicas: 1,
		StreamMaxAge:   time.Hour,
		DLQMaxAge:      2 * time.Hour,
		DedupWindow:    time.Minute,
		MaxAckPending:  256,
		// No backoff table: it would replace ack_wait on the server, and these
		// tests want a redelivery window measured in seconds, not the
		// production five minutes.
		Backoff:           nil,
		HeartbeatInterval: 200 * time.Millisecond,
		ConnectTimeout:    10 * time.Second,
		ReconnectWait:     time.Second,
	}
}

// connectQueue opens a connection with both streams declared.
func connectQueue(t *testing.T, cfg config.NATSConfig) *queuenats.Conn {
	t.Helper()

	conn, err := queuenats.Connect(t.Context(), cfg, "payload-worker-test", discardLogger())
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	require.NoError(t, conn.EnsureStreams(t.Context()))

	return conn
}

// startWorker binds a real durable consumer to the handler under test.
func startWorker(t *testing.T, conn *queuenats.Conn, h *worker.Handler) {
	t.Helper()

	consumer, err := queuenats.NewConsumer(t.Context(), conn, config.WorkerConfig{
		Concurrency: 2, FetchBatch: 8, HTTPPort: 8081, DrainTimeout: 10 * time.Second,
	})
	require.NoError(t, err)
	require.NoError(t, consumer.Start(t.Context(), h.HandlerFunc()))

	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = consumer.Stop(stopCtx)
	})
}

// inspect opens an independent handle for assertions about what the broker
// stored, rather than about what the client believes.
func inspect(t *testing.T) jetstream.JetStream {
	t.Helper()

	nc, err := natsgo.Connect(testURL)
	require.NoError(t, err)
	t.Cleanup(nc.Close)

	js, err := jetstream.New(nc)
	require.NoError(t, err)
	return js
}

// streamIsEmpty reports whether the work stream holds no messages. Under
// WorkQueue retention that is exactly what an acknowledgement does, so it is
// how these tests tell a settled message from one awaiting redelivery.
func streamIsEmpty(t *testing.T, js jetstream.JetStream, stream string) bool {
	t.Helper()

	s, err := js.Stream(t.Context(), stream)
	require.NoError(t, err)
	info, err := s.Info(t.Context())
	require.NoError(t, err)
	return info.State.Msgs == 0
}

func TestWorkerProcessesAPublishedMessage(t *testing.T) {
	cfg := queueConfig(5)
	job := textJob(domain.StatusQueued)
	h := newHarness(job, processortest.NewSucceeding(`{"summary":"ok"}`))

	conn := connectQueue(t, cfg)
	startWorker(t, conn, h.h)

	require.NoError(t, queuenats.NewPublisher(conn).Publish(t.Context(), deliveryFor(job, 1, false).Message()))

	require.Eventually(t, func() bool {
		return len(h.repo.movedTo()) == 2
	}, 10*time.Second, 50*time.Millisecond, "the job should have been claimed and finished")
	assert.Equal(t, []domain.JobStatus{domain.StatusProcessing, domain.StatusSucceeded}, h.repo.movedTo())

	js := inspect(t)
	require.Eventually(t, func() bool {
		return streamIsEmpty(t, js, cfg.Stream)
	}, 10*time.Second, 50*time.Millisecond, "an acknowledged message must leave the work stream")
}

// With max_deliver of one the first delivery is also the last, so a retryable
// failure goes straight down the dead-letter branch — the same one a job
// reaches after five attempts in production, without waiting out the backoff.
func TestWorkerDeadLettersAnExhaustedMessage(t *testing.T) {
	cfg := queueConfig(1)
	job := textJob(domain.StatusQueued)
	h := newHarness(job, processortest.NewFailing(
		fmt.Errorf("processor: service answered 503: %w", domain.ErrRetryable)))

	conn := connectQueue(t, cfg)
	publisher := queuenats.NewPublisher(conn)

	// The dead letter travels through the real publisher, so this asserts the
	// DLQ payload as the broker stored it.
	handler := worker.NewHandler(h.repo, h.store, h.proc, publisher, discardLogger(), nil)
	startWorker(t, conn, handler)

	require.NoError(t, publisher.Publish(t.Context(), deliveryFor(job, 1, true).Message()))

	js := inspect(t)
	require.Eventually(t, func() bool {
		return streamIsEmpty(t, js, cfg.Stream)
	}, 10*time.Second, 50*time.Millisecond, "a terminated message must leave the work stream")
	assert.Contains(t, h.repo.movedTo(), domain.StatusDeadLetter)

	dlq, err := js.Stream(t.Context(), cfg.DLQStream)
	require.NoError(t, err)
	raw, err := dlq.GetLastMsgForSubject(t.Context(), cfg.SubjectPrefix+".dlq")
	require.NoError(t, err)

	var stored queue.DLQMessage
	require.NoError(t, queue.Unmarshal(raw.Data, &stored))
	assert.Equal(t, job.ID, stored.Job.JobID)
	assert.Equal(t, 1, stored.Attempts)
	assert.Contains(t, stored.Reason, "503")
}
