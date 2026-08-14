//go:build integration

package nats_test

import (
	"context"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/domain"
	"github.com/oooiik/payload-service/internal/queue"
	queuenats "github.com/oooiik/payload-service/internal/queue/nats"
	"github.com/oooiik/payload-service/internal/testsupport"
)

// testURL points at the broker shared by every test in this package.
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

// baseConfig mirrors the production defaults of SYSTEM_DESIGN.md 7.1, with the
// timings scaled down so a test finishes in seconds.
func baseConfig(t *testing.T) config.NATSConfig {
	t.Helper()

	n := streamSeq.Add(1)
	return config.NATSConfig{
		URL:            testURL,
		Stream:         fmt.Sprintf("PAYLOADS_%d", n),
		DLQStream:      fmt.Sprintf("PAYLOADS_DLQ_%d", n),
		Consumer:       fmt.Sprintf("worker-durable-%d", n),
		SubjectPrefix:  fmt.Sprintf("payloads%d", n),
		AckWait:        10 * time.Second,
		MaxDeliver:     5,
		StreamReplicas: 1,
		StreamMaxAge:   time.Hour,
		DLQMaxAge:      2 * time.Hour,
		DedupWindow:    2 * time.Minute,
		MaxAckPending:  256,
		// The backoff table is left empty on purpose: JetStream derives
		// ack_wait from its first entry, so a test that needs a slow handler
		// and one that needs fast redelivery cannot share it. Tests that care
		// about backoff set their own.
		Backoff:           nil,
		HeartbeatInterval: 200 * time.Millisecond,
		ConnectTimeout:    10 * time.Second,
		ReconnectWait:     time.Second,
	}
}

func testWorkerConfig() config.WorkerConfig {
	return config.WorkerConfig{Concurrency: 4, FetchBatch: 8, HTTPPort: 8081}
}

// discardLogger keeps the test output readable; the code under test logs a
// great deal on purpose.
func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// connect opens a connection with the streams already declared.
func connect(t *testing.T, cfg config.NATSConfig) *queuenats.Conn {
	t.Helper()

	conn, err := queuenats.Connect(t.Context(), cfg, "payload-test", discardLogger())
	require.NoError(t, err)
	t.Cleanup(conn.Close)

	require.NoError(t, conn.EnsureStreams(t.Context()))
	return conn
}

// inspect opens a second, independent JetStream handle for assertions about
// server-side state — what the broker stored, not what the client believes.
func inspect(t *testing.T) jetstream.JetStream {
	t.Helper()

	nc, err := natsgo.Connect(testURL)
	require.NoError(t, err)
	t.Cleanup(nc.Close)

	js, err := jetstream.New(nc)
	require.NoError(t, err)
	return js
}

func textJob(t *testing.T) queue.JobMessage {
	t.Helper()

	text := "полезная нагрузка"
	return queue.JobMessage{
		JobID:      uuid.New(),
		Type:       domain.PayloadTypeText,
		Text:       &text,
		EnqueuedAt: time.Now().UTC().Truncate(time.Millisecond),
	}
}

// start binds a consumer and begins consuming, stopping it when the test ends.
func start(t *testing.T, conn *queuenats.Conn, h queuenats.Handler) *queuenats.Consumer {
	t.Helper()

	consumer, err := queuenats.NewConsumer(t.Context(), conn, testWorkerConfig())
	require.NoError(t, err)
	require.NoError(t, consumer.Start(t.Context(), h))

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 10*time.Second)
		defer cancel()
		_ = consumer.Stop(ctx)
	})
	return consumer
}

// Both services declare the topology at startup, so declaring it twice — and
// against an existing stream — has to be a no-op.
func TestEnsureStreamsIsIdempotent(t *testing.T) {
	cfg := baseConfig(t)
	conn := connect(t, cfg)

	require.NoError(t, conn.EnsureStreams(t.Context()))
	require.NoError(t, conn.EnsureStreams(t.Context()))

	js := inspect(t)

	work, err := js.Stream(t.Context(), cfg.Stream)
	require.NoError(t, err)
	info, err := work.Info(t.Context())
	require.NoError(t, err)

	assert.Equal(t, jetstream.WorkQueuePolicy, info.Config.Retention)
	assert.Equal(t, jetstream.FileStorage, info.Config.Storage)
	assert.Equal(t, []string{cfg.SubjectPrefix + ".process.*"}, info.Config.Subjects)
	assert.Equal(t, cfg.StreamMaxAge, info.Config.MaxAge)
	assert.Equal(t, cfg.DedupWindow, info.Config.Duplicates)
	assert.Equal(t, cfg.StreamReplicas, info.Config.Replicas)

	dlq, err := js.Stream(t.Context(), cfg.DLQStream)
	require.NoError(t, err)
	dlqInfo, err := dlq.Info(t.Context())
	require.NoError(t, err)

	assert.Equal(t, jetstream.LimitsPolicy, dlqInfo.Config.Retention)
	assert.Equal(t, []string{cfg.SubjectPrefix + ".dlq"}, dlqInfo.Config.Subjects)
	assert.Equal(t, cfg.DLQMaxAge, dlqInfo.Config.MaxAge)

	assert.NoError(t, conn.Ping(t.Context()))
}

// The durable has to reach the broker with the parameters of section 7.1 —
// they are what bounds redelivery and in-flight work across every replica.
func TestConsumerIsDeclaredWithConfiguredLimits(t *testing.T) {
	cfg := baseConfig(t)
	cfg.Backoff = []time.Duration{100 * time.Millisecond, 200 * time.Millisecond}
	conn := connect(t, cfg)

	_, err := queuenats.NewConsumer(t.Context(), conn, testWorkerConfig())
	require.NoError(t, err)

	js := inspect(t)
	stream, err := js.Stream(t.Context(), cfg.Stream)
	require.NoError(t, err)
	consumer, err := stream.Consumer(t.Context(), cfg.Consumer)
	require.NoError(t, err)
	info, err := consumer.Info(t.Context())
	require.NoError(t, err)

	assert.Equal(t, jetstream.AckExplicitPolicy, info.Config.AckPolicy)
	assert.Equal(t, cfg.MaxDeliver, info.Config.MaxDeliver)
	assert.Equal(t, cfg.MaxAckPending, info.Config.MaxAckPending)
	assert.Equal(t, cfg.Backoff, info.Config.BackOff)
	assert.Equal(t, cfg.SubjectPrefix+".process.*", info.Config.FilterSubject)

	// A backoff table makes the server derive ack_wait from its first entry.
	// The worker's heartbeat is what keeps a long job alive, so record the
	// effective value rather than the requested one — a future change to
	// either has to face this expectation.
	assert.Equal(t, cfg.Backoff[0], info.Config.AckWait,
		"jetstream overrides ack_wait with the first backoff entry")
}

func TestPublishAndConsume(t *testing.T) {
	cfg := baseConfig(t)
	conn := connect(t, cfg)

	received := make(chan *queuenats.Delivery, 1)
	start(t, conn, func(_ context.Context, d *queuenats.Delivery) {
		require.NoError(t, d.Ack())
		received <- d
	})

	job := textJob(t)
	require.NoError(t, queuenats.NewPublisher(conn).Publish(t.Context(), job))

	select {
	case d := <-received:
		assert.Equal(t, job.JobID, d.Job.JobID)
		assert.Equal(t, job.Type, d.Job.Type)
		require.NotNil(t, d.Job.Text)
		assert.Equal(t, *job.Text, *d.Job.Text)
		assert.Equal(t, 1, d.Attempt)
		assert.False(t, d.IsLastAttempt())
	case <-time.After(10 * time.Second):
		t.Fatal("message was not delivered")
	}

	// WorkQueue retention: an acknowledged message leaves the stream.
	js := inspect(t)
	stream, err := js.Stream(t.Context(), cfg.Stream)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		info, infoErr := stream.Info(t.Context())
		return infoErr == nil && info.State.Msgs == 0
	}, 5*time.Second, 50*time.Millisecond, "acked message should leave a work queue stream")
}

// The criterion of phase 3: a trace started in the API must be the same trace
// in the worker, carried across the broker by the message headers.
func TestTraceContextSurvivesTheQueue(t *testing.T) {
	cfg := baseConfig(t)
	conn := connect(t, cfg)

	traceID, err := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	require.NoError(t, err)
	spanID, err := trace.SpanIDFromHex("00f067aa0ba902b7")
	require.NoError(t, err)

	publishCtx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	}))

	consumed := make(chan trace.SpanContext, 1)
	start(t, conn, func(ctx context.Context, d *queuenats.Delivery) {
		require.NoError(t, d.Ack())
		consumed <- trace.SpanContextFromContext(ctx)
	})

	require.NoError(t, queuenats.NewPublisher(conn).Publish(publishCtx, textJob(t)))

	select {
	case sc := <-consumed:
		require.True(t, sc.IsValid(), "worker must see a valid span context")
		assert.Equal(t, traceID, sc.TraceID(), "trace must not break between api and worker")
		assert.Equal(t, spanID, sc.SpanID(), "the publishing span must be the parent")
		assert.True(t, sc.IsSampled())
		assert.True(t, sc.IsRemote())
	case <-time.After(10 * time.Second):
		t.Fatal("message was not delivered")
	}
}

func TestNakRedeliversAfterDelay(t *testing.T) {
	cfg := baseConfig(t)
	cfg.Backoff = []time.Duration{100 * time.Millisecond, 200 * time.Millisecond}
	conn := connect(t, cfg)

	var attempts []int
	var mu sync.Mutex
	done := make(chan struct{})

	start(t, conn, func(_ context.Context, d *queuenats.Delivery) {
		mu.Lock()
		attempts = append(attempts, d.Attempt)
		count := len(attempts)
		mu.Unlock()

		if count == 1 {
			assert.Equal(t, cfg.Backoff[0], d.Backoff(), "first redelivery uses the first backoff entry")
			require.NoError(t, d.NakWithBackoff())
			return
		}
		require.NoError(t, d.Ack())
		close(done)
	})

	require.NoError(t, queuenats.NewPublisher(conn).Publish(t.Context(), textJob(t)))

	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("message was not redelivered after nak")
	}

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, attempts, 2)
	assert.Equal(t, []int{1, 2}, attempts, "the broker counts the deliveries, not the message")
}

// A non-retryable failure must not come back, whatever max_deliver says.
func TestTermStopsRedelivery(t *testing.T) {
	cfg := baseConfig(t)
	conn := connect(t, cfg)

	var deliveries atomic.Int32
	start(t, conn, func(_ context.Context, d *queuenats.Delivery) {
		deliveries.Add(1)
		require.NoError(t, d.Term("unsupported payload"))
	})

	require.NoError(t, queuenats.NewPublisher(conn).Publish(t.Context(), textJob(t)))

	require.Eventually(t, func() bool { return deliveries.Load() == 1 },
		10*time.Second, 50*time.Millisecond, "message should be delivered once")

	// Long enough to cover several backoff intervals and the ack wait.
	require.Never(t, func() bool { return deliveries.Load() > 1 },
		3*time.Second, 100*time.Millisecond, "terminated message must not be redelivered")
}

// Deduplication is what makes an at-least-once publish safe: the same job
// published twice is one message.
func TestDuplicatePublishIsSuppressed(t *testing.T) {
	cfg := baseConfig(t)
	conn := connect(t, cfg)
	publisher := queuenats.NewPublisher(conn)

	job := textJob(t)
	require.NoError(t, publisher.Publish(t.Context(), job))
	require.NoError(t, publisher.Publish(t.Context(), job))

	js := inspect(t)
	stream, err := js.Stream(t.Context(), cfg.Stream)
	require.NoError(t, err)

	info, err := stream.Info(t.Context())
	require.NoError(t, err)
	assert.Equal(t, uint64(1), info.State.Msgs, "the second publish must be deduplicated")

	// A manual retry of the same job is different work and has to get
	// through the same dedup window — that is what the attempt suffix buys.
	retry := job
	retry.Attempt = 1
	require.NoError(t, publisher.Publish(t.Context(), retry))

	info, err = stream.Info(t.Context())
	require.NoError(t, err)
	assert.Equal(t, uint64(2), info.State.Msgs, "a retry must not be swallowed as a duplicate")
}

// Video outlives ack_wait, so the heartbeat is the only thing standing between
// a long job and a second worker starting it in parallel.
func TestHeartbeatPreventsRedeliveryOfLongJob(t *testing.T) {
	cfg := baseConfig(t)
	cfg.AckWait = time.Second
	cfg.HeartbeatInterval = 200 * time.Millisecond

	conn := connect(t, cfg)

	var deliveries atomic.Int32
	release := make(chan struct{})

	start(t, conn, func(ctx context.Context, d *queuenats.Delivery) {
		deliveries.Add(1)
		stop := d.Heartbeat(ctx)
		defer stop()

		<-release
		require.NoError(t, d.Ack())
	})

	require.NoError(t, queuenats.NewPublisher(conn).Publish(t.Context(), textJob(t)))

	require.Eventually(t, func() bool { return deliveries.Load() == 1 },
		10*time.Second, 50*time.Millisecond, "message should be delivered")

	// Three times ack_wait: without the heartbeat the broker would have
	// redelivered the message twice over by now.
	require.Never(t, func() bool { return deliveries.Load() > 1 },
		3*time.Second, 100*time.Millisecond, "heartbeat must hold the delivery")

	close(release)
}

func TestPublishDLQ(t *testing.T) {
	cfg := baseConfig(t)
	conn := connect(t, cfg)

	job := textJob(t)
	traceID, err := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	require.NoError(t, err)
	spanID, err := trace.SpanIDFromHex("00f067aa0ba902b7")
	require.NoError(t, err)
	ctx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled,
	}))

	dead := queue.DLQMessage{
		Job:      job,
		Reason:   "processing backend unavailable",
		Attempts: cfg.MaxDeliver,
		FailedAt: time.Now().UTC(),
	}
	require.NoError(t, queuenats.NewPublisher(conn).PublishDLQ(ctx, dead))

	js := inspect(t)
	stream, err := js.Stream(t.Context(), cfg.DLQStream)
	require.NoError(t, err)

	raw, err := stream.GetLastMsgForSubject(t.Context(), cfg.SubjectPrefix+".dlq")
	require.NoError(t, err)

	var stored queue.DLQMessage
	require.NoError(t, queue.Unmarshal(raw.Data, &stored))

	assert.Equal(t, job.JobID, stored.Job.JobID)
	assert.Equal(t, dead.Reason, stored.Reason)
	assert.Equal(t, cfg.MaxDeliver, stored.Attempts)
	assert.Equal(t, traceID.String(), stored.TraceID, "a dead letter must lead back to its trace")
	assert.NotEmpty(t, raw.Header.Get("traceparent"))
	assert.Equal(t, job.JobID.String(), raw.Header.Get("X-Job-Id"))

	// Dead letters are evidence: unlike work, they stay after being read.
	info, err := stream.Info(t.Context())
	require.NoError(t, err)
	assert.Equal(t, uint64(1), info.State.Msgs)
}

// A message that cannot be decoded can never succeed, so the consumer drops it
// itself instead of handing the worker something it cannot act on.
func TestUndecodableMessageIsTerminatedWithoutReachingTheHandler(t *testing.T) {
	cfg := baseConfig(t)
	conn := connect(t, cfg)

	var handled atomic.Int32
	start(t, conn, func(_ context.Context, d *queuenats.Delivery) {
		handled.Add(1)
		require.NoError(t, d.Ack())
	})

	js := inspect(t)
	_, err := js.Publish(t.Context(), cfg.SubjectPrefix+".process.text", []byte("{not json"))
	require.NoError(t, err)

	stream, err := js.Stream(t.Context(), cfg.Stream)
	require.NoError(t, err)

	// Terminating removes the message from a work queue stream, which is the
	// observable proof it will not come back.
	require.Eventually(t, func() bool {
		info, infoErr := stream.Info(t.Context())
		return infoErr == nil && info.State.Msgs == 0
	}, 10*time.Second, 100*time.Millisecond, "undecodable message should be terminated")

	assert.Zero(t, handled.Load(), "the handler must not see an undecodable message")
}

// A message that decodes but carries nothing to work on is equally hopeless.
func TestInvalidMessageIsTerminatedWithoutReachingTheHandler(t *testing.T) {
	cfg := baseConfig(t)
	conn := connect(t, cfg)

	var handled atomic.Int32
	start(t, conn, func(_ context.Context, d *queuenats.Delivery) {
		handled.Add(1)
		require.NoError(t, d.Ack())
	})

	// Neither text nor object key: nothing a worker could process.
	body, err := queue.Marshal(queue.JobMessage{
		JobID:      uuid.New(),
		Type:       domain.PayloadTypeText,
		EnqueuedAt: time.Now().UTC(),
	})
	require.NoError(t, err)

	js := inspect(t)
	_, err = js.Publish(t.Context(), cfg.SubjectPrefix+".process.text", body)
	require.NoError(t, err)

	stream, err := js.Stream(t.Context(), cfg.Stream)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		info, infoErr := stream.Info(t.Context())
		return infoErr == nil && info.State.Msgs == 0
	}, 10*time.Second, 100*time.Millisecond, "invalid message should be terminated")

	assert.Zero(t, handled.Load())
}

// WORKER_CONCURRENCY is the promise that one replica will not run more jobs at
// once than it was configured for.
func TestConcurrencyIsBounded(t *testing.T) {
	cfg := baseConfig(t)
	// The handlers here are held on purpose; a short ack window would have
	// the broker redeliver them mid-test and count deliveries, not work.
	cfg.AckWait = 30 * time.Second
	conn := connect(t, cfg)

	worker := testWorkerConfig()
	const total = 24

	var inflight, peak atomic.Int32
	var processed atomic.Int32
	release := make(chan struct{})

	consumer, err := queuenats.NewConsumer(t.Context(), conn, worker)
	require.NoError(t, err)
	require.NoError(t, consumer.Start(t.Context(), func(_ context.Context, d *queuenats.Delivery) {
		current := inflight.Add(1)
		for {
			old := peak.Load()
			if current <= old || peak.CompareAndSwap(old, current) {
				break
			}
		}
		<-release
		inflight.Add(-1)
		require.NoError(t, d.Ack())
		processed.Add(1)
	}))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 10*time.Second)
		defer cancel()
		_ = consumer.Stop(ctx)
	})

	publisher := queuenats.NewPublisher(conn)
	for range total {
		require.NoError(t, publisher.Publish(t.Context(), textJob(t)))
	}

	// Let the consumer saturate before releasing anything.
	require.Eventually(t, func() bool { return inflight.Load() == int32(worker.Concurrency) },
		10*time.Second, 20*time.Millisecond, "consumer should fill its concurrency budget")
	require.Never(t, func() bool { return inflight.Load() > int32(worker.Concurrency) },
		time.Second, 20*time.Millisecond, "concurrency must stay within WORKER_CONCURRENCY")

	close(release)

	require.Eventually(t, func() bool { return processed.Load() == total },
		20*time.Second, 50*time.Millisecond, "every message should be processed")
	assert.Equal(t, int32(worker.Concurrency), peak.Load())
}

// Graceful shutdown is what keeps a rolling update from losing work: Stop must
// wait for what is already being processed and must not cancel it.
func TestStopWaitsForInflightMessages(t *testing.T) {
	cfg := baseConfig(t)
	conn := connect(t, cfg)

	started := make(chan struct{})
	var acked atomic.Bool
	var ctxCancelled atomic.Bool

	consumer, err := queuenats.NewConsumer(t.Context(), conn, testWorkerConfig())
	require.NoError(t, err)
	require.NoError(t, consumer.Start(t.Context(), func(ctx context.Context, d *queuenats.Delivery) {
		close(started)
		// Long enough that Stop is certainly waiting on this handler.
		timer := time.NewTimer(500 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			ctxCancelled.Store(true)
		}
		require.NoError(t, d.Ack())
		acked.Store(true)
	}))

	require.NoError(t, queuenats.NewPublisher(conn).Publish(t.Context(), textJob(t)))

	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("handler did not start")
	}

	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 10*time.Second)
	defer cancel()
	require.NoError(t, consumer.Stop(ctx))

	assert.True(t, acked.Load(), "Stop must return only after in-flight work finished")
	assert.False(t, ctxCancelled.Load(), "shutdown must not cancel a job already being processed")

	// Stopping twice is what a shutdown path does when it also runs on error.
	assert.NoError(t, consumer.Stop(ctx))
}

// When the deadline passes, Stop gives up honestly: it says so, and the
// unfinished message stays unacknowledged for another worker to pick up.
func TestStopReportsUnfinishedWorkOnDeadline(t *testing.T) {
	cfg := baseConfig(t)
	conn := connect(t, cfg)

	started := make(chan struct{})
	release := make(chan struct{})
	defer close(release)

	consumer, err := queuenats.NewConsumer(t.Context(), conn, testWorkerConfig())
	require.NoError(t, err)
	require.NoError(t, consumer.Start(t.Context(), func(_ context.Context, _ *queuenats.Delivery) {
		close(started)
		<-release
	}))

	require.NoError(t, queuenats.NewPublisher(conn).Publish(t.Context(), textJob(t)))

	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("handler did not start")
	}

	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 300*time.Millisecond)
	defer cancel()

	err = consumer.Stop(ctx)
	require.Error(t, err)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestPublishRejectsInvalidMessage(t *testing.T) {
	conn := connect(t, baseConfig(t))

	err := queuenats.NewPublisher(conn).Publish(t.Context(), queue.JobMessage{})
	require.Error(t, err)
	assert.ErrorIs(t, err, domain.ErrValidation)
}

// Publishing into a stream that does not exist is a topology error: retrying
// it forever would only hide the misconfiguration.
func TestPublishToMissingStreamIsNonRetryable(t *testing.T) {
	cfg := baseConfig(t)
	conn, err := queuenats.Connect(t.Context(), cfg, "payload-test", discardLogger())
	require.NoError(t, err)
	t.Cleanup(conn.Close)

	err = queuenats.NewPublisher(conn).Publish(t.Context(), textJob(t))
	require.Error(t, err)
	assert.ErrorIs(t, err, domain.ErrNonRetryable)
	assert.True(t, strings.Contains(err.Error(), "publish job"), "error should name the operation")
}

func TestPendingReportsBacklog(t *testing.T) {
	cfg := baseConfig(t)
	conn := connect(t, cfg)

	consumer, err := queuenats.NewConsumer(t.Context(), conn, testWorkerConfig())
	require.NoError(t, err)

	publisher := queuenats.NewPublisher(conn)
	for range 3 {
		require.NoError(t, publisher.Publish(t.Context(), textJob(t)))
	}

	require.Eventually(t, func() bool {
		depth, pendErr := consumer.Pending(t.Context())
		return pendErr == nil && depth.Pending == 3
	}, 10*time.Second, 50*time.Millisecond, "pending should count the undelivered backlog")

	// The gauge is labelled by stream and consumer, so the depth carries both
	// rather than a bare number.
	depth, err := consumer.Pending(t.Context())
	require.NoError(t, err)
	require.Equal(t, cfg.Stream, depth.Stream)
	require.Equal(t, cfg.Consumer, depth.Consumer)
}
