package nats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/queue"
)

// Handler processes one delivery and is responsible for acknowledging it:
// exactly one of Ack, Nak or Term must be called on every delivery it
// accepts, otherwise the message is redelivered after ack_wait.
//
// The context it receives continues the trace the job was published in and is
// not cancelled by shutdown — the consumer stops fetching new work first and
// only cancels what is still in flight once the shutdown deadline passes.
type Handler func(ctx context.Context, d *Delivery)

// Consumer is the durable pull consumer of the work stream. One instance per
// worker process; every replica binds to the same durable, so the backlog is
// shared and adding replicas adds throughput.
type Consumer struct {
	consumer jetstream.Consumer
	cfg      config.NATSConfig
	worker   config.WorkerConfig
	log      *slog.Logger

	// mu guards the fields below, which only exist between Start and Stop.
	mu         sync.Mutex
	cc         jetstream.ConsumeContext
	cancelMsgs context.CancelFunc
	inflight   sync.WaitGroup
}

// NewConsumer declares the durable consumer of SYSTEM_DESIGN.md 7.1 and binds
// to it. Declaring is idempotent: every worker replica calls it and they all
// end up on the same durable.
func NewConsumer(ctx context.Context, conn *Conn, worker config.WorkerConfig) (*Consumer, error) {
	cfg := conn.cfg

	stream, err := conn.js.Stream(ctx, cfg.Stream)
	if err != nil {
		return nil, fmt.Errorf("queue/nats: open stream %s: %w", cfg.Stream, err)
	}

	consumer, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:       cfg.Consumer,
		Description:   "payload worker",
		FilterSubject: ProcessSubjectFilter(cfg),
		AckPolicy:     jetstream.AckExplicitPolicy,
		// JetStream replaces this with the first BackOff entry whenever the
		// table is non-empty, so the effective ack window is the shorter of
		// the two — see config.NATSConfig.EffectiveAckWait and
		// docs/adr/0011. It is what Delivery.Heartbeat has to outrun.
		AckWait:    cfg.AckWait,
		MaxDeliver: cfg.MaxDeliver,
		// BackOff covers the redeliveries the worker does not ask for — the
		// ones caused by a replica dying mid-job and its ack window expiring.
		// The deliberate ones go through Delivery.NakWithBackoff, which uses
		// the same table.
		BackOff:       cfg.Backoff,
		MaxAckPending: cfg.MaxAckPending,
	})
	if err != nil {
		return nil, fmt.Errorf("queue/nats: ensure consumer %s: %w", cfg.Consumer, err)
	}

	return &Consumer{consumer: consumer, cfg: cfg, worker: worker, log: conn.log}, nil
}

// Start begins consuming. It returns as soon as the subscription is
// established; messages are handed to h from goroutines, at most
// WORKER_CONCURRENCY of them at a time.
//
// The parallelism is bounded here rather than by the fetch size: the library
// keeps a buffer of WORKER_FETCH_BATCH messages ready, and a full semaphore
// stops it from draining that buffer — which is the backpressure that keeps
// max_ack_pending meaningful across replicas.
func (c *Consumer) Start(ctx context.Context, h Handler) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.cc != nil {
		return errors.New("queue/nats: consumer already started")
	}

	// Message contexts outlive the caller's: a SIGTERM must stop the fetch
	// loop, not abort the job a worker is halfway through.
	msgCtx, cancelMsgs := context.WithCancel(context.WithoutCancel(ctx))
	sem := make(chan struct{}, c.worker.Concurrency)

	cc, err := c.consumer.Consume(func(msg jetstream.Msg) {
		sem <- struct{}{}
		c.inflight.Add(1)
		go func() {
			defer func() {
				c.inflight.Done()
				<-sem
			}()
			c.dispatch(msgCtx, msg, h)
		}()
	},
		jetstream.PullMaxMessages(c.worker.FetchBatch),
		jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, err error) {
			c.log.Error("jetstream consume error", slog.Any("error", err))
		}),
	)
	if err != nil {
		cancelMsgs()
		return fmt.Errorf("queue/nats: start consuming %s: %w", c.cfg.Consumer, err)
	}

	c.cc = cc
	c.cancelMsgs = cancelMsgs
	c.log.Info("consumer started",
		slog.String("stream", c.cfg.Stream),
		slog.String("consumer", c.cfg.Consumer),
		slog.Int("concurrency", c.worker.Concurrency),
	)
	return nil
}

// Stop drains the subscription and waits for the messages already in flight,
// which is what keeps a rolling update from losing work. When ctx expires
// first, the in-flight contexts are cancelled so their I/O unblocks, and the
// unfinished messages are left unacknowledged for redelivery.
func (c *Consumer) Stop(ctx context.Context) error {
	c.mu.Lock()
	cc, cancelMsgs := c.cc, c.cancelMsgs
	c.cc, c.cancelMsgs = nil, nil
	c.mu.Unlock()

	if cc == nil {
		return nil
	}

	// Drain stops fetching new messages but keeps the ones already handed
	// to the callback alive.
	cc.Drain()

	done := make(chan struct{})
	go func() {
		c.inflight.Wait()
		close(done)
	}()

	select {
	case <-done:
		cancelMsgs()
		cc.Stop()
		c.log.Info("consumer stopped, all in-flight messages finished")
		return nil
	case <-ctx.Done():
		cancelMsgs()
		cc.Stop()
		return fmt.Errorf("queue/nats: stop consumer %s: %w", c.cfg.Consumer, ctx.Err())
	}
}

// Pending reports how many messages the consumer has yet to deliver, together
// with the stream and consumer they belong to. It is exported as
// queue_pending_messages; it is also the number a horizontal autoscaler would
// look at.
func (c *Consumer) Pending(ctx context.Context) (queue.Depth, error) {
	depth := queue.Depth{Stream: c.cfg.Stream, Consumer: c.cfg.Consumer}

	info, err := c.consumer.Info(ctx)
	if err != nil {
		return depth, fmt.Errorf("queue/nats: consumer info %s: %w", c.cfg.Consumer, err)
	}

	// NumPending is an unsigned count that never approaches the signed range;
	// the conversion is what the metrics API takes.
	depth.Pending = int64(info.NumPending) //nolint:gosec
	return depth, nil
}

// dispatch turns a raw message into a Delivery and hands it to the handler.
// A message that cannot be decoded is terminated rather than retried: no
// number of redeliveries will make malformed bytes parse.
func (c *Consumer) dispatch(ctx context.Context, msg jetstream.Msg, h Handler) {
	ctx = extractTrace(ctx, msg.Headers())

	meta, err := msg.Metadata()
	if err != nil {
		c.log.ErrorContext(ctx, "message without jetstream metadata, terminating",
			slog.Any("error", err))
		c.term(ctx, msg, "no jetstream metadata")
		return
	}

	var job queue.JobMessage
	if err := queue.Unmarshal(msg.Data(), &job); err != nil {
		c.log.ErrorContext(ctx, "undecodable message, terminating",
			slog.Any("error", err),
			slog.String("subject", msg.Subject()),
			slog.Uint64("stream_seq", meta.Sequence.Stream),
		)
		c.term(ctx, msg, "undecodable message body")
		return
	}
	if err := job.Validate(); err != nil {
		c.log.ErrorContext(ctx, "invalid message, terminating",
			slog.Any("error", err),
			slog.String("job_id", job.JobID.String()),
		)
		c.term(ctx, msg, "invalid message")
		return
	}

	h(ctx, &Delivery{
		Job:     job,
		Attempt: attemptOf(meta),
		msg:     msg,
		cfg:     c.cfg,
		log:     c.log,
	})
}

// attemptOf narrows the broker's delivery counter to the int the rest of the
// service counts attempts in. Capping keeps a nonsensical counter from
// wrapping into a negative attempt, which would defeat every max_deliver
// comparison downstream.
func attemptOf(meta *jetstream.MsgMetadata) int {
	const maxAttempt = math.MaxInt32
	if meta.NumDelivered > maxAttempt {
		return maxAttempt
	}
	return int(meta.NumDelivered)
}

// term terminates a message the consumer itself rejected.
func (c *Consumer) term(ctx context.Context, msg jetstream.Msg, reason string) {
	if err := msg.TermWithReason(reason); err != nil {
		c.log.ErrorContext(ctx, "failed to terminate message",
			slog.Any("error", err), slog.String("reason", reason))
	}
}

// Delivery is one message handed to a handler, decoded and paired with the
// acknowledgement helpers of SYSTEM_DESIGN.md 7.3.
type Delivery struct {
	// Job is the decoded work item.
	Job queue.JobMessage

	// Attempt is how many times this message has been delivered, counting
	// this delivery — 1 on the first one. It comes from the broker, not from
	// the message, so it stays correct across worker restarts.
	Attempt int

	msg jetstream.Msg
	cfg config.NATSConfig
	log *slog.Logger
}

// IsLastAttempt reports whether the broker will stop redelivering after this
// one. The worker uses it to decide between another Nak and the dead letter.
func (d *Delivery) IsLastAttempt() bool {
	return d.Attempt >= d.cfg.MaxDeliver
}

// Backoff returns the delay before the next attempt of this delivery.
func (d *Delivery) Backoff() time.Duration {
	return backoffFor(d.cfg.Backoff, d.Attempt)
}

// Ack confirms the message was processed. Under WorkQueue retention this is
// also what removes it from the stream.
func (d *Delivery) Ack() error {
	if err := d.msg.Ack(); err != nil {
		return fmt.Errorf("queue/nats: ack job %s: %w", d.Job.JobID, err)
	}
	return nil
}

// NakWithBackoff asks for a redelivery after the configured delay for the
// current attempt.
func (d *Delivery) NakWithBackoff() error {
	return d.NakWithDelay(d.Backoff())
}

// NakWithDelay asks for a redelivery after an explicit delay.
func (d *Delivery) NakWithDelay(delay time.Duration) error {
	if err := d.msg.NakWithDelay(delay); err != nil {
		return fmt.Errorf("queue/nats: nak job %s: %w", d.Job.JobID, err)
	}
	return nil
}

// Term stops redelivery for good. It is the answer to a non-retryable failure
// and to a job that has exhausted its attempts; the reason travels to the
// broker's advisory stream, where an operator can see why work disappeared.
func (d *Delivery) Term(reason string) error {
	if err := d.msg.TermWithReason(reason); err != nil {
		return fmt.Errorf("queue/nats: term job %s: %w", d.Job.JobID, err)
	}
	return nil
}

// Heartbeat keeps the delivery alive: it resets the broker's redelivery timer
// every NATS_HEARTBEAT_INTERVAL until the returned stop function is called or
// ctx ends. Without it any job outliving the ack window would be handed to a
// second worker while the first is still working on it.
//
// It belongs on every job, not only on video: with a backoff table configured
// the effective ack window is the first backoff entry (5s by default), which
// even an image can outlive.
//
// The returned stop is idempotent and meant to be deferred.
func (d *Delivery) Heartbeat(ctx context.Context) (stop func()) {
	ticker := time.NewTicker(d.cfg.HeartbeatInterval)
	done := make(chan struct{})

	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := d.msg.InProgress(); err != nil {
					d.log.WarnContext(ctx, "heartbeat failed",
						slog.Any("error", err),
						slog.String("job_id", d.Job.JobID.String()))
				}
			}
		}
	}()

	var once sync.Once
	return func() { once.Do(func() { close(done) }) }
}
