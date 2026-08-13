// Package nats carries queue messages over NATS JetStream: it owns the
// connection, declares the streams and the durable consumer of
// SYSTEM_DESIGN.md 7.1, and hands the layers above a publisher and a consumer
// that speak in queue.JobMessage rather than in raw frames.
//
// The types here are concrete on purpose. Their consumers — the job service
// and the worker — declare the interfaces they need on their own side.
package nats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/domain"
)

// Conn is a live JetStream connection together with the topology settings it
// was opened with. Both binaries hold exactly one.
type Conn struct {
	nc  *nats.Conn
	js  jetstream.JetStream
	cfg config.NATSConfig
	log *slog.Logger
}

// Connect opens the connection and prepares the JetStream context. It never
// gives up reconnecting: a broker restart must not require a pod restart, so
// the client retries forever and reports every state change to the log.
func Connect(_ context.Context, cfg config.NATSConfig, serviceName string, log *slog.Logger) (*Conn, error) {
	opts := []nats.Option{
		nats.Name(serviceName),
		nats.Timeout(cfg.ConnectTimeout),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(cfg.ReconnectWait),
		// Without jitter every replica of a deployment reconnects in the
		// same instant after a broker restart.
		nats.ReconnectJitter(cfg.ReconnectWait/2, cfg.ReconnectWait),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			log.Warn("nats disconnected", slog.Any("error", err))
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			log.Info("nats reconnected", slog.String("url", nc.ConnectedUrl()))
		}),
		nats.ClosedHandler(func(_ *nats.Conn) {
			log.Info("nats connection closed")
		}),
		nats.ErrorHandler(func(_ *nats.Conn, sub *nats.Subscription, err error) {
			attrs := []any{slog.Any("error", err)}
			if sub != nil {
				attrs = append(attrs, slog.String("subject", sub.Subject))
			}
			log.Error("nats async error", attrs...)
		}),
	}

	nc, err := nats.Connect(cfg.URL, opts...)
	if err != nil {
		return nil, fmt.Errorf("queue/nats: connect to %s: %w", cfg.URL, err)
	}

	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("queue/nats: open jetstream context: %w", err)
	}

	return &Conn{nc: nc, js: js, cfg: cfg, log: log}, nil
}

// Config returns the topology settings the connection was opened with.
func (c *Conn) Config() config.NATSConfig { return c.cfg }

// Ping reports whether the broker is currently reachable, backing /readyz.
func (c *Conn) Ping(ctx context.Context) error {
	if !c.nc.IsConnected() {
		return fmt.Errorf("queue/nats: ping: %w", nats.ErrConnectionClosed)
	}
	// A round trip to the account info is the cheapest call that proves
	// JetStream itself answers, not just the TCP connection.
	if _, err := c.js.AccountInfo(ctx); err != nil {
		return fmt.Errorf("queue/nats: ping: %w", err)
	}
	return nil
}

// Close flushes what is still buffered and closes the connection. It is the
// last step of a graceful shutdown, after the consumer has stopped.
func (c *Conn) Close() {
	if err := c.nc.Drain(); err != nil {
		c.log.Warn("nats drain failed, closing connection", slog.Any("error", err))
		c.nc.Close()
	}
}

// EnsureStreams declares both streams with the parameters of SYSTEM_DESIGN.md
// 7.1. It is idempotent and every starting replica of both services calls it,
// so an installation comes up in any order.
func (c *Conn) EnsureStreams(ctx context.Context) error {
	work := jetstream.StreamConfig{
		Name:        c.cfg.Stream,
		Description: "accepted payload jobs awaiting processing",
		Subjects:    []string{ProcessSubjectFilter(c.cfg)},
		// WorkQueue means an acknowledged message leaves the stream, so the
		// stream's depth is the backlog itself — which is what the worker
		// scales on.
		Retention:  jetstream.WorkQueuePolicy,
		Storage:    jetstream.FileStorage,
		Replicas:   c.cfg.StreamReplicas,
		MaxAge:     c.cfg.StreamMaxAge,
		Duplicates: c.cfg.DedupWindow,
	}
	if _, err := c.js.CreateOrUpdateStream(ctx, work); err != nil {
		return fmt.Errorf("queue/nats: ensure stream %s: %w", c.cfg.Stream, err)
	}

	dlq := jetstream.StreamConfig{
		Name:        c.cfg.DLQStream,
		Description: "jobs that exhausted their delivery attempts",
		Subjects:    []string{DLQSubject(c.cfg)},
		// Limits retention keeps dead letters readable after they are
		// consumed: they are evidence, not work.
		Retention: jetstream.LimitsPolicy,
		Storage:   jetstream.FileStorage,
		Replicas:  c.cfg.StreamReplicas,
		MaxAge:    c.cfg.DLQMaxAge,
	}
	if _, err := c.js.CreateOrUpdateStream(ctx, dlq); err != nil {
		return fmt.Errorf("queue/nats: ensure stream %s: %w", c.cfg.DLQStream, err)
	}

	return nil
}

// translateError maps the broker's failures onto the domain vocabulary the
// worker acks by. Everything that cannot be fixed by sending the same request
// again — an unknown stream, a message the server refuses — is non-retryable;
// the rest is worth another attempt.
func translateError(op string, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, jetstream.ErrStreamNotFound),
		errors.Is(err, jetstream.ErrConsumerNotFound),
		errors.Is(err, jetstream.ErrNoStreamResponse):
		return fmt.Errorf("queue/nats: %s: %w: %w", op, domain.ErrNonRetryable, err)
	default:
		return fmt.Errorf("queue/nats: %s: %w: %w", op, domain.ErrRetryable, err)
	}
}

// backoffFor returns the redelivery delay for the given attempt number
// (1-based). Attempts beyond the table repeat its last entry, which is what
// JetStream's own backoff does with a table shorter than max_deliver.
func backoffFor(table []time.Duration, attempt int) time.Duration {
	if len(table) == 0 {
		return 0
	}
	if attempt < 1 {
		attempt = 1
	}
	if attempt > len(table) {
		return table[len(table)-1]
	}
	return table[attempt-1]
}
