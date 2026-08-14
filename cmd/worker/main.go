// Command worker consumes jobs from NATS JetStream and drives them through
// the external processing service, recording every outcome in PostgreSQL. It
// serves no business API: its HTTP listener carries probes and /metrics only.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/httpapi"
	"github.com/oooiik/payload-service/internal/httpapi/handler"
	"github.com/oooiik/payload-service/internal/objectstore"
	"github.com/oooiik/payload-service/internal/observability"
	"github.com/oooiik/payload-service/internal/processor"
	natsqueue "github.com/oooiik/payload-service/internal/queue/nats"
	"github.com/oooiik/payload-service/internal/repository/postgres"
	"github.com/oooiik/payload-service/internal/worker"
)

func main() {
	if err := run(); err != nil {
		// The logger may not exist yet when configuration fails, so the last
		// resort is stderr.
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	logger := observability.NewLogger(cfg.App)
	slog.SetDefault(logger)

	// The signal context guards startup too: a pod killed while waiting for a
	// dependency must exit instead of hanging on a dial.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Telemetry comes first: an instrument or a tracer taken from the global
	// providers before they are installed stays a no-op for the life of the
	// process, so everything below depends on this having run.
	telemetry, err := observability.Init(ctx, cfg.App, cfg.OTel, logger)
	if err != nil {
		return err
	}
	defer shutdownProvider(logger, telemetry.Shutdown, cfg.HTTP.ShutdownTimeout)

	metrics, err := observability.NewMetrics()
	if err != nil {
		return err
	}

	db, err := postgres.Open(ctx, cfg.Postgres)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := postgres.Close(db); closeErr != nil {
			logger.Error("failed to close the database", slog.Any("error", closeErr))
		}
	}()

	if watchErr := metrics.WatchDBConnections(func() int64 { return postgres.ConnectionsInUse(db) }); watchErr != nil {
		return watchErr
	}

	// The worker only ever reads from the bucket, so it does not create one:
	// EnsureBucket belongs to the service that uploads.
	store, err := objectstore.New(ctx, cfg.S3, metrics)
	if err != nil {
		return err
	}

	conn, err := natsqueue.Connect(ctx, cfg.NATS, cfg.App.ServiceName, logger)
	if err != nil {
		return err
	}
	defer conn.Close()

	// Idempotent, and both services do it: an installation must come up in any
	// order, and the consumer below cannot bind to a stream that is missing.
	if streamErr := conn.EnsureStreams(ctx); streamErr != nil {
		return streamErr
	}

	proc, err := processor.New(cfg.Processor, logger, metrics)
	if err != nil {
		return err
	}

	messages := worker.NewHandler(
		postgres.NewJobRepository(db),
		store,
		proc,
		natsqueue.NewPublisher(conn),
		logger,
		metrics,
	)

	consumer, err := natsqueue.NewConsumer(ctx, conn, cfg.Worker)
	if err != nil {
		return err
	}

	// The queue depth is the one signal no delivery produces, so it is sampled
	// on an interval of its own (SYSTEM_DESIGN.md 9.3).
	depth := worker.NewDepthWatcher(consumer, metrics, cfg.Worker.QueueDepthInterval, logger)
	depth.Start(ctx)
	defer depth.Stop()

	health := handler.NewHealth(cfg.HTTP.ReadyzTimeout,
		handler.Probe{Name: "postgres", Check: func(ctx context.Context) error { return postgres.Ping(ctx, db) }},
		handler.Probe{Name: "objectstore", Check: store.Ping},
		handler.Probe{Name: "nats", Check: conn.Ping},
	)

	srv := &http.Server{
		Addr: cfg.Worker.Addr(),
		Handler: httpapi.NewProbeRouter(httpapi.ProbeDeps{
			Config:    cfg,
			Logger:    logger,
			Telemetry: telemetry,
			Health:    health,
		}),
		ReadTimeout:  cfg.HTTP.ReadTimeout,
		WriteTimeout: cfg.HTTP.WriteTimeout,
	}

	serveErr := make(chan error, 1)
	go func() {
		// service and version are already on every record from the logger.
		logger.InfoContext(ctx, "worker probes listening",
			slog.String("addr", srv.Addr),
			slog.String("env", cfg.App.Env),
			slog.Int("concurrency", cfg.Worker.Concurrency))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- fmt.Errorf("worker: serve probes: %w", err)
			return
		}
		close(serveErr)
	}()

	if err := consumer.Start(ctx, messages.HandlerFunc()); err != nil {
		return err
	}

	select {
	case err := <-serveErr:
		return err
	case <-ctx.Done():
		stop() // restore default signal handling: a second SIGTERM kills us
	}

	// Readiness fails first, so an orchestrator stops counting this replica
	// before it stops taking work (SYSTEM_DESIGN.md 10.5).
	health.StartDraining()
	logger.Info("shutdown signal received, draining",
		slog.Duration("delay", cfg.HTTP.ShutdownDelay),
		slog.Duration("drain_timeout", cfg.Worker.DrainTimeout))
	time.Sleep(cfg.HTTP.ShutdownDelay)

	// Stopping the consumer is what must not be rushed: it stops fetching, then
	// waits out the jobs already in flight. Whatever does not finish in time is
	// left unacknowledged and redelivered to another replica (docs/adr/0015).
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), cfg.Worker.DrainTimeout)
	defer cancelDrain()

	if err := consumer.Stop(drainCtx); err != nil {
		logger.Error("consumer did not stop cleanly", slog.Any("error", err))
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.HTTP.ShutdownTimeout)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("worker: shutdown: %w", err)
	}

	logger.Info("worker stopped")
	return nil
}

// shutdownProvider flushes a telemetry provider on the way out, on a deadline
// of its own: the process is already leaving, and a stuck exporter must not
// keep it from doing so.
func shutdownProvider(logger *slog.Logger, shutdown func(context.Context) error, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	if err := shutdown(ctx); err != nil {
		logger.Error("failed to shut down telemetry", slog.Any("error", err))
	}
}
