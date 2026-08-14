// Command api is the HTTP entrypoint of the payload processing service: it
// accepts payloads, streams them into object storage, records the job and
// enqueues it for the worker.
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
	natsqueue "github.com/oooiik/payload-service/internal/queue/nats"
	"github.com/oooiik/payload-service/internal/repository/postgres"
	"github.com/oooiik/payload-service/internal/service"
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

	store, err := objectstore.New(ctx, cfg.S3, metrics)
	if err != nil {
		return err
	}
	// Idempotent, and every replica does it: an installation must come up in
	// any order.
	if bucketErr := store.EnsureBucket(ctx); bucketErr != nil {
		return bucketErr
	}

	conn, err := natsqueue.Connect(ctx, cfg.NATS, cfg.App.ServiceName, logger)
	if err != nil {
		return err
	}
	defer conn.Close()

	if streamErr := conn.EnsureStreams(ctx); streamErr != nil {
		return streamErr
	}

	jobService := service.New(
		postgres.NewJobRepository(db),
		store,
		natsqueue.NewPublisher(conn),
		cfg.Limits,
		cfg.NATS.MaxDeliver,
		logger,
		metrics,
	)

	health := handler.NewHealth(cfg.HTTP.ReadyzTimeout,
		handler.Probe{Name: "postgres", Check: func(ctx context.Context) error { return postgres.Ping(ctx, db) }},
		handler.Probe{Name: "objectstore", Check: store.Ping},
		handler.Probe{Name: "nats", Check: conn.Ping},
	)

	router, err := httpapi.NewRouter(httpapi.Deps{
		Config:    cfg,
		Logger:    logger,
		Metrics:   metrics,
		Telemetry: telemetry,
		Jobs:      handler.NewJobs(jobService, httpapi.BasePath, cfg.HTTP, cfg.Limits, logger),
		Health:    health,
	})
	if err != nil {
		return err
	}

	srv := &http.Server{
		Addr:         cfg.HTTP.Addr(),
		Handler:      router,
		ReadTimeout:  cfg.HTTP.ReadTimeout,
		WriteTimeout: cfg.HTTP.WriteTimeout,
	}

	serveErr := make(chan error, 1)
	go func() {
		logger.InfoContext(ctx, "api listening",
			slog.String("addr", srv.Addr),
			slog.String("env", cfg.App.Env),
			slog.String("version", observability.Version))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- fmt.Errorf("api: serve: %w", err)
			return
		}
		close(serveErr)
	}()

	select {
	case err := <-serveErr:
		return err
	case <-ctx.Done():
		stop() // restore default signal handling: a second SIGTERM kills us
	}

	// Readiness fails first and the server keeps answering for a moment, so
	// the load balancer stops routing here before the listener closes
	// (SYSTEM_DESIGN.md 10.5). Without the pause a rolling update drops the
	// requests already on their way.
	health.StartDraining()
	logger.Info("shutdown signal received, draining",
		slog.Duration("delay", cfg.HTTP.ShutdownDelay),
		slog.Duration("timeout", cfg.HTTP.ShutdownTimeout))
	time.Sleep(cfg.HTTP.ShutdownDelay)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.HTTP.ShutdownTimeout)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("api: shutdown: %w", err)
	}

	logger.Info("api stopped")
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
