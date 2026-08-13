// Command worker consumes jobs from NATS JetStream and drives them through
// the external processing service. At this stage it only wires configuration,
// logging and its probe listener — message consumption arrives in phases 3
// and 6.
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

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/observability"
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

	// The worker exposes no business API: this listener carries probes and
	// /metrics only (SYSTEM_DESIGN 9.6).
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", handleHealthz)

	srv := &http.Server{
		Addr:         cfg.Worker.Addr(),
		Handler:      mux,
		ReadTimeout:  cfg.HTTP.ReadTimeout,
		WriteTimeout: cfg.HTTP.WriteTimeout,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	serveErr := make(chan error, 1)
	go func() {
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

	select {
	case err := <-serveErr:
		return err
	case <-ctx.Done():
		stop() // restore default signal handling: a second SIGTERM kills us
		logger.Info("shutdown signal received", slog.Duration("timeout", cfg.HTTP.ShutdownTimeout))
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.HTTP.ShutdownTimeout)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("worker: shutdown: %w", err)
	}

	logger.Info("worker stopped")
	return nil
}

func handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}
