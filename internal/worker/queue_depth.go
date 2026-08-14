package worker

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/oooiik/payload-service/internal/observability"
	"github.com/oooiik/payload-service/internal/queue"
)

// QueueDepthSource is whatever can tell how much work is waiting. Declared
// here, on the consumer's side, like every other dependency of this package;
// the JetStream consumer satisfies it.
type QueueDepthSource interface {
	Pending(ctx context.Context) (queue.Depth, error)
}

// DepthWatcher samples the queue depth on an interval and publishes it as
// queue_pending_messages.
//
// It is sampled rather than derived from traffic because nothing in the
// request path knows it: a backlog grows while the worker is busy and stays
// put while it is idle, and neither state produces an event to hang the number
// on. The interval is a configuration value (QUEUE_DEPTH_INTERVAL) because it
// trades dashboard resolution against a request to the broker per tick per
// replica.
type DepthWatcher struct {
	src      QueueDepthSource
	metrics  *observability.Metrics
	interval time.Duration
	log      *slog.Logger

	stop sync.Once
	done chan struct{}
	wg   sync.WaitGroup
}

// NewDepthWatcher builds the watcher. Nothing is sampled until Start.
func NewDepthWatcher(src QueueDepthSource, metrics *observability.Metrics, interval time.Duration, log *slog.Logger) *DepthWatcher {
	return &DepthWatcher{
		src:      src,
		metrics:  metrics,
		interval: interval,
		log:      log,
		done:     make(chan struct{}),
	}
}

// Start samples in the background until Stop is called or ctx is cancelled.
// The first sample is taken immediately, so a scrape right after startup finds
// the gauge already populated instead of missing.
func (w *DepthWatcher) Start(ctx context.Context) {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()

		ticker := time.NewTicker(w.interval)
		defer ticker.Stop()

		w.sample(ctx)
		for {
			select {
			case <-ctx.Done():
				return
			case <-w.done:
				return
			case <-ticker.C:
				w.sample(ctx)
			}
		}
	}()
}

// Stop ends the sampling and waits for the goroutine to leave. It is safe to
// call more than once.
func (w *DepthWatcher) Stop() {
	w.stop.Do(func() { close(w.done) })
	w.wg.Wait()
}

// sample reads the depth once. A broker that does not answer is logged at
// debug and nothing else: a missing gauge sample is a gap on a dashboard,
// while a noisy error every interval would drown the log of a worker that is
// otherwise doing its job.
func (w *DepthWatcher) sample(ctx context.Context) {
	depth, err := w.src.Pending(ctx)
	if err != nil {
		if ctx.Err() == nil {
			w.log.DebugContext(ctx, "could not sample the queue depth", slog.Any("error", err))
		}
		return
	}
	w.metrics.SetQueuePending(ctx, depth.Stream, depth.Consumer, depth.Pending)
}
