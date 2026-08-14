package worker_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oooiik/payload-service/internal/queue"
	"github.com/oooiik/payload-service/internal/worker"
)

// countingDepthSource records how often it was asked and can be made to fail.
type countingDepthSource struct {
	calls atomic.Int64
	err   error
}

func (s *countingDepthSource) Pending(context.Context) (queue.Depth, error) {
	s.calls.Add(1)
	if s.err != nil {
		return queue.Depth{}, s.err
	}
	return queue.Depth{Stream: "PAYLOADS", Consumer: "worker-durable", Pending: 4}, nil
}

func TestDepthWatcherSamplesImmediatelyAndOnTheInterval(t *testing.T) {
	src := &countingDepthSource{}
	w := worker.NewDepthWatcher(src, nil, 10*time.Millisecond, discardLogger())

	w.Start(t.Context())
	defer w.Stop()

	// The first sample is taken before the first tick, so a scrape right after
	// startup finds the gauge populated.
	require.Eventually(t, func() bool { return src.calls.Load() >= 1 }, time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool { return src.calls.Load() >= 3 }, time.Second, 5*time.Millisecond)
}

func TestDepthWatcherSurvivesAFailingBroker(t *testing.T) {
	src := &countingDepthSource{err: errors.New("consumer info: no responders")}
	w := worker.NewDepthWatcher(src, nil, 10*time.Millisecond, discardLogger())

	w.Start(t.Context())
	defer w.Stop()

	// A broker that does not answer must not stop the sampling: the gauge has
	// to recover on its own once the broker does.
	require.Eventually(t, func() bool { return src.calls.Load() >= 3 }, time.Second, 5*time.Millisecond)
}

func TestDepthWatcherStopIsIdempotent(t *testing.T) {
	src := &countingDepthSource{}
	w := worker.NewDepthWatcher(src, nil, time.Hour, discardLogger())
	w.Start(t.Context())

	w.Stop()
	assert.NotPanics(t, w.Stop)
}

func TestDepthWatcherStopsWithItsContext(t *testing.T) {
	src := &countingDepthSource{}
	ctx, cancel := context.WithCancel(t.Context())

	w := worker.NewDepthWatcher(src, nil, 10*time.Millisecond, discardLogger())
	w.Start(ctx)

	require.Eventually(t, func() bool { return src.calls.Load() >= 1 }, time.Second, 5*time.Millisecond)
	cancel()

	// Stop returns once the goroutine has left; a watcher that ignored the
	// cancelled context would hang here instead.
	w.Stop()

	settled := src.calls.Load()
	time.Sleep(30 * time.Millisecond)
	assert.Equal(t, settled, src.calls.Load(), "sampling continued after the context was cancelled")
}
