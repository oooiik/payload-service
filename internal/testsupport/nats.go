//go:build integration

package testsupport

import (
	"context"
	"fmt"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/nats"
)

// NATS container settings. Integration tests talk to a real broker with
// JetStream enabled (SYSTEM_DESIGN.md section 2): redelivery, backoff and
// deduplication are server behaviour, and a mock would only reproduce what we
// already believe about them.
const natsImage = "nats:2.11-alpine"

// StartNATS boots a throwaway NATS and returns its client URL along with a
// stop function the caller must invoke. Like the other helpers it is meant for
// TestMain, which owns one container per package.
//
// The module starts the server with -js, so JetStream and its default file
// store are available without further arguments.
func StartNATS(ctx context.Context) (url string, stop func(), err error) {
	container, err := nats.Run(ctx, natsImage)
	if err != nil {
		return "", nil, fmt.Errorf("testsupport: start nats: %w", err)
	}

	stop = func() { _ = testcontainers.TerminateContainer(container) }

	url, err = container.ConnectionString(ctx)
	if err != nil {
		stop()
		return "", nil, fmt.Errorf("testsupport: nats url: %w", err)
	}
	return url, stop, nil
}
