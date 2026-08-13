package worker

import (
	"context"
	"time"

	"github.com/oooiik/payload-service/internal/queue"
	natsqueue "github.com/oooiik/payload-service/internal/queue/nats"
)

// natsDelivery adapts a JetStream delivery to the Delivery the handler works
// in. This file is the only place in the package that names a broker: the
// processing logic in handler.go compiles without it, and a test drives the
// same branches through its own Delivery (docs/adr/0015).
type natsDelivery struct{ d *natsqueue.Delivery }

// natsDelivery implements the worker's Delivery contract.
var _ Delivery = natsDelivery{}

// HandlerFunc returns the callback the JetStream consumer invokes for every
// message. Building it here keeps cmd/worker free of the adaptation.
func (h *Handler) HandlerFunc() natsqueue.Handler {
	return func(ctx context.Context, d *natsqueue.Delivery) {
		h.Handle(ctx, natsDelivery{d: d})
	}
}

func (n natsDelivery) Message() queue.JobMessage { return n.d.Job }
func (n natsDelivery) Attempt() int              { return n.d.Attempt }
func (n natsDelivery) IsLastAttempt() bool       { return n.d.IsLastAttempt() }
func (n natsDelivery) Backoff() time.Duration    { return n.d.Backoff() }
func (n natsDelivery) Ack() error                { return n.d.Ack() }
func (n natsDelivery) NakWithBackoff() error     { return n.d.NakWithBackoff() }
func (n natsDelivery) Term(reason string) error  { return n.d.Term(reason) }

func (n natsDelivery) NakWithDelay(delay time.Duration) error { return n.d.NakWithDelay(delay) }

func (n natsDelivery) Heartbeat(ctx context.Context) func() { return n.d.Heartbeat(ctx) }
