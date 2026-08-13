package domain_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/oooiik/payload-service/internal/domain"
)

// allStatuses is the full lifecycle alphabet; the transition test walks every
// ordered pair of it so a new edge can never be added unnoticed.
var allStatuses = []domain.JobStatus{
	domain.StatusQueued,
	domain.StatusProcessing,
	domain.StatusSucceeded,
	domain.StatusFailed,
	domain.StatusDeadLetter,
}

func TestCanTransitionCoversEveryPair(t *testing.T) {
	// The only moves the state machine permits. Everything else, including
	// every self-transition but the one below, must be rejected.
	allowed := map[domain.JobStatus]map[domain.JobStatus]bool{
		domain.StatusQueued: {
			domain.StatusProcessing: true,
			// The compensation for a job that was stored but could not be
			// enqueued (docs/adr/0013).
			domain.StatusFailed: true,
		},
		domain.StatusProcessing: {
			// A redelivery reclaiming a job whose worker died mid-flight
			// (docs/adr/0015).
			domain.StatusProcessing: true,
			domain.StatusSucceeded:  true,
			domain.StatusQueued:     true,
			domain.StatusFailed:     true,
			domain.StatusDeadLetter: true,
		},
		domain.StatusSucceeded: {},
		domain.StatusFailed: {
			domain.StatusQueued: true,
		},
		domain.StatusDeadLetter: {
			domain.StatusQueued: true,
		},
	}

	for _, from := range allStatuses {
		for _, to := range allStatuses {
			name := fmt.Sprintf("%s_to_%s", from, to)
			t.Run(name, func(t *testing.T) {
				assert.Equal(t, allowed[from][to], domain.CanTransition(from, to))
			})
		}
	}
}

func TestCanTransitionRejectsFinishedJobs(t *testing.T) {
	// A redelivered message must never restart a job that already
	// succeeded — this is what makes at-least-once delivery safe.
	for _, to := range allStatuses {
		assert.False(t, domain.CanTransition(domain.StatusSucceeded, to),
			"succeeded must be final, got a move to %s", to)
	}
}

func TestCanTransitionRejectsUnknownStatus(t *testing.T) {
	assert.False(t, domain.CanTransition("bogus", domain.StatusProcessing))
	assert.False(t, domain.CanTransition(domain.StatusQueued, "bogus"))
}

func TestIsTerminal(t *testing.T) {
	cases := map[domain.JobStatus]bool{
		domain.StatusQueued:     false,
		domain.StatusProcessing: false,
		domain.StatusSucceeded:  true,
		domain.StatusFailed:     true,
		domain.StatusDeadLetter: true,
	}

	for status, want := range cases {
		t.Run(status.String(), func(t *testing.T) {
			assert.Equal(t, want, domain.IsTerminal(status))
		})
	}
}
