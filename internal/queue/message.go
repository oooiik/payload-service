// Package queue defines what travels between the two services: the API
// enqueues an accepted job, the worker consumes it, and neither of them needs
// to know which broker carries it. The wire format lives here rather than in
// domain — json tags and snake_case field names are transport vocabulary — and
// rather than in the NATS package, so the service layer never has to import a
// package named after a technology.
//
// The interfaces for publishing and consuming are deliberately absent: they
// belong to their consumers (the job service, the worker), which declare the
// narrow shape they actually use.
package queue

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/oooiik/payload-service/internal/domain"
)

// JobMessage is the work item published for one job (SYSTEM_DESIGN.md 7.2).
// File fields are nil for a text payload and Text is nil for a file payload;
// the message carries no payload bytes, only the key to fetch them by.
type JobMessage struct {
	JobID       uuid.UUID          `json:"job_id"`
	Type        domain.PayloadType `json:"type"`
	ObjectKey   *string            `json:"object_key"`
	ContentType *string            `json:"content_type"`
	SizeBytes   *int64             `json:"size_bytes"`
	Text        *string            `json:"text"`
	EnqueuedAt  time.Time          `json:"enqueued_at"`

	// Attempt is how many times the job had already been attempted when this
	// message was published: 0 for a freshly created job, N for a job
	// re-enqueued by POST /jobs/{id}/retry after N attempts. It exists to
	// keep a manual retry from colliding with the deduplication of the
	// message that failed — see DedupID and docs/adr/0011.
	Attempt int `json:"attempt"`
}

// Validate reports whether the message is usable by a worker at all. A
// message that fails it can never succeed on redelivery, so the worker
// terminates it instead of retrying.
func (m JobMessage) Validate() error {
	if m.JobID == uuid.Nil {
		return fmt.Errorf("queue: message without job_id: %w", domain.ErrValidation)
	}
	if !m.Type.IsValid() {
		return fmt.Errorf("queue: message %s has unknown type %q: %w", m.JobID, m.Type, domain.ErrValidation)
	}
	if m.Text == nil && m.ObjectKey == nil {
		return fmt.Errorf("queue: message %s carries neither text nor an object key: %w", m.JobID, domain.ErrValidation)
	}
	if m.Attempt < 0 {
		return fmt.Errorf("queue: message %s has negative attempt %d: %w", m.JobID, m.Attempt, domain.ErrValidation)
	}
	return nil
}

// DedupID is the value of the Nats-Msg-Id header, which makes a repeated
// publish of the same work a no-op for the duration of the dedup window.
//
// The first publish is keyed by the job id alone, exactly as SYSTEM_DESIGN.md
// 7.2 prescribes. A manual retry appends the attempt count, because the
// message it replaces was published under the bare job id and would otherwise
// be swallowed as a duplicate of it.
func (m JobMessage) DedupID() string {
	if m.Attempt <= 0 {
		return m.JobID.String()
	}
	return m.JobID.String() + ":" + strconv.Itoa(m.Attempt)
}

// DLQMessage is what lands in the dead-letter stream once a job has exhausted
// its attempts. It keeps the original work item intact so the job can be
// replayed after the cause is fixed, and records why it got here.
type DLQMessage struct {
	Job      JobMessage `json:"job"`
	Reason   string     `json:"reason"`
	Attempts int        `json:"attempts"`
	FailedAt time.Time  `json:"failed_at"`

	// TraceID ties the dead letter back to the trace of the attempt that
	// gave up on it, so an operator reading the DLQ can open it in Jaeger.
	TraceID string `json:"trace_id,omitempty"`
}

// Marshal encodes a message body. It is here rather than at the call site so
// that publisher and consumer cannot drift apart on encoding details.
func Marshal(v any) ([]byte, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("queue: encode message: %w", err)
	}
	return data, nil
}

// Unmarshal decodes a message body into v.
func Unmarshal(data []byte, v any) error {
	if err := json.Unmarshal(data, v); err != nil {
		return fmt.Errorf("queue: decode message: %w", err)
	}
	return nil
}

// Depth is how much work is waiting, as the broker sees it. It backs the
// queue_pending_messages gauge of SYSTEM_DESIGN.md 9.3, which is the one
// signal no request or delivery can produce: an idle worker with a growing
// backlog looks exactly like an idle worker with none.
type Depth struct {
	Stream   string
	Consumer string
	Pending  int64
}
