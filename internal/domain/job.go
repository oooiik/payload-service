// Package domain holds the business vocabulary of the service: the job
// aggregate, its lifecycle and the error kinds every layer above translates
// into its own protocol. It depends on nothing infrastructural — no ORM, no
// HTTP, no queue — so the rules stay testable in isolation.
package domain

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// PayloadType classifies what a job carries. It mirrors the payload_type
// enum in PostgreSQL (SYSTEM_DESIGN.md section 5.1) and is derived from the
// file's magic bytes, never from its extension.
type PayloadType string

// Supported payload types.
const (
	PayloadTypeText     PayloadType = "text"
	PayloadTypeDocument PayloadType = "document"
	PayloadTypeImage    PayloadType = "image"
	PayloadTypeVideo    PayloadType = "video"
)

// String returns the wire representation of the payload type.
func (t PayloadType) String() string { return string(t) }

// IsValid reports whether t is one of the supported payload types.
func (t PayloadType) IsValid() bool {
	switch t {
	case PayloadTypeText, PayloadTypeDocument, PayloadTypeImage, PayloadTypeVideo:
		return true
	default:
		return false
	}
}

// JobStatus is a job's position in its lifecycle. It mirrors the job_status
// enum in PostgreSQL; allowed moves between values are defined by
// CanTransition.
type JobStatus string

// The job lifecycle states.
const (
	StatusQueued     JobStatus = "queued"
	StatusProcessing JobStatus = "processing"
	StatusSucceeded  JobStatus = "succeeded"
	StatusFailed     JobStatus = "failed"
	StatusDeadLetter JobStatus = "dead_letter"
)

// String returns the wire representation of the status.
func (s JobStatus) String() string { return string(s) }

// IsValid reports whether s is one of the defined lifecycle states.
func (s JobStatus) IsValid() bool {
	switch s {
	case StatusQueued, StatusProcessing, StatusSucceeded, StatusFailed, StatusDeadLetter:
		return true
	default:
		return false
	}
}

// Job is a single unit of work: a payload accepted by the API, processed by
// the worker through the external processing service.
//
// Optional columns are pointers so that "absent" and "empty string" stay
// distinguishable — the difference matters for the payload_present CHECK
// constraint and for the API response shape.
type Job struct {
	ID             uuid.UUID
	IdempotencyKey *string
	Type           PayloadType
	Status         JobStatus

	// Text payload, set for PayloadTypeText and as optional context
	// alongside an uploaded file.
	PayloadText *string

	// File payload. ObjectKey is generated server-side; OriginalFilename is
	// stored for display only and never takes part in building the key.
	ObjectKey        *string
	OriginalFilename *string
	ContentType      *string
	SizeBytes        *int64
	ChecksumSHA256   *string

	// Processing bookkeeping.
	Attempts    int
	MaxAttempts int
	LastError   *string
	Result      json.RawMessage

	CreatedAt  time.Time
	UpdatedAt  time.Time
	StartedAt  *time.Time
	FinishedAt *time.Time
}

// JobEvent records one lifecycle transition of a job. The events form the
// audit trail of section 5.2 and carry the trace they happened in, which is
// what lets an operator jump from a job's history straight into Jaeger.
type JobEvent struct {
	ID         int64
	JobID      uuid.UUID
	FromStatus *JobStatus
	ToStatus   JobStatus
	Attempt    *int
	Message    *string
	TraceID    *string
	CreatedAt  time.Time
}
