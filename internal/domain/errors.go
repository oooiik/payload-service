package domain

import (
	"errors"
	"fmt"
)

// Domain error kinds. Every layer wraps its own failures around one of these
// with %w and compares with errors.Is: the HTTP layer maps them onto status
// codes (RFC 9457 Problem Details) and the worker maps them onto its ack
// strategy. Nothing outside domain defines a new kind.
var (
	// ErrNotFound is returned when the addressed job does not exist.
	ErrNotFound = errors.New("job not found")

	// ErrValidation marks a malformed or incomplete request, such as a
	// payload carrying neither text nor a file. Maps to 400.
	ErrValidation = errors.New("invalid request")

	// ErrPayloadTooLarge marks an upload exceeding MAX_UPLOAD_BYTES or a
	// text exceeding MAX_TEXT_BYTES. Maps to 413.
	ErrPayloadTooLarge = errors.New("payload too large")

	// ErrUnsupportedMedia marks a content type outside the configured
	// whitelist, or one contradicting the file's magic bytes. Maps to 415
	// and 422 respectively.
	ErrUnsupportedMedia = errors.New("unsupported media type")

	// ErrMediaTypeMismatch is the 422 half of ErrUnsupportedMedia: the
	// content type the client declared contradicts what the payload's magic
	// bytes say it is. The type itself is supported — the claim about it is
	// not — so it wraps ErrUnsupportedMedia and stays distinguishable from
	// the plain 415 case.
	ErrMediaTypeMismatch = fmt.Errorf("declared media type contradicts payload: %w", ErrUnsupportedMedia)

	// ErrDuplicateIdempotencyKey means a job with the same Idempotency-Key
	// already exists; the API answers with that job and 200 instead of 202.
	ErrDuplicateIdempotencyKey = errors.New("duplicate idempotency key")

	// ErrInvalidTransition means the job's current status does not permit
	// the requested move — either the move is not in the state machine, or
	// another worker changed the status first. It is what makes the
	// at-least-once delivery safe.
	ErrInvalidTransition = errors.New("invalid status transition")

	// ErrRetryable marks a failure worth another attempt: 5xx or 429 from
	// the processing service, a timeout, or a network error. The worker
	// NAKs the message with backoff.
	ErrRetryable = errors.New("retryable error")

	// ErrNonRetryable marks a failure that repeating cannot fix: 4xx other
	// than 429, a missing object, corrupt data. The worker terminates the
	// message without further delivery.
	ErrNonRetryable = errors.New("non-retryable error")
)
