// Package processor talks to the external processing service — WireMock in
// this deployment, something real in the next one. Swapping them is a change of
// PROCESSOR_BASE_URL, not of code (SYSTEM_DESIGN.md section 8).
//
// Two things live here and nowhere else: the wire contract of section 8.1, and
// the rule that decides whether a failed call is worth repeating. The worker
// builds its retry, dead-letter and terminate branches on that decision alone,
// so it never has to reason about status codes itself.
//
// There is no Processor interface in this package: the worker declares the
// narrow shape it uses, the same way internal/service declares JobRepository.
package processor

import (
	"encoding/json"

	"github.com/google/uuid"

	"github.com/oooiik/payload-service/internal/domain"
)

// ProcessRequest is the body of POST /process (SYSTEM_DESIGN.md 8.1).
//
// It carries no payload bytes: a file travels as a short-lived presigned URL
// the processing service fetches itself, which keeps a 512 MiB video out of
// both the worker's memory and the request body. Fields absent for a given
// payload type are nil and marshal as null, exactly as the contract shows.
type ProcessRequest struct {
	JobID       uuid.UUID          `json:"job_id"`
	Type        domain.PayloadType `json:"type"`
	ContentType *string            `json:"content_type"`
	SizeBytes   *int64             `json:"size_bytes"`
	DownloadURL *string            `json:"download_url"`
	Text        *string            `json:"text"`
}

// ProcessResult is a successful answer from the processing service.
//
// Result stays raw JSON: its shape depends on the payload type (section 8.2),
// it is stored verbatim in the jobs.result JSONB column, and this service
// never reads into it. Validating it as JSON is the one thing the client does
// check — a body it cannot store is a failure, not a result.
type ProcessResult struct {
	Result     json.RawMessage
	StatusCode int
}
