// Package dto holds the wire shapes of the REST API: the request bodies the
// handlers accept, the responses they return and the RFC 9457 Problem Details
// every error is reported in. It knows nothing of Gin and nothing of the
// database — it is the translation layer between domain values and JSON.
package dto

import (
	"net/http"
	"strings"
)

// ProblemContentType is the media type RFC 9457 assigns to Problem Details.
const ProblemContentType = "application/problem+json"

// TraceIDHeader carries the trace of the failing request back to the client,
// so a bug report can be looked up in Jaeger by header alone.
const TraceIDHeader = "X-Trace-Id"

// Problem is an RFC 9457 Problem Details document (SYSTEM_DESIGN.md 6.4).
//
// TraceID is an extension member: the specification allows them, and it is
// the one field that ties a client-visible failure to the trace that produced
// it. It is always present, in the body and in the X-Trace-Id header alike.
type Problem struct {
	Type     string `json:"type"`
	Title    string `json:"title"`
	Status   int    `json:"status"`
	Detail   string `json:"detail,omitempty"`
	Instance string `json:"instance,omitempty"`
	TraceID  string `json:"trace_id,omitempty"`
}

// Problem type slugs, appended to the configured base URI. They are part of
// the API contract: a client may branch on them, unlike on the human-readable
// title or detail.
const (
	ProblemValidation      = "validation-error"
	ProblemNotFound        = "job-not-found"
	ProblemPayloadTooLarge = "payload-too-large"
	ProblemUnsupportedType = "unsupported-media-type"
	ProblemUnprocessable   = "unprocessable-payload"
	ProblemRateLimited     = "rate-limit-exceeded"
	ProblemConflict        = "conflicting-state"
	ProblemInternal        = "internal-error"
	ProblemUnavailable     = "service-unavailable"
)

// NewProblem builds a Problem for the given status and slug. The base URI
// comes from the configuration, so the documentation the type points at can
// follow the deployment.
func NewProblem(baseURI, slug string, status int, detail string) Problem {
	return Problem{
		Type:   strings.TrimSuffix(baseURI, "/") + "/" + slug,
		Title:  http.StatusText(status),
		Status: status,
		Detail: detail,
	}
}
