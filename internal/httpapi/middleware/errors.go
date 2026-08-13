package middleware

import (
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/otel/trace"

	"github.com/oooiik/payload-service/internal/domain"
	"github.com/oooiik/payload-service/internal/httpapi/dto"
	"github.com/oooiik/payload-service/internal/service"
)

// Fail records an error for the error handler and stops the chain. Handlers
// never write a failure response themselves — this is the only way out — so
// the body shape, the status mapping and the trace header stay in one place.
func Fail(c *gin.Context, err error) {
	_ = c.Error(err)
	c.Abort()
}

// ErrorHandler turns whatever a handler reported into an RFC 9457 Problem
// Details document (SYSTEM_DESIGN.md 6.4).
//
// The trace id is written into the body and the X-Trace-Id header on every
// error, which is the documented way for a client to hand a failure back to
// an operator (invariant 5).
func ErrorHandler(problemBaseURI string) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Next()

		if len(c.Errors) == 0 {
			return
		}
		// A handler that already answered — a redirect, a partial write —
		// cannot be given a different status now.
		if c.Writer.Written() {
			return
		}

		err := c.Errors.Last().Err
		status, slug := classify(err)

		problem := dto.NewProblem(problemBaseURI, slug, status, detailOf(err, status))
		problem.Instance = c.Request.URL.Path
		problem.TraceID = traceIDOf(c)

		WriteProblem(c, problem)
	}
}

// WriteProblem serialises a problem document with its media type and the
// trace header.
func WriteProblem(c *gin.Context, problem dto.Problem) {
	if problem.TraceID != "" {
		c.Writer.Header().Set(dto.TraceIDHeader, problem.TraceID)
	}
	// Set before rendering: Gin only fills in its own content type when the
	// header is still empty, so this is what makes the answer a
	// application/problem+json document rather than plain JSON.
	c.Writer.Header().Set("Content-Type", dto.ProblemContentType)
	c.JSON(problem.Status, problem)
}

// classify maps a domain error onto its HTTP status and problem type.
//
// Order matters where the errors nest: ErrMediaTypeMismatch wraps
// ErrUnsupportedMedia, and the more specific of the two must be tested first.
func classify(err error) (status int, slug string) {
	switch {
	case errors.Is(err, ErrRateLimited):
		return http.StatusTooManyRequests, dto.ProblemRateLimited
	case errors.Is(err, domain.ErrNotFound):
		return http.StatusNotFound, dto.ProblemNotFound
	case errors.Is(err, domain.ErrPayloadTooLarge):
		return http.StatusRequestEntityTooLarge, dto.ProblemPayloadTooLarge
	case errors.Is(err, domain.ErrMediaTypeMismatch):
		return http.StatusUnprocessableEntity, dto.ProblemUnprocessable
	case errors.Is(err, domain.ErrUnsupportedMedia):
		return http.StatusUnsupportedMediaType, dto.ProblemUnsupportedType
	case errors.Is(err, domain.ErrValidation):
		return http.StatusBadRequest, dto.ProblemValidation
	case errors.Is(err, domain.ErrInvalidTransition):
		return http.StatusConflict, dto.ProblemConflict
	case errors.Is(err, service.ErrNotEnqueued):
		return http.StatusServiceUnavailable, dto.ProblemUnavailable
	default:
		return http.StatusInternalServerError, dto.ProblemInternal
	}
}

// detailOf decides how much of an error the client may read. A recognised
// failure explains itself; an unexpected one is summarised, since its message
// can carry a DSN, a bucket name or a stack of internal wrappers.
func detailOf(err error, status int) string {
	if status >= http.StatusInternalServerError {
		return "The request could not be processed. Quote the trace id when reporting this."
	}
	return err.Error()
}

// traceContextKey addresses the captured trace id inside the Gin context.
const traceContextKey = "payload.trace_id"

// CaptureTrace copies the trace id into the Gin context, and must be
// installed directly after the tracing middleware.
//
// It exists for one case: otelgin restores the pre-span request context in a
// deferred call, which also runs while a panic unwinds. By the time the
// recovery middleware — the outermost one — sees the request, the span is
// gone from its context and the 500 would go out without a trace id, exactly
// when a trace is most wanted. The Gin context is the same object throughout
// the chain and survives that unwinding.
func CaptureTrace() gin.HandlerFunc {
	return func(c *gin.Context) {
		if sc := trace.SpanContextFromContext(c.Request.Context()); sc.IsValid() {
			c.Set(traceContextKey, sc.TraceID().String())
		}
		c.Next()
	}
}

// traceIDOf returns the trace the request is being served in, falling back to
// the captured one when the context no longer carries the span.
func traceIDOf(c *gin.Context) string {
	if sc := trace.SpanContextFromContext(c.Request.Context()); sc.IsValid() {
		return sc.TraceID().String()
	}
	return c.GetString(traceContextKey)
}
