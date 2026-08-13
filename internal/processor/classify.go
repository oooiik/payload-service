package processor

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/oooiik/payload-service/internal/domain"
)

// errSnippetLen bounds how much of a failed response body is quoted in the
// error. It shapes a message — one that ends up in jobs.last_error and in a
// log line — rather than the behaviour of a request, which is why it is a
// constant here and not another environment variable.
const errSnippetLen = 256

// classifyStatus turns a non-2xx answer into a domain error, following the
// table in SYSTEM_DESIGN.md 4.2.
//
// Retryable: 5xx (the service is having a bad moment) and 429 (it is asking us
// to slow down). Everything else the processing service answers is its verdict
// on this payload, and repeating the same payload cannot change it.
//
// The 429 exception is checked before the 4xx rule, so the order of these
// cases is the rule itself, not a style choice.
func classifyStatus(status int, body []byte) error {
	kind := domain.ErrNonRetryable
	switch {
	case status == http.StatusTooManyRequests:
		kind = domain.ErrRetryable
	case status >= http.StatusInternalServerError:
		kind = domain.ErrRetryable
	}

	if snippet := snippet(body); snippet != "" {
		return fmt.Errorf("processor: service answered %d: %s: %w", status, snippet, kind)
	}
	return fmt.Errorf("processor: service answered %d: %w", status, kind)
}

// classifyTransport turns a failed round trip into a domain error.
//
// Every transport failure is retryable: a refused connection, a reset, a DNS
// hiccup and an expired client timeout all describe the moment, not the
// payload. A cancelled context is retryable too — it means the worker is
// shutting down, and the job must go back to the queue rather than be blamed
// for it.
//
// The one thing that has to be distinguished is which timeout fired: the
// client's own PROCESSOR_TIMEOUT, or the caller's context. Both are reported
// as timeouts, so a reader of jobs.last_error can tell a slow processor from
// a worker that gave up.
func classifyTransport(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("processor: request timed out: %w: %w", err, domain.ErrRetryable)
	case errors.Is(err, context.Canceled) || ctx.Err() != nil:
		return fmt.Errorf("processor: request cancelled: %w: %w", err, domain.ErrRetryable)
	default:
		return fmt.Errorf("processor: call processing service: %w: %w", err, domain.ErrRetryable)
	}
}

// snippet renders the beginning of a response body for an error message: one
// line, bounded length, valid UTF-8. A body is not a secret here — it is the
// processing service's own explanation — but it is untrusted input, so it
// never reaches a log record unshortened or with its newlines intact.
func snippet(body []byte) string {
	text := strings.TrimSpace(string(body))
	if text == "" {
		return ""
	}

	text = strings.NewReplacer("\n", " ", "\r", " ", "\t", " ").Replace(text)
	if len(text) > errSnippetLen {
		text = text[:errSnippetLen]
		// Cutting by bytes can split a multi-byte rune; drop the remains of it
		// so the message stays valid UTF-8.
		for len(text) > 0 && !utf8.ValidString(text) {
			text = text[:len(text)-1]
		}
		text += "…"
	}
	return text
}
