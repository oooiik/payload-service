package processor

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oooiik/payload-service/internal/domain"
)

func TestClassifyStatus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		status int
		want   error
	}{
		{name: "500 is the processing service having a bad moment", status: 500, want: domain.ErrRetryable},
		{name: "502 from a proxy in front of it", status: 502, want: domain.ErrRetryable},
		{name: "503 is the fail scenario", status: 503, want: domain.ErrRetryable},
		{name: "504 is a gateway timeout", status: 504, want: domain.ErrRetryable},
		{name: "429 asks us to slow down, not to give up", status: 429, want: domain.ErrRetryable},
		{name: "400 is a verdict on the payload", status: 400, want: domain.ErrNonRetryable},
		{name: "404 means the endpoint is not there", status: 404, want: domain.ErrNonRetryable},
		{name: "422 is the reject scenario", status: 422, want: domain.ErrNonRetryable},
		{name: "an unfollowed redirect is not a result", status: 302, want: domain.ErrNonRetryable},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := classifyStatus(tt.status, []byte(`{"error":"nope"}`))
			require.Error(t, err)
			assert.ErrorIs(t, err, tt.want)

			// The two kinds must never both match, or the worker's branches
			// would depend on the order it happens to check them in.
			other := domain.ErrNonRetryable
			if errors.Is(tt.want, domain.ErrNonRetryable) {
				other = domain.ErrRetryable
			}
			assert.NotErrorIs(t, err, other)

			// The service's own explanation has to survive into the message:
			// it is what ends up in jobs.last_error.
			assert.Contains(t, err.Error(), `{"error":"nope"}`)
		})
	}
}

func TestClassifyStatusWithoutBody(t *testing.T) {
	t.Parallel()

	err := classifyStatus(503, nil)
	require.Error(t, err)
	assert.ErrorIs(t, err, domain.ErrRetryable)
	assert.Contains(t, err.Error(), "503")
}

func TestClassifyTransport(t *testing.T) {
	t.Parallel()

	t.Run("an expired client timeout is retryable", func(t *testing.T) {
		t.Parallel()

		err := classifyTransport(context.Background(), context.DeadlineExceeded)
		assert.ErrorIs(t, err, domain.ErrRetryable)
		assert.Contains(t, err.Error(), "timed out")
	})

	t.Run("a cancelled context returns the job to the queue", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := classifyTransport(ctx, context.Canceled)
		assert.ErrorIs(t, err, domain.ErrRetryable)
		assert.Contains(t, err.Error(), "cancelled")
	})

	t.Run("a refused connection is retryable", func(t *testing.T) {
		t.Parallel()

		err := classifyTransport(context.Background(), &net.OpError{Op: "dial", Err: errors.New("connection refused")})
		assert.ErrorIs(t, err, domain.ErrRetryable)
		assert.NotErrorIs(t, err, domain.ErrNonRetryable)
	})
}

func TestSnippet(t *testing.T) {
	t.Parallel()

	t.Run("an empty body yields nothing to quote", func(t *testing.T) {
		t.Parallel()
		assert.Empty(t, snippet([]byte("   \n ")))
	})

	t.Run("newlines never reach a log record", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, "line one line two", snippet([]byte("line one\nline two")))
	})

	t.Run("a long body is cut and marked", func(t *testing.T) {
		t.Parallel()

		got := snippet([]byte(strings.Repeat("x", errSnippetLen*2)))
		assert.Equal(t, strings.Repeat("x", errSnippetLen)+"…", got)
	})

	t.Run("cutting keeps the text valid utf-8", func(t *testing.T) {
		t.Parallel()

		// Multi-byte runes straddle the cut, so a naive slice would leave half
		// of one behind.
		got := snippet([]byte(strings.Repeat("я", errSnippetLen)))
		assert.True(t, strings.HasSuffix(got, "…"))
		assert.True(t, utf8ValidString(strings.TrimSuffix(got, "…")))
	})
}

// utf8ValidString keeps the assertion above readable without importing the
// package into the test's namespace for a single call.
func utf8ValidString(s string) bool {
	for _, r := range s {
		if r == '�' {
			return false
		}
	}
	return true
}
