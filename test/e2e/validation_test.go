//go:build e2e

package e2e

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Scenarios 4, 5 and 8 of SYSTEM_DESIGN.md 12: the requests the API must
// refuse before anything is stored, and the one it must answer twice with the
// same job.

// filler is an endless reader of one repeated byte. It exists so the
// oversized upload streams through the client instead of being held in memory.
type filler struct{ b byte }

func (f filler) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = f.b
	}
	return len(p), nil
}

// TestScenario04OversizedUploadIsRejected covers scenario 4: a file above
// MAX_UPLOAD_BYTES is answered with 413 and never becomes a job.
//
// The e2e contour lowers the limit to 2 MiB (docs/adr/0022); the production
// value of 512 MiB tests the same branch and only costs bandwidth.
func TestScenario04OversizedUploadIsRejected(t *testing.T) {
	ctx := t.Context()
	client := newAPIClient(testStack.apiURL)

	const oversized = 3 << 20 // above the contour's 2 MiB limit
	body := io.LimitReader(filler{b: 'a'}, oversized)

	resp := client.createStream(ctx, t, "oversized.txt", "text/plain", body)
	require.Equalf(t, http.StatusRequestEntityTooLarge, resp.status, "body: %s", resp.body)

	p := resp.problem(t)
	assert.Equal(t, http.StatusRequestEntityTooLarge, p.Status)
	assert.NotEmpty(t, p.TraceID, "every error carries its trace id in the body")
	assert.Equal(t, p.TraceID, resp.headers.Get("X-Trace-Id"), "…and in the header")
}

// TestScenario05UnsupportedMediaIsRejected covers scenario 5: the payload type
// is decided by the magic bytes, and a request the whitelist does not vouch
// for never reaches the queue.
//
// Two different refusals live here, both required by docs/adr/0012: a
// declaration that contradicts the bytes is 422, and a payload nothing
// vouches for is 415.
func TestScenario05UnsupportedMediaIsRejected(t *testing.T) {
	ctx := t.Context()
	client := newAPIClient(testStack.apiURL)

	t.Run("declared type contradicts the bytes", func(t *testing.T) {
		// A JPEG announced as video/mp4: the bytes win, and the mismatch is
		// reported rather than silently reinterpreted.
		resp := client.createFile(ctx, t, fixture(t, "sample.jpg"), "video/mp4")
		require.Equalf(t, http.StatusUnprocessableEntity, resp.status, "body: %s", resp.body)

		p := resp.problem(t)
		assert.Equal(t, http.StatusUnprocessableEntity, p.Status)
		assert.NotEmpty(t, p.TraceID)
		assert.Equal(t, p.TraceID, resp.headers.Get("X-Trace-Id"))
	})

	t.Run("payload type is not whitelisted", func(t *testing.T) {
		// Bytes the sniffer cannot name, declared as something the whitelist
		// does not contain.
		binary := bytes.Repeat([]byte{0x00, 0x01, 0x02, 0x03}, 256)
		resp := client.createStream(ctx, t, "sample.bin", "application/x-msdownload", bytes.NewReader(binary))
		require.Equalf(t, http.StatusUnsupportedMediaType, resp.status, "body: %s", resp.body)

		p := resp.problem(t)
		assert.Equal(t, http.StatusUnsupportedMediaType, p.Status)
		assert.NotEmpty(t, p.TraceID)
	})
}

// TestScenario08IdempotencyKeyReturnsTheSameJob covers scenario 8: repeating a
// create request with the same Idempotency-Key answers 200 with the job that
// already exists, and does not enqueue a second one.
func TestScenario08IdempotencyKeyReturnsTheSameJob(t *testing.T) {
	ctx := t.Context()
	client := newAPIClient(testStack.apiURL)

	key := fmt.Sprintf("e2e-idempotency-%d", time.Now().UnixNano())

	first := client.createText(ctx, t, "идемпотентность: первая попытка", withIdempotencyKey(key))
	require.Equalf(t, http.StatusAccepted, first.status, "body: %s", first.body)
	var created job
	first.decode(t, &created)

	second := client.createText(ctx, t, "идемпотентность: вторая попытка", withIdempotencyKey(key))
	require.Equalf(t, http.StatusOK, second.status, "the repeat must be answered 200: %s", second.body)
	var repeated job
	second.decode(t, &repeated)

	assert.Equal(t, created.ID, repeated.ID, "the repeat must return the job that already exists")

	// The job that was created once is also processed once: a second delivery
	// would show up as a second attempt.
	finished := client.waitForStatus(ctx, t, created.ID, time.Minute, statusSucceeded)
	assert.Equal(t, 1, finished.Attempts)
}
