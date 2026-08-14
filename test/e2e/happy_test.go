//go:build e2e

package e2e

import (
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Scenarios 1–3 of SYSTEM_DESIGN.md 12: the three payload kinds that must
// travel the whole path — API → S3 → JetStream → worker → processor — and
// come back as a result the client can read.

// TestScenario01TextPayloadSucceeds covers scenario 1: a text payload posted
// as JSON reaches succeeded and carries the processor's answer.
func TestScenario01TextPayloadSucceeds(t *testing.T) {
	ctx := t.Context()
	client := newAPIClient(testStack.apiURL)

	resp := client.createText(ctx, t, "payload-service e2e: текстовая задача")
	require.Equalf(t, http.StatusAccepted, resp.status, "body: %s", resp.body)

	var accepted job
	resp.decode(t, &accepted)
	require.NotEmpty(t, accepted.ID)
	assert.Equal(t, "text", accepted.Type)
	assert.Equal(t, statusQueued, accepted.Status)

	finished := client.waitForStatus(ctx, t, accepted.ID, time.Minute, statusSucceeded)

	assert.Equal(t, 1, finished.Attempts, "a run with every MOCK_*_RATE at zero must not retry")
	assert.Nil(t, finished.File, "a text payload has no stored file")
	assert.NotNil(t, finished.StartedAt)
	assert.NotNil(t, finished.FinishedAt)

	// The text stub answers with a sentiment document (SYSTEM_DESIGN.md 8.2).
	assert.NotEmpty(t, resultField(t, finished, "sentiment"))
	assert.NotEmpty(t, resultField(t, finished, "language"))
}

// TestScenario02ImageSucceedsWithLabels covers scenario 2: an uploaded image
// reaches succeeded and its result contains labels.
func TestScenario02ImageSucceedsWithLabels(t *testing.T) {
	ctx := t.Context()
	client := newAPIClient(testStack.apiURL)

	path := fixture(t, "sample.jpg")
	stat, err := os.Stat(path)
	require.NoError(t, err)

	resp := client.createFile(ctx, t, path, "image/jpeg")
	require.Equalf(t, http.StatusAccepted, resp.status, "body: %s", resp.body)

	var accepted job
	resp.decode(t, &accepted)
	assert.Equal(t, "image", accepted.Type)

	finished := client.waitForStatus(ctx, t, accepted.ID, time.Minute, statusSucceeded)

	require.NotNil(t, finished.File)
	assert.Equal(t, "sample.jpg", finished.File.OriginalFilename)
	assert.Equal(t, "image/jpeg", finished.File.ContentType)
	assert.Equal(t, stat.Size(), finished.File.SizeBytes)
	assert.Len(t, finished.File.ChecksumSHA256, 64, "sha-256 is computed while the file streams to S3")

	labels, ok := resultField(t, finished, "labels").([]any)
	require.Truef(t, ok, "labels is not an array: %s", finished.Result)
	assert.NotEmpty(t, labels)

	// The download redirect is part of the same happy path: the presigned URL
	// must be signed for a host that is reachable from outside the network.
	dl := client.get(ctx, t, testStack.apiURL+finished.Links.Download)
	assert.Equal(t, http.StatusOK, dl.status)
	assert.Len(t, dl.body, int(stat.Size()), "the downloaded file must be byte-identical in size")
}

// TestDocumentPayloadsSucceed is not one of the ten scenarios, but the fourth
// payload type of SYSTEM_DESIGN.md 8.2 deserves the same proof — and it is
// what keeps the document fixtures honest.
//
// Both files land in the same group by different routes: the PDF is
// recognised by its magic bytes, while plain text is what the sniffer calls
// text/plain and the whitelist counts as a document (docs/adr/0012).
func TestDocumentPayloadsSucceed(t *testing.T) {
	ctx := t.Context()
	client := newAPIClient(testStack.apiURL)

	for _, tc := range []struct {
		name         string
		fixture      string
		declaredType string
	}{
		{name: "pdf", fixture: "sample.pdf", declaredType: "application/pdf"},
		{name: "plain text file", fixture: "sample.txt", declaredType: "text/plain"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp := client.createFile(ctx, t, fixture(t, tc.fixture), tc.declaredType)
			require.Equalf(t, http.StatusAccepted, resp.status, "body: %s", resp.body)

			var accepted job
			resp.decode(t, &accepted)
			require.Equal(t, "document", accepted.Type)

			finished := client.waitForStatus(ctx, t, accepted.ID, time.Minute, statusSucceeded)
			assert.Equal(t, 1, finished.Attempts)
			// The document stub answers with a page count and extracted text.
			assert.NotEmpty(t, resultField(t, finished, "pages"))
		})
	}
}

// TestScenario03VideoSucceedsAfterLongProcessing covers scenario 3: a video
// takes seconds to process, and the delivery survives it.
//
// The attempt count is the real assertion here. The effective ack window of
// the e2e contour is the first backoff entry — two seconds — while the video
// stub answers in about five. Without the heartbeat of docs/adr/0011 the
// message would be redelivered mid-processing and the count would climb.
func TestScenario03VideoSucceedsAfterLongProcessing(t *testing.T) {
	ctx := t.Context()
	client := newAPIClient(testStack.apiURL)

	resp := client.createFile(ctx, t, fixture(t, "sample.mp4"), "video/mp4")
	require.Equalf(t, http.StatusAccepted, resp.status, "body: %s", resp.body)

	var accepted job
	resp.decode(t, &accepted)
	assert.Equal(t, "video", accepted.Type)

	finished := client.waitForStatus(ctx, t, accepted.ID, 2*time.Minute, statusSucceeded)

	assert.Equal(t, 1, finished.Attempts, "the heartbeat must keep the delivery alive for the whole job")
	require.NotNil(t, finished.StartedAt)
	require.NotNil(t, finished.FinishedAt)
	assert.Greater(t, finished.FinishedAt.Sub(*finished.StartedAt), 2*time.Second,
		"the video stub is the slow one — a fast answer means the payload was not classified as video")

	assert.NotEmpty(t, resultField(t, finished, "codec"))
	assert.NotEmpty(t, resultField(t, finished, "duration_sec"))
}
