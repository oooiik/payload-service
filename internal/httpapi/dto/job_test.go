package dto_test

import (
	"encoding/base64"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oooiik/payload-service/internal/domain"
	"github.com/oooiik/payload-service/internal/httpapi/dto"
)

const basePath = "/api/v1"

func TestCursorRoundTrip(t *testing.T) {
	// Nanosecond precision matters: two jobs created in the same millisecond
	// must still be ordered, and the cursor is what carries that ordering.
	createdAt := time.Date(2026, 8, 13, 10, 0, 0, 123456789, time.UTC)
	id := uuid.New()

	decodedAt, decodedID, err := dto.DecodeCursor(dto.EncodeCursor(createdAt, id))

	require.NoError(t, err)
	assert.True(t, createdAt.Equal(decodedAt), "want %s, got %s", createdAt, decodedAt)
	assert.Equal(t, id, decodedID)
}

func TestCursorIsOpaqueAndURLSafe(t *testing.T) {
	cursor := dto.EncodeCursor(time.Now().UTC(), uuid.New())

	// It travels in a query string, so it must survive without escaping.
	assert.NotContains(t, cursor, "+")
	assert.NotContains(t, cursor, "/")
	assert.NotContains(t, cursor, "=")
}

func TestDecodeCursorRejectsGarbage(t *testing.T) {
	cases := map[string]string{
		"not base64":        "!!!",
		"no separator":      dto.EncodeCursor(time.Now(), uuid.New())[:4],
		"bad timestamp":     encodeRaw("nonsense|" + uuid.NewString()),
		"bad uuid":          encodeRaw(time.Now().UTC().Format(time.RFC3339Nano) + "|nope"),
		"empty after split": encodeRaw("|"),
	}

	for name, cursor := range cases {
		t.Run(name, func(t *testing.T) {
			_, _, err := dto.DecodeCursor(cursor)

			require.Error(t, err)
			// Every malformed cursor is the client's mistake, never a 500.
			assert.ErrorIs(t, err, domain.ErrValidation)
		})
	}
}

func TestNewJobResponseHidesTheErrorOfARecoveredJob(t *testing.T) {
	reason := "processing backend unavailable"

	// last_error also holds the reason of an attempt that later succeeded;
	// reporting that as the job's error would be misleading.
	succeeded := dto.NewJobResponse(domain.Job{
		ID: uuid.New(), Type: domain.PayloadTypeText, Status: domain.StatusSucceeded, LastError: &reason,
	}, basePath)
	assert.Nil(t, succeeded.Error)

	failed := dto.NewJobResponse(domain.Job{
		ID: uuid.New(), Type: domain.PayloadTypeText, Status: domain.StatusFailed, LastError: &reason,
	}, basePath)
	require.NotNil(t, failed.Error)
	assert.Equal(t, reason, *failed.Error)
}

func TestNewJobResponseSerialisesAnAbsentResultAsNull(t *testing.T) {
	resp := dto.NewJobResponse(domain.Job{
		ID: uuid.New(), Type: domain.PayloadTypeText, Status: domain.StatusQueued,
	}, basePath)

	encoded, err := json.Marshal(resp)
	require.NoError(t, err)

	var decoded map[string]any
	require.NoError(t, json.Unmarshal(encoded, &decoded))
	// The field is present and null, so a polling client can tell "not ready"
	// from "field missing".
	value, ok := decoded["result"]
	require.True(t, ok)
	assert.Nil(t, value)
}

func TestNewJobResponseLinksDownloadOnlyForAFile(t *testing.T) {
	key := "payloads/2026/08/13/x.png"
	withFile := dto.NewJobResponse(domain.Job{
		ID: uuid.New(), Type: domain.PayloadTypeImage, Status: domain.StatusSucceeded, ObjectKey: &key,
	}, basePath)
	assert.Equal(t, withFile.Links.Self+"/download", withFile.Links.Download)

	textOnly := dto.NewJobResponse(domain.Job{
		ID: uuid.New(), Type: domain.PayloadTypeText, Status: domain.StatusSucceeded,
	}, basePath)
	assert.Empty(t, textOnly.Links.Download)
	assert.Nil(t, textOnly.File)
}

func TestNewProblemBuildsTheTypeURI(t *testing.T) {
	problem := dto.NewProblem("https://docs.example.com/errors/", dto.ProblemNotFound, 404, "no such job")

	// A trailing slash on the base must not produce a doubled one.
	assert.Equal(t, "https://docs.example.com/errors/job-not-found", problem.Type)
	assert.Equal(t, "Not Found", problem.Title)
	assert.Equal(t, 404, problem.Status)
}

// encodeRaw builds a cursor out of an arbitrary payload, for the decoder's
// failure cases.
func encodeRaw(raw string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}
