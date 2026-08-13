package postgres

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"

	"github.com/oooiik/payload-service/internal/domain"
)

func TestJobRoundTripKeepsEveryField(t *testing.T) {
	now := time.Now().UTC()
	key := "idem-1"
	text := "текст для обработки"
	objectKey := "payloads/2026/08/13/018f4a2e.pdf"
	filename := "report.pdf"
	contentType := "application/pdf"
	size := int64(204800)
	checksum := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	lastErr := "processor unavailable"
	started := now.Add(time.Second)
	finished := now.Add(2 * time.Second)

	want := domain.Job{
		ID:               uuid.New(),
		IdempotencyKey:   &key,
		Type:             domain.PayloadTypeDocument,
		Status:           domain.StatusSucceeded,
		PayloadText:      &text,
		ObjectKey:        &objectKey,
		OriginalFilename: &filename,
		ContentType:      &contentType,
		SizeBytes:        &size,
		ChecksumSHA256:   &checksum,
		Attempts:         2,
		MaxAttempts:      5,
		LastError:        &lastErr,
		Result:           json.RawMessage(`{"pages":12}`),
		CreatedAt:        now,
		UpdatedAt:        now,
		StartedAt:        &started,
		FinishedAt:       &finished,
	}

	assert.Equal(t, want, toDomainJob(fromDomainJob(want)))
}

// A text-only job leaves every file column unset; the mapping must not turn
// those nils into empty strings, or the payload_present CHECK constraint and
// the API response shape would both be wrong.
func TestJobRoundTripKeepsNilsNil(t *testing.T) {
	text := "hello"
	want := domain.Job{
		ID:          uuid.New(),
		Type:        domain.PayloadTypeText,
		Status:      domain.StatusQueued,
		PayloadText: &text,
		MaxAttempts: 5,
	}

	got := toDomainJob(fromDomainJob(want))

	assert.Equal(t, want, got)
	assert.Nil(t, got.ObjectKey)
	assert.Nil(t, got.IdempotencyKey)
	assert.Nil(t, got.LastError)
	assert.Nil(t, got.Result)
}

func TestEventRoundTripKeepsEveryField(t *testing.T) {
	from := domain.StatusProcessing
	attempt := 3
	message := "503 from processor"
	traceID := "4bf92f3577b34da6a3ce929d0e0e4736"

	want := domain.JobEvent{
		ID:         42,
		JobID:      uuid.New(),
		FromStatus: &from,
		ToStatus:   domain.StatusDeadLetter,
		Attempt:    &attempt,
		Message:    &message,
		TraceID:    &traceID,
		CreatedAt:  time.Now().UTC(),
	}

	assert.Equal(t, want, toDomainEvent(fromDomainEvent(want)))
}

// The first event of a job has no previous status.
func TestEventRoundTripKeepsNilFromStatus(t *testing.T) {
	want := domain.JobEvent{
		JobID:    uuid.New(),
		ToStatus: domain.StatusQueued,
	}

	got := toDomainEvent(fromDomainEvent(want))

	assert.Equal(t, want, got)
	assert.Nil(t, got.FromStatus)
	assert.Nil(t, got.TraceID)
}

func TestStatusStringsUnwrapsNamedType(t *testing.T) {
	got := statusStrings([]domain.JobStatus{domain.StatusFailed, domain.StatusDeadLetter})
	assert.Equal(t, []string{"failed", "dead_letter"}, got)
}
