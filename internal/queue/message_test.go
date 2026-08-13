package queue_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oooiik/payload-service/internal/domain"
	"github.com/oooiik/payload-service/internal/queue"
)

func ptr[T any](v T) *T { return &v }

func TestJobMessageDedupID(t *testing.T) {
	t.Parallel()

	id := uuid.MustParse("018f4a2e-0000-4000-8000-000000000001")

	tests := []struct {
		name    string
		attempt int
		want    string
	}{
		{
			name:    "first publish is keyed by the job id alone",
			attempt: 0,
			want:    "018f4a2e-0000-4000-8000-000000000001",
		},
		{
			name:    "retry is keyed by job id and attempt so the dedup window does not swallow it",
			attempt: 2,
			want:    "018f4a2e-0000-4000-8000-000000000001:2",
		},
		{
			name:    "a later retry gets its own key",
			attempt: 5,
			want:    "018f4a2e-0000-4000-8000-000000000001:5",
		},
		{
			name:    "a negative attempt cannot widen the key space",
			attempt: -1,
			want:    "018f4a2e-0000-4000-8000-000000000001",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			msg := queue.JobMessage{JobID: id, Attempt: tt.attempt}
			assert.Equal(t, tt.want, msg.DedupID())
		})
	}
}

func TestJobMessageValidate(t *testing.T) {
	t.Parallel()

	valid := queue.JobMessage{
		JobID:      uuid.New(),
		Type:       domain.PayloadTypeText,
		Text:       ptr("hello"),
		EnqueuedAt: time.Now().UTC(),
	}

	tests := []struct {
		name    string
		mutate  func(*queue.JobMessage)
		wantErr error
	}{
		{
			name:   "text payload",
			mutate: func(*queue.JobMessage) {},
		},
		{
			name: "file payload",
			mutate: func(m *queue.JobMessage) {
				m.Type = domain.PayloadTypeImage
				m.Text = nil
				m.ObjectKey = ptr("payloads/2026/08/13/x.jpg")
				m.ContentType = ptr("image/jpeg")
				m.SizeBytes = ptr(int64(1024))
			},
		},
		{
			name:    "missing job id",
			mutate:  func(m *queue.JobMessage) { m.JobID = uuid.Nil },
			wantErr: domain.ErrValidation,
		},
		{
			name:    "unknown type",
			mutate:  func(m *queue.JobMessage) { m.Type = "audio" },
			wantErr: domain.ErrValidation,
		},
		{
			name:    "neither text nor object key",
			mutate:  func(m *queue.JobMessage) { m.Text = nil },
			wantErr: domain.ErrValidation,
		},
		{
			name:    "negative attempt",
			mutate:  func(m *queue.JobMessage) { m.Attempt = -3 },
			wantErr: domain.ErrValidation,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			msg := valid
			tt.mutate(&msg)

			err := msg.Validate()
			if tt.wantErr == nil {
				assert.NoError(t, err)
				return
			}
			assert.ErrorIs(t, err, tt.wantErr)
		})
	}
}

// The wire format is a contract between two services that deploy separately,
// so the field names are pinned by a test rather than by the struct alone.
func TestJobMessageWireFormat(t *testing.T) {
	t.Parallel()

	msg := queue.JobMessage{
		JobID:       uuid.MustParse("018f4a2e-0000-4000-8000-000000000001"),
		Type:        domain.PayloadTypeDocument,
		ObjectKey:   ptr("payloads/2026/08/13/018f4a2e.pdf"),
		ContentType: ptr("application/pdf"),
		SizeBytes:   ptr(int64(204800)),
		EnqueuedAt:  time.Date(2026, 8, 13, 10, 0, 0, 0, time.UTC),
	}

	data, err := queue.Marshal(msg)
	require.NoError(t, err)

	var decoded map[string]any
	require.NoError(t, json.Unmarshal(data, &decoded))

	assert.Equal(t, map[string]any{
		"job_id":       "018f4a2e-0000-4000-8000-000000000001",
		"type":         "document",
		"object_key":   "payloads/2026/08/13/018f4a2e.pdf",
		"content_type": "application/pdf",
		"size_bytes":   float64(204800),
		"text":         nil,
		"enqueued_at":  "2026-08-13T10:00:00Z",
		"attempt":      float64(0),
	}, decoded)

	var round queue.JobMessage
	require.NoError(t, queue.Unmarshal(data, &round))
	assert.Equal(t, msg, round)
}

func TestUnmarshalRejectsGarbage(t *testing.T) {
	t.Parallel()

	var msg queue.JobMessage
	err := queue.Unmarshal([]byte("not json"), &msg)
	assert.Error(t, err)
}
