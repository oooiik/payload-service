package domain_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/oooiik/payload-service/internal/domain"
)

func TestJobStatusIsValid(t *testing.T) {
	cases := map[string]struct {
		status domain.JobStatus
		want   bool
	}{
		"queued":        {domain.StatusQueued, true},
		"processing":    {domain.StatusProcessing, true},
		"succeeded":     {domain.StatusSucceeded, true},
		"failed":        {domain.StatusFailed, true},
		"dead_letter":   {domain.StatusDeadLetter, true},
		"unknown value": {"archived", false},
		"empty":         {"", false},
		"wrong case":    {"QUEUED", false},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.status.IsValid())
		})
	}
}

func TestPayloadTypeIsValid(t *testing.T) {
	cases := map[string]struct {
		payload domain.PayloadType
		want    bool
	}{
		"text":          {domain.PayloadTypeText, true},
		"document":      {domain.PayloadTypeDocument, true},
		"image":         {domain.PayloadTypeImage, true},
		"video":         {domain.PayloadTypeVideo, true},
		"unknown value": {"audio", false},
		"empty":         {"", false},
		"wrong case":    {"Image", false},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.payload.IsValid())
		})
	}
}

// The string forms are the values stored in the PostgreSQL enums and returned
// over the API, so they are part of the contract, not an implementation
// detail.
func TestEnumStringsMatchTheSchema(t *testing.T) {
	assert.Equal(t, "dead_letter", domain.StatusDeadLetter.String())
	assert.Equal(t, "queued", domain.StatusQueued.String())
	assert.Equal(t, "document", domain.PayloadTypeDocument.String())
	assert.Equal(t, "video", domain.PayloadTypeVideo.String())
}
