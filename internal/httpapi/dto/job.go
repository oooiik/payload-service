package dto

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/oooiik/payload-service/internal/domain"
)

// CreateJobRequest is the application/json form of POST /api/v1/jobs, which
// carries a text payload only. A file always arrives as multipart/form-data
// and never passes through this struct.
type CreateJobRequest struct {
	Text string `json:"text"`
}

// JobFile describes the stored payload file of a job.
type JobFile struct {
	OriginalFilename string `json:"original_filename"`
	ContentType      string `json:"content_type"`
	SizeBytes        int64  `json:"size_bytes"`
	ChecksumSHA256   string `json:"checksum_sha256"`
}

// JobLinks are the endpoints related to a job. Download is present only for a
// job that has a file.
type JobLinks struct {
	Self     string `json:"self"`
	Download string `json:"download,omitempty"`
}

// AcceptedJob is the answer to a create request: the identity of the job and
// where to poll it (SYSTEM_DESIGN.md 6.2).
type AcceptedJob struct {
	ID        uuid.UUID `json:"id"`
	Type      string    `json:"type"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
	Links     JobLinks  `json:"links"`
}

// JobResponse is the full representation returned by GET /api/v1/jobs/{id}
// and by the listing (SYSTEM_DESIGN.md 6.3).
//
// Result is a raw JSON document produced by the processing service; it is
// stored and returned verbatim rather than modelled, since its shape depends
// on the payload type. It is null until the job succeeds.
type JobResponse struct {
	ID       uuid.UUID       `json:"id"`
	Type     string          `json:"type"`
	Status   string          `json:"status"`
	Attempts int             `json:"attempts"`
	File     *JobFile        `json:"file,omitempty"`
	Result   json.RawMessage `json:"result"`
	Error    *string         `json:"error,omitempty"`

	CreatedAt  time.Time  `json:"created_at"`
	UpdatedAt  time.Time  `json:"updated_at"`
	StartedAt  *time.Time `json:"started_at,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`

	Links JobLinks `json:"links"`
}

// JobListResponse is one page of jobs. NextCursor is null once the listing is
// exhausted; a client pages by passing it back as the cursor query parameter.
type JobListResponse struct {
	Items      []JobResponse `json:"items"`
	NextCursor *string       `json:"next_cursor"`
}

// NewAcceptedJob builds the create response for a job.
func NewAcceptedJob(job domain.Job, basePath string) AcceptedJob {
	return AcceptedJob{
		ID:        job.ID,
		Type:      job.Type.String(),
		Status:    job.Status.String(),
		CreatedAt: job.CreatedAt,
		Links:     newJobLinks(job, basePath),
	}
}

// NewJobResponse maps a domain job onto its wire representation.
//
// The error field is filled only for a job that ended badly: last_error also
// holds the reason of an attempt that was later retried successfully, and
// reporting that as the job's error would be misleading.
func NewJobResponse(job domain.Job, basePath string) JobResponse {
	resp := JobResponse{
		ID:         job.ID,
		Type:       job.Type.String(),
		Status:     job.Status.String(),
		Attempts:   job.Attempts,
		Result:     job.Result,
		CreatedAt:  job.CreatedAt,
		UpdatedAt:  job.UpdatedAt,
		StartedAt:  job.StartedAt,
		FinishedAt: job.FinishedAt,
		Links:      newJobLinks(job, basePath),
	}

	if job.ObjectKey != nil {
		resp.File = &JobFile{
			OriginalFilename: deref(job.OriginalFilename),
			ContentType:      deref(job.ContentType),
			SizeBytes:        derefInt64(job.SizeBytes),
			ChecksumSHA256:   deref(job.ChecksumSHA256),
		}
	}
	if job.LastError != nil &&
		(job.Status == domain.StatusFailed || job.Status == domain.StatusDeadLetter) {
		resp.Error = job.LastError
	}

	return resp
}

// NewJobListResponse maps a page of jobs, encoding the cursor of the next one.
// A nil cursor means the listing is exhausted.
func NewJobListResponse(jobs []domain.Job, next *domain.Cursor, basePath string) JobListResponse {
	items := make([]JobResponse, 0, len(jobs))
	for _, job := range jobs {
		items = append(items, NewJobResponse(job, basePath))
	}

	resp := JobListResponse{Items: items}
	if next != nil {
		cursor := EncodeCursor(next.CreatedAt, next.ID)
		resp.NextCursor = &cursor
	}
	return resp
}

func newJobLinks(job domain.Job, basePath string) JobLinks {
	self := fmt.Sprintf("%s/jobs/%s", strings.TrimSuffix(basePath, "/"), job.ID)
	links := JobLinks{Self: self}
	if job.ObjectKey != nil {
		links.Download = self + "/download"
	}
	return links
}

// cursorSeparator splits the two ordering keys inside an encoded cursor.
const cursorSeparator = "|"

// EncodeCursor packs the (created_at, id) position of the last row of a page
// into an opaque string. Opaque is the point: the client must not build one
// by hand, so the ordering keys can change without breaking anyone.
func EncodeCursor(createdAt time.Time, id uuid.UUID) string {
	raw := createdAt.UTC().Format(time.RFC3339Nano) + cursorSeparator + id.String()
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

// DecodeCursor unpacks a cursor produced by EncodeCursor. Every malformed
// input is reported as domain.ErrValidation, so the API answers 400 rather
// than leaking a decoding detail.
func DecodeCursor(cursor string) (time.Time, uuid.UUID, error) {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return time.Time{}, uuid.Nil, fmt.Errorf("dto: cursor is not valid base64: %w", domain.ErrValidation)
	}

	createdAt, id, found := strings.Cut(string(raw), cursorSeparator)
	if !found {
		return time.Time{}, uuid.Nil, fmt.Errorf("dto: cursor is malformed: %w", domain.ErrValidation)
	}

	ts, err := time.Parse(time.RFC3339Nano, createdAt)
	if err != nil {
		return time.Time{}, uuid.Nil, fmt.Errorf("dto: cursor timestamp is malformed: %w", domain.ErrValidation)
	}
	parsedID, err := uuid.Parse(id)
	if err != nil {
		return time.Time{}, uuid.Nil, fmt.Errorf("dto: cursor id is malformed: %w", domain.ErrValidation)
	}
	return ts, parsedID, nil
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func derefInt64(v *int64) int64 {
	if v == nil {
		return 0
	}
	return *v
}
