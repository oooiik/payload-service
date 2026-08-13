// Package handler holds the Gin handlers of the REST API. They parse and
// validate what arrives on the wire, hand it to the service layer and render
// what comes back — no business rules, no database, no storage.
package handler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"mime"
	"mime/multipart"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/domain"
	"github.com/oooiik/payload-service/internal/httpapi/dto"
	"github.com/oooiik/payload-service/internal/httpapi/middleware"
	"github.com/oooiik/payload-service/internal/service"
)

// Multipart field names of POST /api/v1/jobs.
const (
	fieldFile = "file"
	fieldText = "text"
)

// IdempotencyKeyHeader carries the client's deduplication token
// (SYSTEM_DESIGN.md 6.5).
const IdempotencyKeyHeader = "Idempotency-Key"

// maxIdempotencyKeyLen bounds what is accepted into the unique index.
const maxIdempotencyKeyLen = 255

// JobService is the slice of the service layer this handler drives. Declared
// here, on the consumer's side.
type JobService interface {
	Create(ctx context.Context, in service.CreateJobInput) (service.CreateResult, error)
	Get(ctx context.Context, id uuid.UUID) (domain.Job, error)
	List(ctx context.Context, filter domain.ListFilter) ([]domain.Job, *domain.Cursor, error)
	DownloadURL(ctx context.Context, id uuid.UUID) (string, error)
	Retry(ctx context.Context, id uuid.UUID) (domain.Job, error)
}

// Jobs serves the job endpoints.
type Jobs struct {
	svc      JobService
	basePath string
	http     config.HTTPConfig
	limits   config.LimitsConfig
	log      *slog.Logger
}

// NewJobs builds the job handler. basePath is the API root the response links
// are rooted at.
func NewJobs(svc JobService, basePath string, httpCfg config.HTTPConfig, limits config.LimitsConfig, log *slog.Logger) *Jobs {
	return &Jobs{svc: svc, basePath: basePath, http: httpCfg, limits: limits, log: log}
}

// Create accepts a payload as either a JSON text document or a multipart
// upload, and answers 202 with the queued job — or 200 with the existing one
// when the Idempotency-Key has been seen before.
func (h *Jobs) Create(c *gin.Context) {
	key, err := idempotencyKey(c)
	if err != nil {
		middleware.Fail(c, err)
		return
	}

	mediaType, _, err := mime.ParseMediaType(c.GetHeader("Content-Type"))
	if err != nil {
		middleware.Fail(c, fmt.Errorf("unreadable Content-Type header: %w", domain.ErrValidation))
		return
	}

	var result service.CreateResult
	switch mediaType {
	case "application/json":
		result, err = h.createFromJSON(c, key)
	case "multipart/form-data":
		result, err = h.createFromMultipart(c, key)
	default:
		err = fmt.Errorf("content type %q is not accepted, use application/json or multipart/form-data: %w",
			mediaType, domain.ErrUnsupportedMedia)
	}
	if err != nil {
		middleware.Fail(c, err)
		return
	}

	// An idempotent replay is not a new acceptance, so it answers 200 rather
	// than 202 (SYSTEM_DESIGN.md 6.5).
	status := http.StatusAccepted
	if result.Existing {
		status = http.StatusOK
	}
	c.JSON(status, dto.NewAcceptedJob(result.Job, h.basePath))
}

// createFromJSON handles the text-only variant.
func (h *Jobs) createFromJSON(c *gin.Context, key string) (service.CreateResult, error) {
	var req dto.CreateJobRequest
	if err := json.NewDecoder(c.Request.Body).Decode(&req); err != nil {
		// The body limit trips inside the decoder, so translate before
		// deciding this was the client's malformed JSON.
		if translated := middleware.TranslateBodyError(h.limits.MaxUploadBytes, err); !errors.Is(translated, err) {
			return service.CreateResult{}, translated
		}
		return service.CreateResult{}, fmt.Errorf("request body is not valid JSON: %w", domain.ErrValidation)
	}

	return h.svc.Create(c.Request.Context(), service.CreateJobInput{
		IdempotencyKey: key,
		Text:           &req.Text,
	})
}

// createFromMultipart handles the file variant. The body is consumed part by
// part through MultipartReader, never through ParseMultipartForm: the latter
// spools the whole upload to a temporary file before the handler sees a byte
// of it.
//
// Parts are read in the order they arrive, so a text part following the file
// is only seen after the upload has finished. That is what CreateJobInput's
// TrailingText is for: the service calls back once the object is stored, and
// the remaining parts are read then.
func (h *Jobs) createFromMultipart(c *gin.Context, key string) (service.CreateResult, error) {
	reader, err := c.Request.MultipartReader()
	if err != nil {
		return service.CreateResult{}, fmt.Errorf("request is not a readable multipart body: %w", domain.ErrValidation)
	}

	var text *string

	for {
		part, err := reader.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return service.CreateResult{}, h.bodyError(err)
		}

		switch part.FormName() {
		case fieldText:
			value, err := h.readTextPart(part)
			if err != nil {
				return service.CreateResult{}, err
			}
			if text != nil {
				return service.CreateResult{}, fmt.Errorf("field %q is repeated: %w", fieldText, domain.ErrValidation)
			}
			text = value

		case fieldFile:
			// Hand the still-unread part straight to the service: from here
			// the bytes go to object storage without a stop in memory.
			return h.svc.Create(c.Request.Context(), service.CreateJobInput{
				IdempotencyKey: key,
				Text:           text,
				File: &service.FileInput{
					Filename:            part.FileName(),
					DeclaredContentType: part.Header.Get("Content-Type"),
					Content:             &translatingReader{r: part, limit: h.limits.MaxUploadBytes},
				},
				TrailingText: h.trailingTextReader(reader, text != nil),
			})

		default:
			// An unknown field is skipped rather than rejected, so a form
			// gaining a field does not break an older server. It still has to
			// be drained for the reader to advance.
			if _, err := io.Copy(io.Discard, part); err != nil {
				return service.CreateResult{}, h.bodyError(err)
			}
		}
	}

	// No file part: this is a text payload sent as multipart.
	return h.svc.Create(c.Request.Context(), service.CreateJobInput{
		IdempotencyKey: key,
		Text:           text,
	})
}

// trailingTextReader returns the callback that drains the parts following the
// file. It reports a text part found there, so the field may sit on either
// side of the upload.
func (h *Jobs) trailingTextReader(reader *multipart.Reader, textAlreadySeen bool) func() (*string, error) {
	return func() (*string, error) {
		var text *string

		for {
			part, err := reader.NextPart()
			if errors.Is(err, io.EOF) {
				return text, nil
			}
			if err != nil {
				return nil, h.bodyError(err)
			}

			switch part.FormName() {
			case fieldText:
				value, err := h.readTextPart(part)
				if err != nil {
					return nil, err
				}
				if text != nil || textAlreadySeen {
					return nil, fmt.Errorf("field %q is repeated: %w", fieldText, domain.ErrValidation)
				}
				text = value

			case fieldFile:
				return nil, fmt.Errorf("only one %q part is accepted: %w", fieldFile, domain.ErrValidation)

			default:
				if _, err := io.Copy(io.Discard, part); err != nil {
					return nil, h.bodyError(err)
				}
			}
		}
	}
}

// readTextPart reads a text field, refusing one over MAX_TEXT_BYTES without
// reading past the limit.
func (h *Jobs) readTextPart(part *multipart.Part) (*string, error) {
	limit := h.limits.MaxTextBytes
	// One byte beyond the limit is enough to prove the limit was exceeded.
	buf, err := io.ReadAll(io.LimitReader(part, limit+1))
	if err != nil {
		return nil, h.bodyError(err)
	}
	if int64(len(buf)) > limit {
		return nil, fmt.Errorf("text field exceeds the limit of %d bytes: %w", limit, domain.ErrPayloadTooLarge)
	}

	value := string(buf)
	return &value, nil
}

// bodyError translates a read failure of the request body.
func (h *Jobs) bodyError(err error) error {
	translated := middleware.TranslateBodyError(h.limits.MaxUploadBytes, err)
	if errors.Is(translated, domain.ErrPayloadTooLarge) {
		return translated
	}
	return fmt.Errorf("could not read the request body: %w: %w", domain.ErrValidation, err)
}

// GetByID returns a job's status and result.
func (h *Jobs) GetByID(c *gin.Context) {
	id, err := pathID(c)
	if err != nil {
		middleware.Fail(c, err)
		return
	}

	job, err := h.svc.Get(c.Request.Context(), id)
	if err != nil {
		middleware.Fail(c, err)
		return
	}

	// An unfinished job tells the poller when to come back
	// (SYSTEM_DESIGN.md 6.3).
	if !domain.IsTerminal(job.Status) {
		c.Writer.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(h.http.PollRetryAfter.Seconds()))))
	}
	c.JSON(http.StatusOK, dto.NewJobResponse(job, h.basePath))
}

// List returns a page of jobs, newest first.
func (h *Jobs) List(c *gin.Context) {
	filter, err := h.listFilter(c)
	if err != nil {
		middleware.Fail(c, err)
		return
	}

	jobs, next, err := h.svc.List(c.Request.Context(), filter)
	if err != nil {
		middleware.Fail(c, err)
		return
	}

	c.JSON(http.StatusOK, dto.NewJobListResponse(jobs, next, h.basePath))
}

// listFilter parses and validates the query parameters of the listing.
func (h *Jobs) listFilter(c *gin.Context) (domain.ListFilter, error) {
	var filter domain.ListFilter

	if raw := c.Query("status"); raw != "" {
		status := domain.JobStatus(raw)
		if !status.IsValid() {
			return filter, fmt.Errorf("unknown status %q: %w", raw, domain.ErrValidation)
		}
		filter.Status = &status
	}
	if raw := c.Query("type"); raw != "" {
		payloadType := domain.PayloadType(raw)
		if !payloadType.IsValid() {
			return filter, fmt.Errorf("unknown type %q: %w", raw, domain.ErrValidation)
		}
		filter.Type = &payloadType
	}
	if raw := c.Query("limit"); raw != "" {
		limit, err := strconv.Atoi(raw)
		if err != nil || limit <= 0 {
			return filter, fmt.Errorf("limit %q must be a positive integer: %w", raw, domain.ErrValidation)
		}
		filter.Limit = limit
	}
	if raw := c.Query("cursor"); raw != "" {
		createdAt, id, err := dto.DecodeCursor(raw)
		if err != nil {
			return filter, err
		}
		filter.After = &domain.Cursor{CreatedAt: createdAt, ID: id}
	}

	return filter, nil
}

// Download redirects to a short-lived presigned URL of the job's file.
func (h *Jobs) Download(c *gin.Context) {
	id, err := pathID(c)
	if err != nil {
		middleware.Fail(c, err)
		return
	}

	url, err := h.svc.DownloadURL(c.Request.Context(), id)
	if err != nil {
		middleware.Fail(c, err)
		return
	}

	// 302 rather than 307: the client follows with a GET to the storage, and
	// the signed URL is valid only for that.
	c.Redirect(http.StatusFound, url)
}

// Retry re-enqueues a job that ended in failed or dead_letter.
func (h *Jobs) Retry(c *gin.Context) {
	id, err := pathID(c)
	if err != nil {
		middleware.Fail(c, err)
		return
	}

	job, err := h.svc.Retry(c.Request.Context(), id)
	if err != nil {
		middleware.Fail(c, err)
		return
	}
	c.JSON(http.StatusAccepted, dto.NewAcceptedJob(job, h.basePath))
}

// pathID parses the job id out of the route.
func pathID(c *gin.Context) (uuid.UUID, error) {
	raw := c.Param("id")
	id, err := uuid.Parse(raw)
	if err != nil {
		return uuid.Nil, fmt.Errorf("job id %q is not a valid uuid: %w", raw, domain.ErrValidation)
	}
	return id, nil
}

// idempotencyKey reads and validates the deduplication header.
func idempotencyKey(c *gin.Context) (string, error) {
	key := strings.TrimSpace(c.GetHeader(IdempotencyKeyHeader))
	if len(key) > maxIdempotencyKeyLen {
		return "", fmt.Errorf("%s must not exceed %d characters: %w",
			IdempotencyKeyHeader, maxIdempotencyKeyLen, domain.ErrValidation)
	}
	return key, nil
}

// translatingReader turns the body-limit failure raised deep inside a
// streaming upload into the domain error the API answers 413 with. Without
// it the storage client's wrapper would reach the classifier as an unknown
// failure and become a 500.
type translatingReader struct {
	r     io.Reader
	limit int64
}

func (t *translatingReader) Read(p []byte) (int, error) {
	n, err := t.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		return n, middleware.TranslateBodyError(t.limit, err)
	}
	return n, err
}
