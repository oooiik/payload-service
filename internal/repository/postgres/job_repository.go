package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/oooiik/payload-service/internal/domain"
)

// uniqueViolation is the PostgreSQL SQLSTATE for a unique constraint breach.
const uniqueViolation = "23505"

// idempotencyKeyConstraint is the constraint backing jobs.idempotency_key,
// named by PostgreSQL's <table>_<column>_key convention.
const idempotencyKeyConstraint = "jobs_idempotency_key_key"

// JobRepository stores jobs and their audit trail in PostgreSQL.
//
// The consuming packages declare the interface they need over it; this type
// stays concrete on purpose.
type JobRepository struct {
	db *gorm.DB
}

// NewJobRepository builds a repository over an open GORM connection.
func NewJobRepository(db *gorm.DB) *JobRepository {
	return &JobRepository{db: db}
}

// Cursor is the paging position of a listing. It lives in domain, so the
// service layer can build one without importing the persistence package; the
// alias keeps the repository's own vocabulary readable.
type Cursor = domain.Cursor

// ListFilter narrows and paginates a job listing. Like Cursor, it is owned by
// the domain package.
type ListFilter = domain.ListFilter

// Create inserts a new job and fills the server-generated columns back into
// the passed job. A clash on the idempotency key is reported as
// domain.ErrDuplicateIdempotencyKey so the API can answer with the existing
// job instead of a conflict.
func (r *JobRepository) Create(ctx context.Context, job *domain.Job) error {
	model := fromDomainJob(*job)

	if err := r.db.WithContext(ctx).Create(&model).Error; err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) &&
			pgErr.Code == uniqueViolation &&
			pgErr.ConstraintName == idempotencyKeyConstraint {
			return fmt.Errorf("postgres: create job: %w", domain.ErrDuplicateIdempotencyKey)
		}
		return fmt.Errorf("postgres: create job: %w", err)
	}

	*job = toDomainJob(model)
	return nil
}

// GetByID loads a job by its identifier.
func (r *JobRepository) GetByID(ctx context.Context, id uuid.UUID) (domain.Job, error) {
	var model jobModel
	err := r.db.WithContext(ctx).Where("id = ?", id).Take(&model).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return domain.Job{}, fmt.Errorf("postgres: get job %s: %w", id, domain.ErrNotFound)
		}
		return domain.Job{}, fmt.Errorf("postgres: get job %s: %w", id, err)
	}
	return toDomainJob(model), nil
}

// GetByIdempotencyKey loads the job a client's Idempotency-Key already
// produced, if any.
func (r *JobRepository) GetByIdempotencyKey(ctx context.Context, key string) (domain.Job, error) {
	var model jobModel
	err := r.db.WithContext(ctx).Where("idempotency_key = ?", key).Take(&model).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return domain.Job{}, fmt.Errorf("postgres: get job by idempotency key: %w", domain.ErrNotFound)
		}
		return domain.Job{}, fmt.Errorf("postgres: get job by idempotency key: %w", err)
	}
	return toDomainJob(model), nil
}

// List returns one page of jobs, newest first, together with the cursor of
// the next page. A nil cursor means the listing is exhausted.
func (r *JobRepository) List(ctx context.Context, filter ListFilter) ([]domain.Job, *Cursor, error) {
	if filter.Limit <= 0 {
		return nil, nil, fmt.Errorf("postgres: list jobs: limit %d must be positive: %w",
			filter.Limit, domain.ErrValidation)
	}

	q := r.db.WithContext(ctx).Model(&jobModel{})
	if filter.Status != nil {
		q = q.Where("status = ?", string(*filter.Status))
	}
	if filter.Type != nil {
		q = q.Where("type = ?", string(*filter.Type))
	}
	if filter.After != nil {
		// Row-value comparison keeps the keyset seek on the
		// (created_at DESC, id DESC) ordering in a single index range.
		q = q.Where("(created_at, id) < (?, ?)", filter.After.CreatedAt, filter.After.ID)
	}

	// One row beyond the page tells us whether a next page exists without a
	// second COUNT query.
	var models []jobModel
	if err := q.Order("created_at DESC, id DESC").Limit(filter.Limit + 1).Find(&models).Error; err != nil {
		return nil, nil, fmt.Errorf("postgres: list jobs: %w", err)
	}

	var next *Cursor
	if len(models) > filter.Limit {
		models = models[:filter.Limit]
		last := models[len(models)-1]
		next = &Cursor{CreatedAt: last.CreatedAt, ID: last.ID}
	}

	jobs := make([]domain.Job, 0, len(models))
	for _, m := range models {
		jobs = append(jobs, toDomainJob(m))
	}
	return jobs, next, nil
}

// ListEvents returns a job's audit trail in chronological order.
func (r *JobRepository) ListEvents(ctx context.Context, jobID uuid.UUID) ([]domain.JobEvent, error) {
	var models []jobEventModel
	err := r.db.WithContext(ctx).
		Where("job_id = ?", jobID).
		Order("created_at, id").
		Find(&models).Error
	if err != nil {
		return nil, fmt.Errorf("postgres: list job events: %w", err)
	}

	events := make([]domain.JobEvent, 0, len(models))
	for _, m := range models {
		events = append(events, toDomainEvent(m))
	}
	return events, nil
}

// AppendEvent records an entry in a job's audit trail outside of a status
// change — a failed attempt, say. Status changes write their own event
// atomically and do not need this.
func (r *JobRepository) AppendEvent(ctx context.Context, event *domain.JobEvent) error {
	model := fromDomainEvent(*event)
	if model.TraceID == nil {
		model.TraceID = traceIDFromContext(ctx)
	}
	if err := r.db.WithContext(ctx).Create(&model).Error; err != nil {
		return fmt.Errorf("postgres: append job event: %w", err)
	}
	*event = toDomainEvent(model)
	return nil
}

// MarkProcessing claims a job for a worker, counting the attempt. A job in
// processing may be claimed again: that is a redelivery of work whose worker
// died before it could acknowledge anything, and refusing it would leave the
// row in processing forever (docs/adr/0015). A job that has already reached a
// terminal status is refused with domain.ErrInvalidTransition, and the worker
// acknowledges without reprocessing.
func (r *JobRepository) MarkProcessing(ctx context.Context, id uuid.UUID) error {
	return r.transition(ctx, id, transitionSpec{
		allowedFrom:   []domain.JobStatus{domain.StatusQueued, domain.StatusProcessing},
		to:            domain.StatusProcessing,
		countsAttempt: true,
		updates: map[string]any{
			// COALESCE keeps the first claim's timestamp across retries,
			// so started_at measures the job's real queue wait.
			"started_at": gorm.Expr("COALESCE(started_at, now())"),
		},
	})
}

// MarkSucceeded stores the processor's result and closes the job.
func (r *JobRepository) MarkSucceeded(ctx context.Context, id uuid.UUID, result json.RawMessage) error {
	return r.transition(ctx, id, transitionSpec{
		allowedFrom: []domain.JobStatus{domain.StatusProcessing},
		to:          domain.StatusSucceeded,
		updates: map[string]any{
			"result":      []byte(result),
			"last_error":  nil,
			"finished_at": gorm.Expr("now()"),
		},
	})
}

// MarkQueued returns a job to the queue after a retryable failure, keeping
// the reason for the next attempt's diagnostics.
func (r *JobRepository) MarkQueued(ctx context.Context, id uuid.UUID, reason string) error {
	return r.transition(ctx, id, transitionSpec{
		allowedFrom: []domain.JobStatus{domain.StatusProcessing},
		to:          domain.StatusQueued,
		updates:     map[string]any{"last_error": reason},
		message:     &reason,
	})
}

// MarkFailed closes a job that failed for a reason no retry can fix.
func (r *JobRepository) MarkFailed(ctx context.Context, id uuid.UUID, reason string) error {
	return r.transition(ctx, id, transitionSpec{
		allowedFrom: []domain.JobStatus{domain.StatusProcessing},
		to:          domain.StatusFailed,
		updates: map[string]any{
			"last_error":  reason,
			"finished_at": gorm.Expr("now()"),
		},
		message: &reason,
	})
}

// MarkNotEnqueued closes a job that was stored but never reached the queue,
// because publishing failed after the insert had already committed. Without
// it the job would sit in queued forever with no message to drive it; the
// client sees an explicit failure instead, and POST /jobs/{id}/retry can
// publish it again once the broker is back. See docs/adr/0013.
func (r *JobRepository) MarkNotEnqueued(ctx context.Context, id uuid.UUID, reason string) error {
	return r.transition(ctx, id, transitionSpec{
		allowedFrom: []domain.JobStatus{domain.StatusQueued},
		to:          domain.StatusFailed,
		updates: map[string]any{
			"last_error":  reason,
			"finished_at": gorm.Expr("now()"),
		},
		message: &reason,
	})
}

// MarkDeadLetter closes a job that exhausted its delivery attempts.
func (r *JobRepository) MarkDeadLetter(ctx context.Context, id uuid.UUID, reason string) error {
	return r.transition(ctx, id, transitionSpec{
		allowedFrom: []domain.JobStatus{domain.StatusProcessing},
		to:          domain.StatusDeadLetter,
		updates: map[string]any{
			"last_error":  reason,
			"finished_at": gorm.Expr("now()"),
		},
		message: &reason,
	})
}

// MarkQueuedForRetry revives a terminally failed job, backing
// POST /api/v1/jobs/{id}/retry. The attempt counter is deliberately kept so
// the job's full history stays visible.
func (r *JobRepository) MarkQueuedForRetry(ctx context.Context, id uuid.UUID) error {
	return r.transition(ctx, id, transitionSpec{
		allowedFrom: []domain.JobStatus{domain.StatusFailed, domain.StatusDeadLetter},
		to:          domain.StatusQueued,
		updates: map[string]any{
			"last_error":  nil,
			"finished_at": nil,
		},
	})
}

// UpdateStatus performs an explicit status change, checking that the job is
// in the expected state. It is the general form the Mark* helpers specialise.
func (r *JobRepository) UpdateStatus(ctx context.Context, id uuid.UUID, from, to domain.JobStatus, message *string) error {
	return r.transition(ctx, id, transitionSpec{
		allowedFrom: []domain.JobStatus{from},
		to:          to,
		message:     message,
	})
}

// transitionSpec describes one move through the job state machine.
type transitionSpec struct {
	// allowedFrom are the statuses the move may start from. It also guards
	// the UPDATE, so a concurrent writer cannot slip in between.
	allowedFrom []domain.JobStatus
	to          domain.JobStatus
	// updates are the columns this particular move writes, beyond status
	// and updated_at.
	updates map[string]any
	// countsAttempt raises the attempt counter as part of the move.
	countsAttempt bool
	// message is recorded in the audit trail.
	message *string
}

// transition moves a job to a new status and records the move in
// job_events, both inside one transaction: the audit trail can never
// disagree with the status it describes.
func (r *JobRepository) transition(ctx context.Context, id uuid.UUID, spec transitionSpec) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// The row lock serialises competing workers, so the status read
		// here is the status the UPDATE below will see.
		var current jobModel
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Select("id", "status", "attempts").
			Where("id = ?", id).
			Take(&current).Error
		if err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return fmt.Errorf("postgres: transition job %s: %w", id, domain.ErrNotFound)
			}
			return fmt.Errorf("postgres: lock job %s: %w", id, err)
		}

		from := domain.JobStatus(current.Status)
		if !domain.CanTransition(from, spec.to) {
			return fmt.Errorf("postgres: job %s cannot move %s -> %s: %w",
				id, from, spec.to, domain.ErrInvalidTransition)
		}

		attempt := current.Attempts
		if spec.countsAttempt {
			attempt++
		}

		updates := map[string]any{
			"status":     string(spec.to),
			"updated_at": gorm.Expr("now()"),
		}
		for column, value := range spec.updates {
			updates[column] = value
		}
		if spec.countsAttempt {
			updates["attempts"] = attempt
		}

		// The status predicate repeats the guard in SQL: even without the
		// lock above, a job may only leave a status the move allows.
		res := tx.Model(&jobModel{}).
			Where("id = ? AND status IN ?", id, statusStrings(spec.allowedFrom)).
			Updates(updates)
		if res.Error != nil {
			return fmt.Errorf("postgres: update job %s: %w", id, res.Error)
		}
		if res.RowsAffected == 0 {
			return fmt.Errorf("postgres: job %s is no longer in %v: %w",
				id, spec.allowedFrom, domain.ErrInvalidTransition)
		}

		event := jobEventModel{
			JobID:      id,
			FromStatus: &current.Status,
			ToStatus:   string(spec.to),
			Attempt:    &attempt,
			Message:    spec.message,
			TraceID:    traceIDFromContext(ctx),
		}
		if err := tx.Create(&event).Error; err != nil {
			return fmt.Errorf("postgres: record job event %s: %w", id, err)
		}
		return nil
	})
}

// statusStrings unwraps domain statuses for the SQL driver, which knows
// nothing of the named type.
func statusStrings(statuses []domain.JobStatus) []string {
	out := make([]string, 0, len(statuses))
	for _, s := range statuses {
		out = append(out, string(s))
	}
	return out
}

// traceIDFromContext returns the trace the call happens in, or nil outside of
// a recorded span. Storing it links every state change to its trace in Jaeger.
func traceIDFromContext(ctx context.Context) *string {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return nil
	}
	id := sc.TraceID().String()
	return &id
}
