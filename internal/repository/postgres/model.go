package postgres

import (
	"time"

	"github.com/google/uuid"

	"github.com/oooiik/payload-service/internal/domain"
)

// jobModel is the row layout of the jobs table. Column names are spelled out
// rather than derived, so a change to GORM's naming strategy can never drift
// away from the migrations.
//
// created_at and updated_at carry autoCreateTime/autoUpdateTime:false: the
// database clock is the single time source, which keeps the created_at
// ordering used by cursor pagination consistent across API replicas.
type jobModel struct {
	ID               uuid.UUID  `gorm:"column:id;type:uuid;primaryKey;default:gen_random_uuid()"`
	IdempotencyKey   *string    `gorm:"column:idempotency_key"`
	Type             string     `gorm:"column:type;type:payload_type"`
	Status           string     `gorm:"column:status;type:job_status;default:queued"`
	PayloadText      *string    `gorm:"column:payload_text"`
	ObjectKey        *string    `gorm:"column:object_key"`
	OriginalFilename *string    `gorm:"column:original_filename"`
	ContentType      *string    `gorm:"column:content_type"`
	SizeBytes        *int64     `gorm:"column:size_bytes"`
	ChecksumSHA256   *string    `gorm:"column:checksum_sha256"`
	Attempts         int        `gorm:"column:attempts;default:0"`
	MaxAttempts      int        `gorm:"column:max_attempts;default:5"`
	LastError        *string    `gorm:"column:last_error"`
	Result           []byte     `gorm:"column:result;type:jsonb"`
	CreatedAt        time.Time  `gorm:"column:created_at;default:now();autoCreateTime:false"`
	UpdatedAt        time.Time  `gorm:"column:updated_at;default:now();autoUpdateTime:false"`
	StartedAt        *time.Time `gorm:"column:started_at"`
	FinishedAt       *time.Time `gorm:"column:finished_at"`
}

// TableName pins the table, independent of GORM's pluralisation rules.
func (jobModel) TableName() string { return "jobs" }

// jobEventModel is the row layout of the job_events audit table.
type jobEventModel struct {
	ID         int64     `gorm:"column:id;primaryKey;autoIncrement"`
	JobID      uuid.UUID `gorm:"column:job_id;type:uuid"`
	FromStatus *string   `gorm:"column:from_status;type:job_status"`
	ToStatus   string    `gorm:"column:to_status;type:job_status"`
	Attempt    *int      `gorm:"column:attempt"`
	Message    *string   `gorm:"column:message"`
	TraceID    *string   `gorm:"column:trace_id"`
	CreatedAt  time.Time `gorm:"column:created_at;default:now();autoCreateTime:false"`
}

// TableName pins the table, independent of GORM's pluralisation rules.
func (jobEventModel) TableName() string { return "job_events" }

// fromDomainJob maps a domain job onto its row representation.
func fromDomainJob(job domain.Job) jobModel {
	return jobModel{
		ID:               job.ID,
		IdempotencyKey:   job.IdempotencyKey,
		Type:             string(job.Type),
		Status:           string(job.Status),
		PayloadText:      job.PayloadText,
		ObjectKey:        job.ObjectKey,
		OriginalFilename: job.OriginalFilename,
		ContentType:      job.ContentType,
		SizeBytes:        job.SizeBytes,
		ChecksumSHA256:   job.ChecksumSHA256,
		Attempts:         job.Attempts,
		MaxAttempts:      job.MaxAttempts,
		LastError:        job.LastError,
		Result:           job.Result,
		CreatedAt:        job.CreatedAt,
		UpdatedAt:        job.UpdatedAt,
		StartedAt:        job.StartedAt,
		FinishedAt:       job.FinishedAt,
	}
}

// toDomainJob maps a row back onto the domain job.
func toDomainJob(m jobModel) domain.Job {
	return domain.Job{
		ID:               m.ID,
		IdempotencyKey:   m.IdempotencyKey,
		Type:             domain.PayloadType(m.Type),
		Status:           domain.JobStatus(m.Status),
		PayloadText:      m.PayloadText,
		ObjectKey:        m.ObjectKey,
		OriginalFilename: m.OriginalFilename,
		ContentType:      m.ContentType,
		SizeBytes:        m.SizeBytes,
		ChecksumSHA256:   m.ChecksumSHA256,
		Attempts:         m.Attempts,
		MaxAttempts:      m.MaxAttempts,
		LastError:        m.LastError,
		Result:           m.Result,
		CreatedAt:        m.CreatedAt,
		UpdatedAt:        m.UpdatedAt,
		StartedAt:        m.StartedAt,
		FinishedAt:       m.FinishedAt,
	}
}

// fromDomainEvent maps a domain event onto its row representation.
func fromDomainEvent(e domain.JobEvent) jobEventModel {
	var from *string
	if e.FromStatus != nil {
		s := string(*e.FromStatus)
		from = &s
	}
	return jobEventModel{
		ID:         e.ID,
		JobID:      e.JobID,
		FromStatus: from,
		ToStatus:   string(e.ToStatus),
		Attempt:    e.Attempt,
		Message:    e.Message,
		TraceID:    e.TraceID,
		CreatedAt:  e.CreatedAt,
	}
}

// toDomainEvent maps a row back onto the domain event.
func toDomainEvent(m jobEventModel) domain.JobEvent {
	var from *domain.JobStatus
	if m.FromStatus != nil {
		s := domain.JobStatus(*m.FromStatus)
		from = &s
	}
	return domain.JobEvent{
		ID:         m.ID,
		JobID:      m.JobID,
		FromStatus: from,
		ToStatus:   domain.JobStatus(m.ToStatus),
		Attempt:    m.Attempt,
		Message:    m.Message,
		TraceID:    m.TraceID,
		CreatedAt:  m.CreatedAt,
	}
}
