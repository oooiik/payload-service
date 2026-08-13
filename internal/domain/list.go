package domain

import (
	"time"

	"github.com/google/uuid"
)

// Cursor points at the last job of a page. Ordering is by (created_at, id)
// descending, the id breaking ties between jobs created in the same instant.
// Encoding it for the wire is the HTTP layer's business.
type Cursor struct {
	CreatedAt time.Time
	ID        uuid.UUID
}

// ListFilter narrows and paginates a job listing. A nil filter field means
// "any"; After is the cursor of the previous page.
type ListFilter struct {
	Status *JobStatus
	Type   *PayloadType
	After  *Cursor
	Limit  int
}
