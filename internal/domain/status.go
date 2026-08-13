package domain

// allowedTransitions is the job state machine of SYSTEM_DESIGN.md section 5.3.
//
// Four moves are not drawn in that diagram. The two back to queued from the
// terminal failure states are required by POST /api/v1/jobs/{id}/retry
// (section 6.1), which restarts a failed or dead-lettered job by hand. The
// move from queued straight to failed is the compensation for a job that was
// persisted but never made it into the queue — see docs/adr/0013. The one
// self-transition, processing → processing, is how a redelivery reclaims a job
// whose worker died mid-flight: without it the row would stay in processing
// forever while the broker keeps redelivering — see docs/adr/0015.
//
// Succeeded is final: an at-least-once redelivery must never reprocess a
// finished job.
var allowedTransitions = map[JobStatus][]JobStatus{
	StatusQueued:     {StatusProcessing, StatusFailed},
	StatusProcessing: {StatusProcessing, StatusSucceeded, StatusQueued, StatusFailed, StatusDeadLetter},
	StatusSucceeded:  {},
	StatusFailed:     {StatusQueued},
	StatusDeadLetter: {StatusQueued},
}

// CanTransition reports whether a job may move from one status to another.
// It is the single source of truth for the lifecycle; the repository consults
// it before writing and additionally constrains the UPDATE on the current
// status, so a lost race between two workers can never corrupt the state.
func CanTransition(from, to JobStatus) bool {
	for _, next := range allowedTransitions[from] {
		if next == to {
			return true
		}
	}
	return false
}

// IsTerminal reports whether a status ends the automatic lifecycle. Terminal
// jobs are only revived by an explicit retry request.
func IsTerminal(s JobStatus) bool {
	switch s {
	case StatusSucceeded, StatusFailed, StatusDeadLetter:
		return true
	default:
		return false
	}
}
