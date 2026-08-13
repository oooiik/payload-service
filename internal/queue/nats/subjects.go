package nats

import (
	"github.com/oooiik/payload-service/internal/config"
	"github.com/oooiik/payload-service/internal/domain"
)

// Subject tokens appended to the configured prefix.
const (
	processToken = "process"
	dlqToken     = "dlq"
)

// ProcessSubject returns the subject a job of the given type is published to:
// "<prefix>.process.<type>" (SYSTEM_DESIGN.md 7.2). Splitting the work by type
// costs nothing today and leaves room for a consumer per payload type — video
// and text have very different service times.
func ProcessSubject(cfg config.NATSConfig, payloadType domain.PayloadType) string {
	return cfg.SubjectPrefix + "." + processToken + "." + payloadType.String()
}

// ProcessSubjectFilter returns the wildcard the work stream binds to and the
// durable consumer filters on.
func ProcessSubjectFilter(cfg config.NATSConfig) string {
	return cfg.SubjectPrefix + "." + processToken + ".*"
}

// DLQSubject returns the single subject of the dead-letter stream.
func DLQSubject(cfg config.NATSConfig) string {
	return cfg.SubjectPrefix + "." + dlqToken
}
