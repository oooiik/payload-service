//go:build integration

package testsupport

import (
	"context"
	"fmt"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

// Postgres container settings. Integration tests talk to a real PostgreSQL of
// the same major version as production (SYSTEM_DESIGN.md section 2), never to
// a mock or an in-memory substitute.
const (
	postgresImage    = "postgres:16-alpine"
	postgresDatabase = "payloads_test"
	postgresUser     = "test"
	postgresPassword = "test"
)

// StartPostgres boots a throwaway PostgreSQL and returns its DSN along with a
// stop function the caller must invoke. It is meant for TestMain, which owns
// one container per package and cannot use t.Cleanup.
func StartPostgres(ctx context.Context) (dsn string, stop func(), err error) {
	container, err := postgres.Run(ctx, postgresImage,
		postgres.WithDatabase(postgresDatabase),
		postgres.WithUsername(postgresUser),
		postgres.WithPassword(postgresPassword),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		return "", nil, fmt.Errorf("testsupport: start postgres: %w", err)
	}

	stop = func() { _ = testcontainers.TerminateContainer(container) }

	dsn, err = container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		stop()
		return "", nil, fmt.Errorf("testsupport: postgres dsn: %w", err)
	}
	return dsn, stop, nil
}
