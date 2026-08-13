//go:build integration

package migrations_test

import (
	"context"
	"database/sql"
	"log"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	_ "github.com/jackc/pgx/v5/stdlib" // registers the "pgx/v5" database/sql driver

	"github.com/oooiik/payload-service/internal/testsupport"
	"github.com/oooiik/payload-service/migrations"
)

var testDSN string

func TestMain(m *testing.M) {
	dsn, stop, err := testsupport.StartPostgres(context.Background())
	if err != nil {
		log.Fatalf("start postgres: %v", err)
	}
	testDSN = dsn

	code := m.Run()

	stop()
	os.Exit(code)
}

// The schema must survive the full cycle an operator can trigger: apply,
// roll back, apply again. A down migration that leaves an enum behind would
// break the next up with "type already exists".
func TestUpDownUp(t *testing.T) {
	db, err := sql.Open("pgx/v5", testDSN)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	require.NoError(t, migrations.Up(testDSN))
	assertSchemaPresent(t, db, true)

	require.NoError(t, migrations.Down(testDSN))
	assertSchemaPresent(t, db, false)

	require.NoError(t, migrations.Up(testDSN))
	assertSchemaPresent(t, db, true)

	// Re-applying an up-to-date schema is a no-op, not an error: the
	// migration job runs before every deploy.
	require.NoError(t, migrations.Up(testDSN))

	t.Cleanup(func() { _ = migrations.Down(testDSN) })
}

// assertSchemaPresent checks the objects both migrations create.
func assertSchemaPresent(t *testing.T, db *sql.DB, want bool) {
	t.Helper()

	for _, table := range []string{"jobs", "job_events"} {
		assert.Equal(t, want, tableExists(t, db, table), "table %s", table)
	}
	for _, enum := range []string{"job_status", "payload_type"} {
		assert.Equal(t, want, enumExists(t, db, enum), "enum %s", enum)
	}
}

func tableExists(t *testing.T, db *sql.DB, name string) bool {
	t.Helper()
	var exists bool
	require.NoError(t, db.QueryRow(
		`SELECT to_regclass('public.' || $1) IS NOT NULL`, name,
	).Scan(&exists))
	return exists
}

func enumExists(t *testing.T, db *sql.DB, name string) bool {
	t.Helper()
	var exists bool
	require.NoError(t, db.QueryRow(
		`SELECT EXISTS (SELECT 1 FROM pg_type WHERE typname = $1)`, name,
	).Scan(&exists))
	return exists
}
