// Package migrations embeds the SQL schema migrations and applies them from
// Go code. The same files are also mounted into the golang-migrate container
// used by `make migrate-up` in Compose and by the Helm pre-upgrade hook, so
// production and integration tests always run the identical schema.
package migrations

import (
	"database/sql"
	"embed"
	"errors"
	"fmt"

	"github.com/golang-migrate/migrate/v4"
	pgxdriver "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the "pgx/v5" database/sql driver
)

// FS holds the versioned migration files. golang-migrate pairs each
// NNNNNN_name.up.sql with its .down.sql counterpart.
//
//go:embed *.sql
var FS embed.FS

// Up applies every pending migration to the database at dsn. An already
// up-to-date database is not an error.
func Up(dsn string) error {
	return run(dsn, func(m *migrate.Migrate) error { return m.Up() })
}

// Down rolls every migration back, leaving an empty schema. It exists for
// tests and for `make migrate-down`; production rollbacks step one version at
// a time through the CLI.
func Down(dsn string) error {
	return run(dsn, func(m *migrate.Migrate) error { return m.Down() })
}

// run wires the embedded source to the database and executes one migration
// command, always releasing both halves of the connection afterwards.
func run(dsn string, cmd func(*migrate.Migrate) error) error {
	source, err := iofs.New(FS, ".")
	if err != nil {
		return fmt.Errorf("migrations: open embedded source: %w", err)
	}

	// The driver is built from an explicit *sql.DB rather than from the DSN
	// so that the same postgres:// URL used everywhere else in the config
	// works here too — migrate would otherwise demand its own pgx5:// scheme.
	db, err := sql.Open("pgx/v5", dsn)
	if err != nil {
		return fmt.Errorf("migrations: open database: %w", err)
	}
	defer func() { _ = db.Close() }()

	driver, err := pgxdriver.WithInstance(db, &pgxdriver.Config{})
	if err != nil {
		return fmt.Errorf("migrations: init driver: %w", err)
	}

	m, err := migrate.NewWithInstance("iofs", source, "postgres", driver)
	if err != nil {
		return fmt.Errorf("migrations: init migrator: %w", err)
	}

	if err := cmd(m); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return fmt.Errorf("migrations: apply: %w", err)
	}
	return nil
}
