// Package postgres is the PostgreSQL-backed persistence layer: the GORM row
// models, their mapping onto the domain types, and the job repository. It is
// the only package aware of the database schema.
package postgres

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"github.com/uptrace/opentelemetry-go-extra/otelgorm"
	gormpostgres "gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"

	"github.com/oooiik/payload-service/internal/config"
)

// Open connects to PostgreSQL, sizes the connection pool from the
// configuration and verifies the connection before returning. Every pool
// parameter comes from config — nothing is hardcoded here.
func Open(ctx context.Context, cfg config.PostgresConfig) (*gorm.DB, error) {
	db, err := gorm.Open(gormpostgres.Open(cfg.DSN), &gorm.Config{
		// Query logging is left to the OpenTelemetry plugin below; GORM's own
		// logger only reports problems.
		Logger: gormlogger.Default.LogMode(gormlogger.Warn),
		// The schema is owned by the migrations, so GORM never needs to
		// inspect it to build DDL.
		DisableAutomaticPing: true,
	})
	if err != nil {
		return nil, fmt.Errorf("postgres: open: %w", err)
	}

	// One span per statement, continuing whatever trace the caller's context
	// carries — which is what puts db.jobs.insert under the API's server span
	// and db.jobs.update_result under the worker's job.process
	// (SYSTEM_DESIGN.md 9.2). The statement text is recorded, its parameters
	// are not: a payload must not reach a trace any more than it may reach a
	// log (invariant 10). See docs/adr/0016.
	if pluginErr := db.Use(otelgorm.NewPlugin(
		otelgorm.WithDBName(dbNameFromDSN(cfg.DSN)),
		otelgorm.WithoutQueryVariables(),
		// The pool is already reported as db_connections_in_use
		// (SYSTEM_DESIGN.md 9.3); the plugin's own set would be a second,
		// differently named copy of the same numbers.
		otelgorm.WithoutMetrics(),
	)); pluginErr != nil {
		return nil, fmt.Errorf("postgres: install tracing plugin: %w", pluginErr)
	}

	sqlDB, err := db.DB()
	if err != nil {
		return nil, fmt.Errorf("postgres: unwrap sql.DB: %w", err)
	}
	sqlDB.SetMaxOpenConns(cfg.MaxOpenConns)
	sqlDB.SetMaxIdleConns(cfg.MaxIdleConns)
	sqlDB.SetConnMaxLifetime(cfg.ConnMaxLifetime)

	if err := sqlDB.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("postgres: ping: %w", err)
	}
	return db, nil
}

// dbNameFromDSN pulls the database name out of the DSN so a span says which
// database it touched. It is a label, not a connection parameter: a DSN in a
// form this cannot read costs the attribute and nothing else, so a parse
// failure is answered with an empty name rather than a refusal to start.
func dbNameFromDSN(dsn string) string {
	u, err := url.Parse(dsn)
	if err != nil {
		return ""
	}
	return strings.TrimPrefix(u.Path, "/")
}

// ConnectionsInUse reports how many pooled connections are currently checked
// out, backing the db_connections_in_use gauge.
func ConnectionsInUse(db *gorm.DB) int64 {
	sqlDB, err := db.DB()
	if err != nil {
		return 0
	}
	return int64(sqlDB.Stats().InUse)
}

// Close releases the connection pool.
func Close(db *gorm.DB) error {
	sqlDB, err := db.DB()
	if err != nil {
		return fmt.Errorf("postgres: unwrap sql.DB: %w", err)
	}
	if err := sqlDB.Close(); err != nil {
		return fmt.Errorf("postgres: close: %w", err)
	}
	return nil
}

// Ping reports whether the database answers, backing the /readyz probe.
func Ping(ctx context.Context, db *gorm.DB) error {
	sqlDB, err := db.DB()
	if err != nil {
		return fmt.Errorf("postgres: unwrap sql.DB: %w", err)
	}
	if err := sqlDB.PingContext(ctx); err != nil {
		return fmt.Errorf("postgres: ping: %w", err)
	}
	return nil
}
