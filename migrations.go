package main

import (
	"context"
	_ "embed"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/001_metrics.sql
var schema string

//go:embed migrations/002_resources.sql
var resourcesSchema string

//go:embed migrations/003_history.sql
var historySchema string

//go:embed migrations/004_buffer_history.sql
var bufferSchema string

//go:embed migrations/005_availability.sql
var availabilitySchema string

//go:embed migrations/006_thresholds.sql
var thresholdSchema string

//go:embed migrations/007_tcp.sql
var tcpSchema string

//go:embed migrations/008_configuration.sql
var configurationSchema string

func migrate(ctx context.Context, db *pgxpool.Pool) error {
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(4102)"); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "CREATE TABLE IF NOT EXISTS migrations(version int PRIMARY KEY)"); err != nil {
			return err
		}
		for i, sql := range []string{schema, resourcesSchema, historySchema, bufferSchema, availabilitySchema, thresholdSchema, tcpSchema, configurationSchema} {
			tag, err := tx.Exec(ctx, "INSERT INTO migrations VALUES($1) ON CONFLICT DO NOTHING", i+1)
			if err != nil {
				return err
			}
			if tag.RowsAffected() > 0 {
				if _, err = tx.Exec(ctx, sql); err != nil {
					return err
				}
			}
		}
		return nil
	})
}
