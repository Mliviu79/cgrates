// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/cgrates/cgrates/engine"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// StorDBFiles are the files that make the engine's StorDB, in order, as the image keeps them: the stock CDR and
// tariff plan tables, then billing's own changes (billing/engine/postgres.sql).
var StorDBFiles = []string{"create_cdrs_tables.sql", "create_tariffplan_tables.sql", "postgres.sql"}

// PrepareStorDB makes the engine's StorDB once, from the files in dir (StorDBFiles), and records the versions the
// engine checks at start. A StorDB that has its versions table is left as it is: the stock files drop their tables
// before making them, so they never run on a StorDB in use. It returns whether it made the StorDB. Two at once are
// kept apart by a lock held for the whole step.
func PrepareStorDB(ctx context.Context, pool *pgxpool.Pool, dir string) (bool, error) {
	made := false
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('cgrates stordb'))`); err != nil {
			return err
		}
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT to_regclass('versions') IS NOT NULL`).Scan(&exists); err != nil {
			return err
		}
		if exists {
			return nil
		}
		for _, name := range StorDBFiles {
			b, err := os.ReadFile(filepath.Join(dir, name))
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, string(b), pgx.QueryExecModeSimpleProtocol); err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
		}
		for item, version := range engine.CurrentStorDBVersions() {
			if _, err := tx.Exec(ctx, `INSERT INTO versions (item, version) VALUES ($1, $2)`, item,
				version); err != nil {
				return err
			}
		}
		made = true
		return nil
	})
	return made, err
}

// prepareTables runs ddl under the lock PrepareStorDB holds, so that processes starting together never make the same
// table at once: CREATE ... IF NOT EXISTS is no guard against two at the same moment (one fails on the catalogue's
// unique index).
func prepareTables(ctx context.Context, pool *pgxpool.Pool, ddl string) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('cgrates stordb'))`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, ddl)
		return err
	})
}
