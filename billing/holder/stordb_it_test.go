//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/cgrates/cgrates/engine"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The StorDB is made once, with the versions the engine checks and billing's wider price columns, and a second run
// leaves a StorDB in use as it is (the stock files would drop its tables).
func TestPrepareStorDBMakesItOnceAndNeverAgain(t *testing.T) {
	ctx := t.Context()
	url := envOr("BILLING_ARCHIVE_URL", "postgres://postgres:pg@127.0.0.1:5433/postgres")
	admin, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	name := "stordb_" + strconv.FormatInt(time.Now().UnixNano(), 36)
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP DATABASE "+name+" WITH (FORCE)")
		_ = admin.Close(context.Background())
	})
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	dir := "../../data/storage/postgres"
	files := t.TempDir()
	for _, f := range []struct{ from, name string }{{dir + "/create_cdrs_tables.sql", "create_cdrs_tables.sql"},
		{dir + "/create_tariffplan_tables.sql", "create_tariffplan_tables.sql"},
		{"../engine/postgres.sql", "postgres.sql"}} {
		copyFile(t, f.from, files+"/"+f.name)
	}
	if made, err := PrepareStorDB(ctx, pool, files); err != nil || !made {
		t.Fatalf("first: made %v, %v", made, err)
	}
	var versions, scale int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM versions`).Scan(&versions); err != nil ||
		versions != len(engine.CurrentStorDBVersions()) {
		t.Fatalf("%d versions (%v), want %d", versions, err, len(engine.CurrentStorDBVersions()))
	}
	if err := pool.QueryRow(ctx, `SELECT numeric_scale FROM information_schema.columns
		WHERE table_name = 'tp_rates' AND column_name = 'rate'`).Scan(&scale); err != nil || scale != 12 {
		t.Fatalf("tp_rates.rate scale %d (%v), want 12", scale, err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO cdrs (cgrid, run_id, origin_host, source, origin_id, tor,
		request_type, tenant, category, account, subject, destination, setup_time, answer_time, usage, extra_fields,
		cost_source, cost, cost_details, extra_info, created_at)
		VALUES ('g', 'r', 'h', 's', 'o', 't', 'q', 'n', 'c', 'a', 's', 'd', now(), now(), 1, '{}', '', 1, '{}', '',
		now())`); err != nil {
		t.Fatal(err)
	}
	if made, err := PrepareStorDB(ctx, pool, files); err != nil || made {
		t.Fatalf("second: made %v, %v", made, err)
	}
	var cdrs int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM cdrs`).Scan(&cdrs); err != nil || cdrs != 1 {
		t.Fatalf("%d rated records after the second run (%v), want the 1 kept", cdrs, err)
	}
}

func copyFile(t *testing.T, from, to string) {
	t.Helper()
	b, err := os.ReadFile(from)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(to, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// Writers and holders starting together on a new database each make their tables without failing on one another.
func TestTablesMadeByManyAtOnceAreMadeOnce(t *testing.T) {
	ctx := t.Context()
	url := envOr("BILLING_ARCHIVE_URL", "postgres://postgres:pg@127.0.0.1:5433/postgres")
	admin, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	for round := range 5 {
		name := "tables_" + strconv.FormatInt(time.Now().UnixNano(), 36)
		if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
			t.Fatal(err)
		}
		cfg, err := pgxpool.ParseConfig(url)
		if err != nil {
			t.Fatal(err)
		}
		cfg.ConnConfig.Database = name
		cfg.MaxConns = 16
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		errs := make(chan error, 16)
		for i := range 16 {
			go func() {
				if i%2 == 0 {
					errs <- PrepareRated(ctx, pool)
				} else {
					errs <- (&PostgresArchive{Pool: pool}).Prepare(ctx)
				}
			}()
		}
		for range 16 {
			if err := <-errs; err != nil {
				t.Errorf("round %d: %v", round, err)
			}
		}
		pool.Close()
		if _, err := admin.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)"); err != nil {
			t.Fatal(err)
		}
	}
	_ = admin.Close(context.Background())
}
