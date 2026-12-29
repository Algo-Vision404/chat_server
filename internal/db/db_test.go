package db_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"chatserver/internal/db"
	"chatserver/internal/testutil"
)

func tableCount(t *testing.T, dsn string) int {
	t.Helper()
	ctx := context.Background()
	c, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	var n int
	err = c.QueryRow(ctx, `SELECT count(*) FROM information_schema.tables
		WHERE table_schema = 'public' AND table_name <> 'schema_migrations'`).Scan(&n)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestMigrationsApplyAndRollBack(t *testing.T) {
	tdb := testutil.NewEmptyDB(t)

	if err := db.MigrateUp(tdb.DSN); err != nil {
		t.Fatalf("up: %v", err)
	}
	v, dirty, err := db.Version(tdb.DSN)
	if err != nil || dirty || v != 3 {
		t.Fatalf("version after up = %d dirty=%v err=%v, want 3 clean", v, dirty, err)
	}
	if n := tableCount(t, tdb.DSN); n != 11 {
		t.Fatalf("tables after up = %d, want 11", n)
	}
	// Up is idempotent.
	if err := db.MigrateUp(tdb.DSN); err != nil {
		t.Fatalf("second up: %v", err)
	}

	if err := db.MigrateDown(tdb.DSN); err != nil {
		t.Fatalf("down: %v", err)
	}
	if n := tableCount(t, tdb.DSN); n != 0 {
		t.Fatalf("tables after down = %d, want 0", n)
	}

	// And the schema can be re-applied after a full rollback.
	if err := db.MigrateUp(tdb.DSN); err != nil {
		t.Fatalf("re-up: %v", err)
	}
	if n := tableCount(t, tdb.DSN); n != 11 {
		t.Fatalf("tables after re-up = %d, want 11", n)
	}
}
