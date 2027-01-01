package db_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"chatserver/internal/db"
	"chatserver/internal/testutil"
)

const (
	latestVersion = 4
	latestTables  = 10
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
	if err != nil || dirty || v != latestVersion {
		t.Fatalf("version after up = %d dirty=%v err=%v, want %d clean", v, dirty, err, latestVersion)
	}
	if n := tableCount(t, tdb.DSN); n != latestTables {
		t.Fatalf("tables after up = %d, want %d", n, latestTables)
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
	if n := tableCount(t, tdb.DSN); n != latestTables {
		t.Fatalf("tables after re-up = %d, want %d", n, latestTables)
	}
}

// Migration 4 turns per-message receipt rows into per-member markers: the
// highest delivered and read message seq for each (conversation, user),
// with read implying delivered.
func TestReceiptMarkerMigrationCarriesReceiptsOver(t *testing.T) {
	tdb := testutil.NewEmptyDB(t)
	if err := db.MigrateTo(tdb.DSN, 3); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	c, err := pgx.Connect(ctx, tdb.DSN)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	_, err = c.Exec(ctx, `
		INSERT INTO users (id, username) VALUES
			('00000000-0000-0000-0000-00000000000a', 'alice'),
			('00000000-0000-0000-0000-00000000000b', 'bob'),
			('00000000-0000-0000-0000-00000000000c', 'carol');
		INSERT INTO conversations (id, type, title, last_seq) VALUES ('00000000-0000-0000-0000-0000000000c1', 'group', 'g', 3);
		INSERT INTO members (conversation_id, user_id, role) VALUES
			('00000000-0000-0000-0000-0000000000c1', '00000000-0000-0000-0000-00000000000a', 'owner'),
			('00000000-0000-0000-0000-0000000000c1', '00000000-0000-0000-0000-00000000000b', 'member'),
			('00000000-0000-0000-0000-0000000000c1', '00000000-0000-0000-0000-00000000000c', 'member');
		INSERT INTO messages (id, conversation_id, sender_id, client_msg_id, seq, body) VALUES
			('00000000-0000-0000-0000-0000000000e1', '00000000-0000-0000-0000-0000000000c1', '00000000-0000-0000-0000-00000000000a', 'm1', 1, 'one'),
			('00000000-0000-0000-0000-0000000000e2', '00000000-0000-0000-0000-0000000000c1', '00000000-0000-0000-0000-00000000000a', 'm2', 2, 'two'),
			('00000000-0000-0000-0000-0000000000e3', '00000000-0000-0000-0000-0000000000c1', '00000000-0000-0000-0000-00000000000a', 'm3', 3, 'three');
		-- bob: delivered all three, read the first two; carol: read m1 only
		-- (her later delivered-only row is lower than nothing else).
		INSERT INTO receipts (message_id, user_id, delivered_at, read_at) VALUES
			('00000000-0000-0000-0000-0000000000e1', '00000000-0000-0000-0000-00000000000b', now(), now()),
			('00000000-0000-0000-0000-0000000000e2', '00000000-0000-0000-0000-00000000000b', now(), now()),
			('00000000-0000-0000-0000-0000000000e3', '00000000-0000-0000-0000-00000000000b', now(), NULL),
			('00000000-0000-0000-0000-0000000000e1', '00000000-0000-0000-0000-00000000000c', now(), now());`)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MigrateUp(tdb.DSN); err != nil {
		t.Fatal(err)
	}
	want := map[string][2]int64{"alice": {0, 0}, "bob": {3, 2}, "carol": {1, 1}}
	rows, err := c.Query(ctx, `SELECT u.username, m.delivered_seq, m.read_seq FROM members m JOIN users u ON u.id = m.user_id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	seen := 0
	for rows.Next() {
		var name string
		var d, r int64
		if err := rows.Scan(&name, &d, &r); err != nil {
			t.Fatal(err)
		}
		if got := [2]int64{d, r}; got != want[name] {
			t.Fatalf("%s markers (delivered, read) = %v, want %v", name, got, want[name])
		}
		seen++
	}
	if seen != 3 {
		t.Fatalf("members = %d", seen)
	}
}
