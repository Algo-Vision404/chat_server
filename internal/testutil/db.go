// Package testutil provides an isolated, migrated Postgres database per test.
package testutil

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"chatserver/internal/db"
)

// AdminDSN is the maintenance database used to create per-test databases.
func AdminDSN() string {
	if v := os.Getenv("CHAT_TEST_DATABASE_URL"); v != "" {
		return v
	}
	return "postgres://chat:chat@localhost:55432/postgres?sslmode=disable"
}

// TestDB is an isolated database that is dropped when the test ends.
type TestDB struct {
	Pool *pgxpool.Pool
	DSN  string
	Name string
}

// CreateDatabase creates an empty scratch database and returns its DSN and
// a function that drops it. It does not need a testing.TB, so demo
// programs can use it too.
func CreateDatabase(ctx context.Context) (dsn, name string, drop func() error, err error) {
	admin, err := pgx.Connect(ctx, AdminDSN())
	if err != nil {
		return "", "", nil, fmt.Errorf("connect to test postgres at %s (run `docker compose up -d`): %w", AdminDSN(), err)
	}
	defer admin.Close(ctx)

	name = "chat_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:16]
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		return "", "", nil, fmt.Errorf("create database: %w", err)
	}
	u, _ := url.Parse(AdminDSN())
	u.Path = "/" + name
	drop = func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		c, err := pgx.Connect(ctx, AdminDSN())
		if err != nil {
			return err
		}
		defer c.Close(ctx)
		_, err = c.Exec(ctx, fmt.Sprintf("DROP DATABASE IF EXISTS %s WITH (FORCE)", name))
		return err
	}
	return u.String(), name, drop, nil
}

// NewEmptyDB creates a fresh database with no migrations applied.
func NewEmptyDB(t testing.TB) *TestDB {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dsn, name, drop, err := CreateDatabase(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tdb := &TestDB{DSN: dsn, Name: name}
	t.Cleanup(func() {
		if tdb.Pool != nil {
			tdb.Pool.Close()
		}
		if err := drop(); err != nil {
			t.Logf("drop test database: %v", err)
		}
	})
	return tdb
}

// NewDB creates a fresh, fully migrated database with an open pool.
func NewDB(t testing.TB) *TestDB {
	t.Helper()
	tdb := NewEmptyDB(t)
	if err := db.MigrateUp(tdb.DSN); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	pool, err := db.Open(context.Background(), tdb.DSN)
	if err != nil {
		t.Fatalf("open pool: %v", err)
	}
	tdb.Pool = pool
	return tdb
}
