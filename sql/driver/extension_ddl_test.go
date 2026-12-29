package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	ext "github.com/thesyncim/vibedb-ext"
)

func requireExtSQLState(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("got nil error, want SQLSTATE %s", want)
	}
	var diag interface{ SQLState() string }
	if !errors.As(err, &diag) {
		t.Fatalf("err = %T (%v), does not implement SQLState()", err, err)
	}
	if got := diag.SQLState(); got != want {
		t.Fatalf("SQLState = %q (%v), want %q", got, err, want)
	}
}

func TestExtensionDDLEmbeddedAndPersistence(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "ext.db")

	db, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}

	execSQL := func(s *Session, query string) error {
		st, err := s.Prepare(ctx, query)
		if err != nil {
			return err
		}
		defer st.Close()
		_, err = st.Exec(ctx, nil)
		return err
	}

	// Unknown extension -> 0A000, as in PostgreSQL 15 and later.
	requireExtSQLState(t, execSQL(sess, `CREATE EXTENSION does_not_exist`), ext.SQLStateFeatureNotSupported)

	// Install built-ins via SQL DDL (including quoted "uuid-ossp", SCHEMA, VERSION).
	for _, ddl := range []string{
		`CREATE EXTENSION "uuid-ossp"`,
		`CREATE EXTENSION pgcrypto WITH SCHEMA public VERSION '1.3'`,
		`CREATE EXTENSION IF NOT EXISTS citext`,
		`CREATE EXTENSION pg_trgm SCHEMA analytics`,
		`CREATE EXTENSION vector`,
		`CREATE EXTENSION pg_stat_statements`,
	} {
		if err := execSQL(sess, ddl); err != nil {
			t.Fatalf("%s: %v", ddl, err)
		}
	}

	// Duplicate without IF NOT EXISTS -> 42710; with IF NOT EXISTS -> no-op.
	requireExtSQLState(t, execSQL(sess, `CREATE EXTENSION vector`), ext.SQLStateDuplicateObject)
	if err := execSQL(sess, `CREATE EXTENSION IF NOT EXISTS vector`); err != nil {
		t.Fatalf("CREATE EXTENSION IF NOT EXISTS vector: %v", err)
	}

	// Wrong version -> 22023.
	requireExtSQLState(t, execSQL(sess, `CREATE EXTENSION "uuid-ossp" VERSION '9.9'`), ext.SQLStateInvalidParamValue)

	// DDL inside explicit transaction is refused.
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := execSQL(sess, `DROP EXTENSION vector`); !errors.Is(err, ErrDDLInTransaction) {
		t.Fatalf("DROP EXTENSION in tx = %v, want ErrDDLInTransaction", err)
	}
	if err := sess.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// Inspect catalog helpers and live extension execution.
	pgRows := db.PGExtensionRows()
	if len(pgRows) != 6 {
		t.Fatalf("PGExtensionRows = %d, want 6", len(pgRows))
	}
	availRows := db.PGAvailableExtensionRows()
	if len(availRows) < 6 {
		t.Fatalf("PGAvailableExtensionRows = %d, want >= 6", len(availRows))
	}
	dst, kind, isNull, err := db.ExtensionManager().EvalScalar("uuid_generate_v4", nil, nil)
	if err != nil || isNull || kind != ext.KindUUID || len(dst) != 36 {
		t.Fatalf("EvalScalar uuid_generate_v4 = %q kind=%v err=%v", dst, kind, err)
	}

	// Drop missing without IF EXISTS -> 42704; with IF EXISTS -> no-op.
	requireExtSQLState(t, execSQL(sess, `DROP EXTENSION no_such_ext`), ext.SQLStateUndefinedObject)
	if err := execSQL(sess, `DROP EXTENSION IF EXISTS no_such_ext`); err != nil {
		t.Fatalf("DROP EXTENSION IF EXISTS missing: %v", err)
	}

	// Drop one extension and verify persistence across close + reopen.
	if err := execSQL(sess, `DROP EXTENSION citext RESTRICT`); err != nil {
		t.Fatalf("DROP EXTENSION citext: %v", err)
	}
	if err := sess.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify the exact 5 remaining extensions survived restart.
	db2, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()

	mgr2 := db2.ExtensionManager()
	for _, want := range []string{"uuid-ossp", "pgcrypto", "pg_trgm", "vector", "pg_stat_statements"} {
		if !mgr2.IsEnabled(want) {
			t.Fatalf("extension %q was not persisted across reopen", want)
		}
	}
	if mgr2.IsEnabled("citext") {
		t.Fatal("dropped extension citext reappeared after reopen")
	}
	// Verify custom schema survived reopen.
	foundTrgm := false
	for _, row := range db2.PGExtensionRows() {
		if row.ExtName == "pg_trgm" {
			foundTrgm = true
			if row.SchemaName != "analytics" {
				t.Fatalf("persisted pg_trgm schema = %q, want analytics", row.SchemaName)
			}
		}
	}
	if !foundTrgm {
		t.Fatal("pg_trgm missing from reopened PGExtensionRows")
	}
}

func TestExtensionDatabaseSQLAndConcurrentRace(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "stdsql_ext.db")

	sqlDB, err := stdsql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer sqlDB.Close()

	if _, err := sqlDB.ExecContext(ctx, `CREATE EXTENSION "uuid-ossp"`); err != nil {
		t.Fatalf("database/sql CREATE EXTENSION: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE EXTENSION IF NOT EXISTS "uuid-ossp"`); err != nil {
		t.Fatalf("database/sql CREATE EXTENSION IF NOT EXISTS: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE EXTENSION "uuid-ossp"`); err == nil {
		t.Fatal("expected duplicate CREATE EXTENSION error")
	} else {
		requireExtSQLState(t, err, ext.SQLStateDuplicateObject)
	}
	if _, err := sqlDB.ExecContext(ctx, `DROP EXTENSION "uuid-ossp" CASCADE`); err != nil {
		t.Fatalf("database/sql DROP EXTENSION: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `DROP EXTENSION "uuid-ossp"`); err == nil {
		t.Fatal("expected missing DROP EXTENSION error")
	} else {
		requireExtSQLState(t, err, ext.SQLStateUndefinedObject)
	}

	// Concurrent DDL across pooled database/sql connections under -race.
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			name := "vector"
			if id%2 == 1 {
				name = "citext"
			}
			for i := 0; i < 15; i++ {
				_, _ = sqlDB.ExecContext(ctx, `CREATE EXTENSION IF NOT EXISTS `+name)
				_, _ = sqlDB.ExecContext(ctx, `DROP EXTENSION IF EXISTS `+name)
			}
		}(g)
	}
	wg.Wait()
}
