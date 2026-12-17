package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func TestTruncateDatabaseSQLReopenAndIndexReuse(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE docs (id STRING PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE INDEX by_kind ON docs (kind)`); err != nil {
		t.Fatal(err)
	}
	for _, document := range []string{
		`{"id":"a","kind":"x"}`,
		`{"id":"b","kind":"y"}`,
	} {
		if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, document); err != nil {
			t.Fatal(err)
		}
	}
	result, err := db.Exec(`TRUNCATE TABLE docs`)
	if err != nil {
		t.Fatal(err)
	}
	if affected, err := result.RowsAffected(); err != nil || affected != 0 {
		t.Fatalf("TRUNCATE rows affected = %d, err %v, want 0", affected, err)
	}
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM docs`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("TRUNCATE left %d rows", count)
	}
	if _, err := db.Exec(
		`INSERT INTO docs VALUES (?)`, `{"id":"c","kind":"z"}`,
	); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.QueryRow(`SELECT COUNT(*) FROM docs`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("reopened TRUNCATE table has %d rows, want 1", count)
	}
	if _, err := db.Exec(`DROP INDEX by_kind ON docs`); err != nil {
		t.Fatalf("DROP preserved index after reopen: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX by_kind ON docs (kind)`); err != nil {
		t.Fatalf("recreate dropped index: %v", err)
	}
}

func TestDropIndexIfExistsQualificationAndAmbiguity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, table := range []string{"alpha", "beta"} {
		if _, err := db.Exec(`CREATE TABLE ` + table + ` (id STRING PRIMARY KEY)`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(
			`INSERT INTO `+table+` VALUES (?)`, `{"id":"one","kind":"x"}`,
		); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`CREATE INDEX by_kind ON ` + table + ` (kind)`); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`DROP INDEX by_kind`); !errors.Is(err, ErrIndexAmbiguous) {
		t.Fatalf("unqualified duplicate DROP INDEX = %v, want ambiguity", err)
	}
	if _, err := db.Exec(`DROP INDEX IF EXISTS by_kind`); !errors.Is(err, ErrIndexAmbiguous) {
		t.Fatalf("ambiguous DROP INDEX IF EXISTS = %v, want ambiguity", err)
	}
	if _, err := db.Exec(`DROP INDEX by_kind ON alpha`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`DROP INDEX by_kind ON alpha`); !errors.Is(err, ErrIndexNotFound) {
		t.Fatalf("second qualified DROP INDEX = %v, want not found", err)
	}
	for _, statement := range []string{
		`DROP INDEX IF EXISTS by_kind ON alpha`,
		`DROP INDEX IF EXISTS absent`,
		`DROP INDEX IF EXISTS by_kind ON missing_table`,
	} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	if _, err := db.Exec(`DROP INDEX by_kind ON missing_table`); !errors.Is(err, ErrTableNotFound) {
		t.Fatalf("qualified missing-table DROP INDEX = %v, want table not found", err)
	}
	// The failed ambiguous operations left both definitions intact. After the
	// qualified alpha removal, beta is the unique unqualified target.
	if _, err := db.Exec(`DROP INDEX by_kind`); err != nil {
		t.Fatalf("unique unqualified DROP INDEX: %v", err)
	}
	if _, err := db.Exec(`DROP INDEX IF EXISTS by_kind`); err != nil {
		t.Fatalf("unqualified no-op DROP INDEX IF EXISTS: %v", err)
	}
}

func TestStorageReplacementDDLTransactional(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE docs (id STRING PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE INDEX by_kind ON docs (kind)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(
		`INSERT INTO docs VALUES (?)`, `{"id":"a","kind":"x"}`,
	); err != nil {
		t.Fatal(err)
	}
	// Rollback of transactional TRUNCATE and DROP INDEX leaves table and index intact.
	for _, statement := range []string{
		`TRUNCATE docs`,
		`DROP INDEX by_kind ON docs`,
	} {
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(statement); err != nil {
			_ = tx.Rollback()
			t.Fatalf("transactional %s = %v, want nil", statement, err)
		}
		if statement == `TRUNCATE docs` {
			var txCount int
			if err := tx.QueryRow(`SELECT COUNT(*) FROM docs`).Scan(&txCount); err != nil {
				_ = tx.Rollback()
				t.Fatalf("RYOW COUNT after TRUNCATE: %v", err)
			}
			if txCount != 0 {
				_ = tx.Rollback()
				t.Fatalf("RYOW COUNT after TRUNCATE = %d, want 0", txCount)
			}
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
	}
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM docs`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("rolled-back transactional DDL changed row count to %d", count)
	}
	// READ ONLY transaction still refuses storage-replacement DDL.
	roTx, err := db.BeginTx(context.Background(), &stdsql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := roTx.Exec(`TRUNCATE docs`); !errors.Is(err, ErrReadOnlyTransaction) {
		_ = roTx.Rollback()
		t.Fatalf("read-only TRUNCATE = %v, want ErrReadOnlyTransaction", err)
	}
	_ = roTx.Rollback()

	// Commit of transactional TRUNCATE + DROP INDEX applies atomically.
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`TRUNCATE docs`); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if _, err := tx.Exec(`DROP INDEX by_kind ON docs`); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit transactional storage DDL: %v", err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM docs`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("committed transactional TRUNCATE left %d rows", count)
	}
	if _, err := db.Exec(`DROP INDEX by_kind ON docs`); !errors.Is(err, ErrIndexNotFound) {
		t.Fatalf("DROP already-dropped index = %v, want ErrIndexNotFound", err)
	}
}

func TestTypedRuntimeStorageDDLFailedTransactionState(t *testing.T) {
	ctx := context.Background()
	database, err := Open(filepath.Join(t.TempDir(), "catalog.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	session, err := database.NewSession(ctx)
	if err != nil {
		_ = database.Close()
		t.Fatal(err)
	}
	defer session.Close()
	defer database.Close()
	for _, statement := range []string{
		`CREATE TABLE docs (id STRING PRIMARY KEY)`,
		`CREATE INDEX by_kind ON docs (kind)`,
		`INSERT INTO docs VALUES ('{"id":"a","kind":"x"}')`,
	} {
		prepared := runtimePrepare(t, session, statement)
		if _, err := prepared.Exec(ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
	truncate := runtimePrepare(t, session, `TRUNCATE docs`)
	drop := runtimePrepare(t, session, `DROP INDEX by_kind ON docs`)
	// READ ONLY transaction refuses TRUNCATE and enters failed state.
	if err := session.Begin(ctx, TxOptions{ReadOnly: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := truncate.Exec(ctx, nil); !errors.Is(err, ErrReadOnlyTransaction) {
		t.Fatalf("typed read-only TRUNCATE = %v, want ErrReadOnlyTransaction", err)
	}
	if _, err := drop.Exec(ctx, nil); !errors.Is(err, ErrTransactionFailed) {
		t.Fatalf("typed failed-state DROP INDEX = %v", err)
	}
	if err := session.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// Read-write transaction supports TRUNCATE + SAVEPOINT + ROLLBACK TO SAVEPOINT.
	if err := session.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := session.Savepoint(ctx, "before_ddl"); err != nil {
		t.Fatal(err)
	}
	if _, err := truncate.Exec(ctx, nil); err != nil {
		t.Fatalf("typed transactional TRUNCATE = %v", err)
	}
	if _, err := drop.Exec(ctx, nil); err != nil {
		t.Fatalf("typed transactional DROP INDEX = %v", err)
	}
	if err := session.RollbackTo(ctx, "before_ddl"); err != nil {
		t.Fatal(err)
	}
	if err := session.Commit(ctx); err != nil {
		t.Fatalf("commit after savepoint rollback: %v", err)
	}
	// Because DDL was rolled back to savepoint, the index and row still exist.
	if _, err := truncate.Exec(ctx, nil); err != nil {
		t.Fatalf("typed autocommit TRUNCATE after rollback: %v", err)
	}
}

func TestDropPublicIndex(t *testing.T) {
	for _, path := range []string{":memory:", filepath.Join(t.TempDir(), "index.vdb")} {
		db, err := OpenPool(path)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		for _, q := range []string{
			`CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)`,
			`CREATE UNIQUE INDEX "ByLabel" ON items (label)`,
			`INSERT INTO items (id,label) VALUES (1,'same')`,
			`DROP INDEX public."ByLabel" RESTRICT`,
			`DROP INDEX IF EXISTS public."ByLabel"`,
			`INSERT INTO items (id,label) VALUES (2,'same')`,
		} {
			if _, err := db.Exec(q); err != nil {
				t.Fatalf("%s %s: %v", path, q, err)
			}
		}
		if _, err := db.Exec("DROP INDEX IF EXISTS other.unknown"); err == nil {
			t.Fatal("accepted foreign schema")
		}
	}
}
