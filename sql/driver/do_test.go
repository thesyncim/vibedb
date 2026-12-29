package driver

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

const doSumBlock = `DO $calc$
	DECLARE total integer := 0;
	BEGIN
		FOR i IN 1..5 LOOP total := total + i; END LOOP;
		IF total <> 15 THEN RAISE EXCEPTION 'sum is %', total; END IF;
		ASSERT total = 15;
	END
$calc$ LANGUAGE plpgsql`

func TestDoPreparedSession(t *testing.T) {
	ctx := t.Context()
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			var session *Session
			if mode == "file" {
				db, err := Open(filepath.Join(t.TempDir(), "do.vdb"))
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				session, err = db.NewSession(ctx)
				if err != nil {
					t.Fatal(err)
				}
			} else {
				session = NewMemorySession()
			}
			defer session.Close()
			stmt, err := session.Prepare(ctx, doSumBlock)
			if err != nil {
				t.Fatal(err)
			}
			defer stmt.Close()
			if stmt.Kind() != sqlast.KindDo || stmt.NumParams() != 0 || stmt.ReturnsRows() {
				t.Fatalf("kind=%v params=%d rows=%t", stmt.Kind(), stmt.NumParams(), stmt.ReturnsRows())
			}
			for range 3 {
				got, err := stmt.Exec(ctx, nil)
				if err != nil || got.RowsAffected != 0 {
					t.Fatalf("result=%+v err=%v", got, err)
				}
			}
			if _, err := stmt.Exec(ctx, []any{1}); err == nil {
				t.Fatal("accepted a bind parameter")
			}
			if _, err := session.Exec(ctx, `DO LANGUAGE plpgsql 'BEGIN PERFORM ''$1?''; RETURN; END;'`); err != nil {
				t.Fatal(err)
			}
			if err := session.Begin(ctx, TxOptions{}); err != nil {
				t.Fatal(err)
			}
			_, err = session.Exec(ctx, `DO $$ BEGIN RAISE EXCEPTION 'boom'; END $$`)
			requireExtSQLState(t, err, "P0001")
			if session.State() != SessionFailedTransaction {
				t.Fatalf("state after exception=%v", session.State())
			}
			if err := session.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := stmt.Exec(ctx, nil); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestDoExceptionHandler(t *testing.T) {
	s := NewMemorySession()
	defer s.Close()
	if _, err := s.Exec(t.Context(), `DO $$ BEGIN
		RAISE EXCEPTION 'caught';
	EXCEPTION WHEN OTHERS THEN
		ASSERT SQLSTATE = 'P0001';
	END $$`); err != nil {
		t.Fatal(err)
	}
}

func TestDoUnsupportedStatements(t *testing.T) {
	s := NewMemorySession()
	defer s.Close()
	for _, q := range []string{
		"DO $$ BEGIN COMMIT; END $$",
		"DO $$ BEGIN RAISE NOTICE 'hello'; END $$",
	} {
		_, err := s.Prepare(t.Context(), q)
		var unsupported *sqlast.FeatureNotSupportedError
		if !errors.As(err, &unsupported) {
			t.Fatalf("prepare %q: %v", q, err)
		}
	}
	_, err := s.Prepare(t.Context(), "DO $$ BEGIN IF false THEN EXECUTE 'SELECT 1'; END IF; END $$")
	requireExtSQLState(t, err, "0A000")
	_, err = s.Exec(t.Context(), "DO $$ BEGIN RETURN 2; END $$")
	requireExtSQLState(t, err, "42804")
}

func TestDoUsesLiveSQLFunctions(t *testing.T) {
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "do.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE FUNCTION twice(v INT) RETURNS INT LANGUAGE sql AS $$ SELECT v * 2 $$`); err != nil {
		t.Fatal(err)
	}
	stmt, err := db.Prepare(`DO $$ BEGIN ASSERT twice(3) = 6; END $$`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	if _, err := stmt.Exec(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("DROP FUNCTION twice(INT)"); err != nil {
		t.Fatal(err)
	}
	_, err = stmt.Exec()
	requireExtSQLState(t, err, "42883")
}

func BenchmarkDoBlock(b *testing.B) {
	ctx := b.Context()
	s := NewMemorySession()
	defer s.Close()
	b.Run("one-shot", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := s.Exec(ctx, doSumBlock); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("prepared", func(b *testing.B) {
		stmt, err := s.Prepare(ctx, doSumBlock)
		if err != nil {
			b.Fatal(err)
		}
		defer stmt.Close()
		if _, err := stmt.Exec(ctx, nil); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			if _, err := stmt.Exec(ctx, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
}
