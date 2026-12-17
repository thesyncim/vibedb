package driver

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

const defineQuantityCheck = `CREATE FUNCTION public.validate_quantity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.qty < 0 THEN RAISE EXCEPTION 'negative quantity'; END IF;
    RETURN NEW;
END
$$`

func TestTriggerFunctionCatalog(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "catalog.vdb")
			ctx := t.Context()
			var db *Database
			var s *Session
			reopen := func() {
				if s != nil {
					if err := s.Close(); err != nil {
						t.Fatal(err)
					}
					if err := db.Close(); err != nil {
						t.Fatal(err)
					}
				}
				var err error
				db, err = Open(path)
				if err != nil {
					t.Fatal(err)
				}
				s, err = db.NewSession(ctx)
				if err != nil {
					t.Fatal(err)
				}
			}
			if mode == "file" {
				reopen()
				defer func() { _ = db.Close() }()
			} else {
				s = NewMemorySession()
			}
			defer func() { _ = s.Close() }()
			exec := func(q string) {
				t.Helper()
				if _, err := s.Exec(ctx, q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			state := func(q, code string) {
				t.Helper()
				_, err := s.Exec(ctx, q)
				requireExtSQLState(t, err, code)
			}
			const bind = "CREATE TRIGGER qty_check BEFORE INSERT OR UPDATE ON items FOR EACH ROW EXECUTE FUNCTION public.validate_quantity()"
			const drop = "DROP FUNCTION public.validate_quantity()"
			replace := strings.Replace(defineQuantityCheck, "CREATE FUNCTION", "CREATE OR REPLACE FUNCTION", 1)
			exec("CREATE TABLE items (id INT PRIMARY KEY, qty INT)")
			state(bind, "42883")
			state(strings.Replace(defineQuantityCheck, "RETURN NEW", "RETURN OLD.x", 1), "0A000")
			exec(defineQuantityCheck)
			state(defineQuantityCheck, "42723")
			state("DROP FUNCTION validate_quantity(INTEGER)", "42883")
			if mode == "file" {
				reopen()
			}
			exec(bind)
			if mode == "file" {
				reopen()
			}
			state(drop, "2BP01")
			state(replace, "2BP01")
			if err := s.Begin(ctx, TxOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Exec(ctx, drop); !errors.Is(err, ErrDDLInTransaction) {
				t.Fatalf("drop inside transaction: %v", err)
			}
			if err := s.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
			exec("DROP TRIGGER qty_check ON items")
			exec(replace)
			exec(drop)
			if mode == "file" {
				reopen()
			}
			state(bind, "42883")
			exec("DROP FUNCTION IF EXISTS validate_quantity()")
		})
	}
}
