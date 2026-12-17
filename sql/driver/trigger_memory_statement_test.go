package driver

import "testing"

const memoryStatementLog = "CREATE TABLE effect_log(id INTEGER PRIMARY KEY)"
const memoryBeforeFn = "CREATE FUNCTION log_before() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO effect_log(id) VALUES(1); RETURN NULL; END; $$"
const memoryAfterFn = "CREATE FUNCTION log_after() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO effect_log(id) VALUES(2); RETURN NULL; END; $$"

func TestTriggerMemoryStatement(t *testing.T) {
	db := OpenMemory()
	defer db.Close()
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	check := func(q string, n int) {
		t.Helper()
		var got int
		if err := db.QueryRow(q).Scan(&got); err != nil || got != n {
			t.Fatalf("%s got %d want %d err %v", q, got, n, err)
		}
	}
	for _, q := range []string{
		"CREATE TABLE source_rows(id INTEGER PRIMARY KEY, n INTEGER)",
		memoryStatementLog, memoryBeforeFn, memoryAfterFn,
		"CREATE TRIGGER mark_before BEFORE INSERT OR UPDATE OR DELETE ON source_rows FOR EACH STATEMENT EXECUTE FUNCTION log_before()",
		"CREATE TRIGGER mark_after AFTER INSERT OR UPDATE OR DELETE ON source_rows FOR EACH STATEMENT EXECUTE FUNCTION log_after()",
	} {
		exec(q)
	}
	for _, q := range []string{
		"INSERT INTO source_rows(id,n) VALUES (10,9),(20,9)",
		"UPDATE source_rows SET n=10 WHERE id=99",
		"UPDATE source_rows SET n=11 WHERE n=9",
		"DELETE FROM source_rows WHERE id=99",
	} {
		exec(q)
		check("SELECT count(*) FROM effect_log", 2)
		exec("DELETE FROM effect_log")
	}
	exec("INSERT INTO effect_log(id) VALUES(2)")
	for _, q := range []string{
		"INSERT INTO source_rows(id,n) VALUES(30,0)",
		"UPDATE source_rows SET n=3 WHERE id=10",
		"DELETE FROM source_rows",
	} {
		if _, err := db.Exec(q); err == nil {
			t.Fatalf("expected AFTER conflict on %s", q)
		}
		check("SELECT count(*) FROM effect_log", 1)
		check("SELECT count(*) FROM source_rows", 2)
		check("SELECT n FROM source_rows WHERE id=10", 11)
	}
	exec("DELETE FROM effect_log")
	exec("CREATE TABLE nested_log(id INTEGER PRIMARY KEY)")
	exec("CREATE FUNCTION nested_mark() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO nested_log(id) VALUES(1); RETURN NULL; END; $$")
	exec("CREATE TRIGGER nested_mark AFTER INSERT ON effect_log FOR EACH STATEMENT EXECUTE FUNCTION nested_mark()")
	// The second nested INSERT conflicts, so both logs and all source rows
	// must revert together.
	if _, err := db.Exec("DELETE FROM source_rows"); err == nil {
		t.Fatal("expected nested conflict")
	}
	check("SELECT count(*) FROM effect_log", 0)
	check("SELECT count(*) FROM nested_log", 0)
	check("SELECT count(*) FROM source_rows", 2)
	exec("DROP TRIGGER nested_mark ON effect_log")
	exec("DELETE FROM source_rows")
	check("SELECT count(*) FROM effect_log", 2)
	check("SELECT count(*) FROM source_rows", 0)
}

// Both paths execute an empty DELETE, append one log row and clear it.
// Only the location of the INSERT changes.
func BenchmarkTriggerMemoryStatement(b *testing.B) {
	for _, mode := range []string{"direct", "statement"} {
		b.Run(mode, func(b *testing.B) {
			ctx := b.Context()
			s := NewMemorySession()
			defer s.Close()
			for _, q := range []string{memoryStatementLog, memoryAfterFn, "CREATE TABLE empty_rows(id INTEGER PRIMARY KEY)"} {
				if _, err := s.Exec(ctx, q); err != nil {
					b.Fatal(err)
				}
			}
			if mode == "statement" {
				if _, err := s.Exec(ctx, "CREATE TRIGGER log_after AFTER DELETE ON empty_rows FOR EACH STATEMENT EXECUTE FUNCTION log_after()"); err != nil {
					b.Fatal(err)
				}
			}
			del, err := s.Prepare(ctx, "DELETE FROM empty_rows")
			if err != nil {
				b.Fatal(err)
			}
			defer del.Close()
			insert, err := s.Prepare(ctx, "INSERT INTO effect_log(id) VALUES(2)")
			if err != nil {
				b.Fatal(err)
			}
			defer insert.Close()
			clean, err := s.Prepare(ctx, "DELETE FROM effect_log")
			if err != nil {
				b.Fatal(err)
			}
			defer clean.Close()
			run := func() {
				if _, err := del.Exec(ctx, nil); err != nil {
					b.Fatal(err)
				}
				if mode == "direct" {
					if _, err := insert.Exec(ctx, nil); err != nil {
						b.Fatal(err)
					}
				}
				if r, err := clean.Exec(ctx, nil); err != nil || r.RowsAffected != 1 {
					b.Fatal(r, err)
				}
			}
			run()
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
