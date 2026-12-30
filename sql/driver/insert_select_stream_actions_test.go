package driver

import (
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb-ext/txspill"
	"testing"
)

// TestInsertSelectStreamUpsert streams ON CONFLICT DO UPDATE: conflicts with
// the store and with an earlier statement update in place, and a key the
// statement already touched is a cardinality violation.
func TestInsertSelectStreamUpsert(t *testing.T) {
	const rows = 20_000
	for _, spill := range []bool{false, true} {
		t.Run(fmt.Sprintf("spill=%v", spill), func(t *testing.T) {
			db := openInsertStreamDB(t, spill)
			seedInsertStreamSource(t, db, rows)
			mustExecStream(t, db, "INSERT INTO dst SELECT id, -1, 'old' FROM src WHERE id < ?", rows/2)
			before := insertSelectStreamed.Load()
			n := mustExecStream(t, db, "INSERT INTO dst SELECT id, grp, v FROM src ON CONFLICT (id) DO UPDATE SET grp = excluded.grp + 100, v = 'upd'")
			if n != rows {
				t.Fatalf("affected %d, want %d", n, rows)
			}
			expectStreamed(t, before, "upsert")
			var updated, inserted int64
			if err := db.QueryRow("SELECT count(*) FILTER (WHERE v = 'upd' AND grp >= 100), count(*) FILTER (WHERE v <> 'upd') FROM dst").Scan(&updated, &inserted); err != nil {
				t.Fatal(err)
			}
			if updated != rows/2 || inserted != rows/2 {
				t.Fatalf("updated %d inserted %d", updated, inserted)
			}
			// The DO UPDATE predicate filters conflicts; skipped rows are not
			// affected.
			n = mustExecStream(t, db, "INSERT INTO dst SELECT id, grp, v FROM src ON CONFLICT (id) DO UPDATE SET v = 'w' WHERE dst.grp = 100")
			if want := int64(0); n == want {
				t.Fatalf("filtered upsert affected nothing")
			}
			if _, err := db.Exec("INSERT INTO dst SELECT grp, grp, v FROM src ON CONFLICT (id) DO UPDATE SET v = 'x'"); !errors.Is(err, ErrUpsertCardinality) {
				t.Fatalf("repeated key: %v", err)
			}
			var x int64
			if err := db.QueryRow("SELECT count(*) FROM dst WHERE v = 'x'").Scan(&x); err != nil || x != 0 {
				t.Fatalf("failed upsert left %d rows, %v", x, err)
			}
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			mustExecStream(t, tx, "INSERT INTO dst VALUES (?, 0, 'tx')", -7)
			if n := mustExecStream(t, tx, "INSERT INTO dst SELECT id - 7, grp, v FROM src WHERE id = 0 ON CONFLICT (id) DO UPDATE SET v = 'again'"); n != 1 {
				t.Fatalf("overlay conflict affected %d", n)
			}
			var v string
			if err := tx.QueryRow("SELECT v FROM dst WHERE id = -7").Scan(&v); err != nil || v != "again" {
				t.Fatalf("overlay conflict left %q, %v", v, err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestInsertSelectStreamTriggersAndReturning streams into a table with BEFORE
// and AFTER row triggers and statement triggers, and reads RETURNING rows
// past one chunk and past the spool's memory buffer.
func TestInsertSelectStreamTriggersAndReturning(t *testing.T) {
	const rows = 5_000
	old := txspill.IngestSpoolLimit
	txspill.IngestSpoolLimit = 16 << 10
	t.Cleanup(func() { txspill.IngestSpoolLimit = old })
	db := openInsertStreamDB(t, true)
	seedInsertStreamSource(t, db, rows)
	for _, q := range []string{
		"CREATE TABLE audit (id INTEGER PRIMARY KEY, grp INTEGER)",
		"CREATE TABLE stmts (id INTEGER PRIMARY KEY)",
		"CREATE FUNCTION bump() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.grp := NEW.grp + 1000; RETURN NEW; END; $$",
		"CREATE TRIGGER a_bump BEFORE INSERT ON dst FOR EACH ROW EXECUTE FUNCTION bump()",
		"CREATE FUNCTION copy_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit(id, grp) VALUES(NEW.id, NEW.grp); RETURN NULL; END; $$",
		"CREATE TRIGGER b_copy AFTER INSERT ON dst FOR EACH ROW EXECUTE FUNCTION copy_row()",
	} {
		mustExecStream(t, db, q)
	}
	before := insertSelectStreamed.Load()
	if n := mustExecStream(t, db, "INSERT INTO dst SELECT id, grp, v FROM src"); n != rows {
		t.Fatalf("affected %d", n)
	}
	expectStreamed(t, before, "triggered copy")
	var c, g int64
	if err := db.QueryRow("SELECT count(*), min(grp) FROM audit").Scan(&c, &g); err != nil || c != rows || g < 1000 {
		t.Fatalf("audit = %d rows, min grp %d, %v", c, g, err)
	}
	// An AFTER action failing on the last row undoes the whole statement.
	mustExecStream(t, db, "INSERT INTO audit VALUES (?, 0)", 2*rows-1)
	if _, err := db.Exec("INSERT INTO dst SELECT id + ?, grp, v FROM src", rows); err == nil {
		t.Fatal("colliding AFTER action succeeded")
	}
	if c, _ := insertStreamSummary(t, db, "dst"); c != rows {
		t.Fatalf("failed statement left %d rows", c)
	}

	// RETURNING streams past one chunk and the spool buffer.
	r, err := db.Query("INSERT INTO dst SELECT id + ?, grp, v FROM src RETURNING id, grp", 3*rows)
	if err != nil {
		t.Fatal(err)
	}
	var got, sum int64
	for r.Next() {
		var id, grp int64
		if err := r.Scan(&id, &grp); err != nil {
			t.Fatal(err)
		}
		if grp < 1000 {
			t.Fatalf("RETURNING row %d missed the BEFORE trigger", id)
		}
		got++
		sum += id - 3*rows
	}
	if err := r.Err(); err != nil {
		t.Fatal(err)
	}
	r.Close()
	if got != rows || sum != int64(rows)*(rows-1)/2 {
		t.Fatalf("RETURNING read %d rows, id sum %d", got, sum)
	}
	// Closing early leaves the statement complete.
	r, err = db.Query("INSERT INTO dst SELECT id + ?, grp, v FROM src RETURNING id", 5*rows)
	if err != nil {
		t.Fatal(err)
	}
	r.Next()
	r.Close()
	if c, _ := insertStreamSummary(t, db, "dst"); c != 3*rows {
		t.Fatalf("after early close dst has %d rows, want %d", c, 3*rows)
	}
}

// TestInsertSelectStreamEvaluatedSources streams sources the page producers
// do not cover: the query engine evaluates them first and their cursor feeds
// the same sink, constraints and all.
func TestInsertSelectStreamEvaluatedSources(t *testing.T) {
	db := openInsertStreamDB(t, true)
	seedInsertStreamSource(t, db, 3000)
	mustExecStream(t, db, "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER UNIQUE, v TEXT)")
	for _, c := range []struct {
		query string
		rows  int64
	}{
		{"INSERT INTO dst WITH w AS (SELECT id, grp, v FROM src WHERE id < 100) SELECT id, grp, v FROM w", 100},
		{"INSERT INTO dst SELECT id + 5000, grp, v FROM src WHERE id < 10 UNION ALL SELECT id + 6000, grp, v FROM src WHERE id < 10", 20},
		{"INSERT INTO dst SELECT x.id + 7000, x.grp, x.v FROM (SELECT id, grp, v FROM src WHERE id < 50) x", 50},
		{"INSERT INTO dst SELECT id + 10000, grp, v FROM dst", 170},
		{"INSERT INTO u SELECT id, id, v FROM dst", 340},
	} {
		before := insertSelectStreamed.Load()
		if n := mustExecStream(t, db, c.query); n != c.rows {
			t.Fatalf("%s: affected %d, want %d", c.query, n, c.rows)
		}
		expectStreamed(t, before, c.query)
	}
	if _, err := db.Exec("INSERT INTO u SELECT id + 100000, k, v FROM u WHERE id < 5 UNION ALL SELECT 1, 1, 'x'"); !errors.Is(err, ErrUniqueConstraint) && !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("evaluated source collision: %v", err)
	}
	if c, _ := insertStreamSummary(t, db, "u"); c != 340 {
		t.Fatalf("failed statement left %d rows", c)
	}
}
