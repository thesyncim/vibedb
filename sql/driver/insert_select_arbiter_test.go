package driver

import (
	stdsql "database/sql"
	"fmt"
	"strings"
	"testing"
)

// TestInsertSelectStreamUniqueArbiter streams ON CONFLICT on a unique index
// that is not the primary key and compares every outcome, rows and errors,
// with the statement-local path.
func TestInsertSelectStreamUniqueArbiter(t *testing.T) {
	type step struct {
		sql string
		tx  bool // run inside the shared transaction
	}
	steps := []step{
		{sql: "INSERT INTO dst SELECT id + 10000, u, v FROM src ON CONFLICT (u) DO NOTHING"},
		{sql: "INSERT INTO dst SELECT id + 20000, u, v FROM src ON CONFLICT (u) DO UPDATE SET v = excluded.v || 'x'"},
		{sql: "INSERT INTO dst SELECT id + 30000, id, v FROM src WHERE id < 1500 ON CONFLICT (u) DO UPDATE SET v = 'upd'"},
		{sql: "INSERT INTO dst SELECT id, id + 90000, v FROM src WHERE id < 10 ON CONFLICT (u) DO NOTHING"},
		{sql: "DELETE FROM dst WHERE id % 5 = 0", tx: true},
		{sql: "UPDATE dst SET u = u + 100000 WHERE id % 5 = 1", tx: true},
		{sql: "INSERT INTO dst SELECT id + 40000, u, 'tx' FROM src WHERE id < 2000 ON CONFLICT (u) DO NOTHING", tx: true},
		{sql: "INSERT INTO dst SELECT id + 50000, u + 100000, 'tx2' FROM src WHERE id < 2000 ON CONFLICT (u) DO UPDATE SET v = dst.v || 'y', u = excluded.u + 200000", tx: true},
		{sql: "INSERT INTO dst SELECT id + 60000, NULL, 'null' FROM src WHERE id < 50 ON CONFLICT (u) DO NOTHING", tx: true},
	}
	run := func(t *testing.T, streaming, spill bool) []string {
		old := insertSelectStreaming
		insertSelectStreaming = streaming
		defer func() { insertSelectStreaming = old }()
		db := openInsertStreamDB(t, spill)
		mustExecStream(t, db, "CREATE TABLE src (id INTEGER PRIMARY KEY, u INTEGER, v TEXT)")
		mustExecStream(t, db, "CREATE TABLE dst (id INTEGER PRIMARY KEY, u INTEGER, v TEXT)")
		mustExecStream(t, db, "CREATE UNIQUE INDEX dst_u ON dst(u)")
		pad := strings.Repeat("s", 60)
		mustExecStream(t, db, "INSERT INTO src SELECT g, g % 2000, ? FROM generate_series(0, 2999) g", pad)
		mustExecStream(t, db, "INSERT INTO dst SELECT g, g + 500, 'seed' FROM generate_series(0, 999) g")
		var out []string
		var tx *stdsql.Tx
		before := insertSelectStreamed.Load()
		for _, st := range steps {
			var res stdsql.Result
			var err error
			if st.tx {
				if tx == nil {
					if tx, err = db.Begin(); err != nil {
						t.Fatal(err)
					}
				}
				res, err = tx.Exec(st.sql)
			} else {
				res, err = db.Exec(st.sql)
			}
			if err != nil {
				out = append(out, fmt.Sprintf("%s: error", st.sql))
				if tx != nil {
					// A failed statement aborts the transaction.
					_ = tx.Rollback()
					tx = nil
				}
				continue
			}
			n, _ := res.RowsAffected()
			out = append(out, fmt.Sprintf("%s: %d", st.sql, n))
		}
		if tx != nil {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		}
		if streaming && insertSelectStreamed.Load() == before {
			t.Fatal("no statement streamed")
		}
		rows, err := db.Query("SELECT id, coalesce(u, -1), v FROM dst ORDER BY id")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for rows.Next() {
			var id, u int
			var v string
			if err := rows.Scan(&id, &u, &v); err != nil {
				t.Fatal(err)
			}
			out = append(out, fmt.Sprintf("%d %d %s", id, u, v))
		}
		return out
	}
	for _, spill := range []bool{false, true} {
		t.Run(fmt.Sprintf("spill=%v", spill), func(t *testing.T) {
			want := run(t, false, spill)
			got := run(t, true, spill)
			if len(got) != len(want) {
				t.Fatalf("streamed %d lines, statement-local %d", len(got), len(want))
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("line %d: streamed %q, statement-local %q", i, got[i], want[i])
				}
			}
		})
	}
}
