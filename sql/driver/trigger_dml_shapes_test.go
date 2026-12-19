package driver

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// triggerShapeSchema fires a BEFORE ROW rewrite, one AFTER ROW log per event
// and one statement trigger per event and timing. Expected effects were read
// from PostgreSQL 18 running the same schema.
func triggerShapeSchema(temp bool) []string {
	target := "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER, u INTEGER UNIQUE)"
	if temp {
		target = "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, v INTEGER, u INTEGER UNIQUE)"
	}
	schema := []string{
		target,
		"CREATE TABLE s(id INTEGER PRIMARY KEY, w INTEGER)",
		"CREATE TABLE ins_log(id INTEGER PRIMARY KEY, v INTEGER)",
		"CREATE TABLE upd_log(id INTEGER PRIMARY KEY, old_v INTEGER, new_v INTEGER)",
		"CREATE TABLE del_log(id INTEGER PRIMARY KEY, v INTEGER)",
		"CREATE TABLE stmt_log(n SERIAL PRIMARY KEY, id INTEGER)",
		"CREATE FUNCTION bump() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v := NEW.v + 1000; RETURN NEW; END; $$",
		"CREATE FUNCTION log_ins() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO ins_log(id, v) VALUES(NEW.id, NEW.v); RETURN NULL; END; $$",
		"CREATE FUNCTION log_upd() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO upd_log(id, old_v, new_v) VALUES(NEW.id, OLD.v, NEW.v); RETURN NULL; END; $$",
		"CREATE FUNCTION log_del() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO del_log(id, v) VALUES(OLD.id, OLD.v); RETURN NULL; END; $$",
		"CREATE TRIGGER bump BEFORE INSERT OR UPDATE ON t FOR EACH ROW EXECUTE FUNCTION bump()",
		"CREATE TRIGGER log_ins AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION log_ins()",
		"CREATE TRIGGER log_upd AFTER UPDATE ON t FOR EACH ROW EXECUTE FUNCTION log_upd()",
		"CREATE TRIGGER log_del AFTER DELETE ON t FOR EACH ROW EXECUTE FUNCTION log_del()",
	}
	for i, binding := range []string{"BEFORE INSERT", "BEFORE UPDATE", "BEFORE DELETE", "AFTER INSERT", "AFTER UPDATE", "AFTER DELETE"} {
		schema = append(schema,
			fmt.Sprintf("CREATE FUNCTION s%d() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO stmt_log(id) VALUES(%d); RETURN NULL; END; $$", i+1, i+1),
			fmt.Sprintf("CREATE TRIGGER s%d %s ON t FOR EACH STATEMENT EXECUTE FUNCTION s%d()", i+1, binding, i+1),
		)
	}
	return append(schema,
		"INSERT INTO s VALUES (2, 20), (3, 30)",
		"INSERT INTO t VALUES (1, 1, 1), (2, 2, 2), (3, 3, 3)",
		"DELETE FROM ins_log", "DELETE FROM stmt_log",
	)
}

type triggerShapeExec interface {
	Exec(string, ...any) (sql.Result, error)
	Query(string, ...any) (*sql.Rows, error)
}

func triggerShapeRows(t *testing.T, db triggerShapeExec, q string) string {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for rows.Next() {
		vals := make([]sql.NullInt64, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		parts := make([]string, len(vals))
		for i, v := range vals {
			parts[i] = fmt.Sprint(v.Int64)
		}
		out = append(out, strings.Join(parts, ":"))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(out, " ")
}

// triggerShapeState reads the target and every log, then clears the logs.
func triggerShapeState(t *testing.T, db triggerShapeExec) string {
	t.Helper()
	var stmts []string
	for _, s := range strings.Fields(triggerShapeRows(t, db, "SELECT id FROM stmt_log ORDER BY n")) {
		stmts = append(stmts, s)
	}
	state := triggerShapeRows(t, db, "SELECT id, v, u FROM t ORDER BY id") +
		" | ins " + triggerShapeRows(t, db, "SELECT id, v FROM ins_log ORDER BY id") +
		" | upd " + triggerShapeRows(t, db, "SELECT id, old_v, new_v FROM upd_log ORDER BY id") +
		" | del " + triggerShapeRows(t, db, "SELECT id, v FROM del_log ORDER BY id") +
		" | stmt " + strings.Join(stmts, ",")
	for _, q := range []string{"DELETE FROM ins_log", "DELETE FROM upd_log", "DELETE FROM del_log", "DELETE FROM stmt_log"} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	return state
}

func TestTriggersFireOnEveryDMLShape(t *testing.T) {
	cases := []struct {
		name, sql, returning, state string
		fileOnly                    bool
	}{
		{"computed where", "UPDATE t SET v = v + 1 WHERE id % 2 = 1", "",
			"1:2002:1 2:1002:2 3:2004:3 | ins  | upd 1:1001:2002 3:1003:2004 | del  | stmt 2,5", false},
		{"update from", "UPDATE t SET v = s.w FROM s WHERE s.id = t.id", "",
			"1:2002:1 2:1020:2 3:1030:3 | ins  | upd 2:1002:1020 3:2004:1030 | del  | stmt 2,5", false},
		{"delete using", "DELETE FROM t USING s WHERE s.id = t.id AND s.w > 25", "",
			"1:2002:1 2:1020:2 | ins  | upd  | del 3:1030 | stmt 3,6", false},
		{"subquery where", "DELETE FROM t WHERE id IN (SELECT id FROM s WHERE w = 20)", "",
			"1:2002:1 | ins  | upd  | del 2:1020 | stmt 3,6", false},
		{"insert select", "INSERT INTO t SELECT id + 10, w, id + 10 FROM s RETURNING id, v", "12:1020 13:1030",
			"1:2002:1 12:1020:12 13:1030:13 | ins 12:1020 13:1030 | upd  | del  | stmt 1,4", false},
		{"upsert primary key", "INSERT INTO t VALUES (1, 5, 1), (4, 40, 4) ON CONFLICT (id) DO UPDATE SET v = excluded.v + t.v RETURNING id, v", "1:4007 4:1040",
			"1:4007:1 4:1040:4 12:1020:12 13:1030:13 | ins 4:1040 | upd 1:2002:4007 | del  | stmt 1,2,5,4", false},
		{"do nothing", "INSERT INTO t VALUES (4, 9, 4) ON CONFLICT DO NOTHING", "",
			"1:4007:1 4:1040:4 12:1020:12 13:1030:13 | ins  | upd  | del  | stmt 1,4", false},
		// Memory sessions accept only the primary key as a conflict target
		// and refuse INSERT ... SELECT ... ON CONFLICT DO UPDATE.
		{"upsert select", "INSERT INTO t SELECT id + 10, w + 1, id + 10 FROM s ON CONFLICT (id) DO UPDATE SET v = excluded.v RETURNING id, v", "12:2021 13:2031",
			"1:4007:1 4:1040:4 12:2021:12 13:2031:13 | ins  | upd 12:1020:2021 13:1030:2031 | del  | stmt 1,2,5,4", true},
		{"upsert unique", "INSERT INTO t VALUES (50, 7, 4) ON CONFLICT (u) DO UPDATE SET v = excluded.v RETURNING id, v", "4:2007",
			"1:4007:1 4:2007:4 12:2021:12 13:2031:13 | ins  | upd 4:1040:2007 | del  | stmt 1,2,5,4", true},
	}
	for _, mode := range []string{"memory", "memory/transaction", "file", "file/transaction"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if strings.HasPrefix(mode, "memory") {
				db = OpenMemory()
			} else {
				var err error
				db, err = sql.Open("vibedb", filepath.Join(t.TempDir(), "shapes.vdb"))
				if err != nil {
					t.Fatal(err)
				}
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			for _, q := range triggerShapeSchema(false) {
				if _, err := db.Exec(q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			var exec triggerShapeExec = db
			if strings.HasSuffix(mode, "/transaction") {
				tx, err := db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				exec = tx
			}
			for _, tc := range cases {
				if tc.fileOnly && strings.HasPrefix(mode, "memory") {
					continue
				}
				if tc.returning != "" {
					if got := triggerShapeRows(t, exec, tc.sql); got != tc.returning {
						t.Errorf("%s RETURNING = %q, want %q", tc.name, got, tc.returning)
					}
				} else if _, err := exec.Exec(tc.sql); err != nil {
					t.Fatalf("%s: %v", tc.name, err)
				}
				if got := triggerShapeState(t, exec); got != tc.state {
					t.Errorf("%s:\n got %s\nwant %s", tc.name, got, tc.state)
				}
			}
		})
	}
}

func openTriggerShapeDB(t *testing.T, mode string, schema []string) (*sql.DB, triggerShapeExec) {
	t.Helper()
	var db *sql.DB
	if strings.HasPrefix(mode, "memory") {
		db = OpenMemory()
	} else {
		var err error
		db, err = sql.Open("vibedb", filepath.Join(t.TempDir(), "shapes.vdb"))
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	for _, q := range schema {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if !strings.HasSuffix(mode, "/transaction") {
		return db, db
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tx.Rollback() })
	return db, tx
}

var triggerShapeModes = []string{"memory", "memory/transaction", "file", "file/transaction"}

// A statement fires its statement triggers when it selects no rows, fires
// row triggers once per target row however many join rows select it, and
// leaves no trace when an AFTER action fails.
func TestTriggerShapesStatementSemantics(t *testing.T) {
	steps := []struct {
		name, setup, sql, state string
		fails                   bool
	}{
		{"no rows", "", "UPDATE t SET v = 0 WHERE id % 100 = 99",
			"1:1001:1 2:1002:2 3:1003:3 | ins  | upd  | del  | stmt 2,5", false},
		{"join matches twice", "", "UPDATE t SET v = 7 FROM s WHERE s.w > 0 AND t.id = 1",
			"1:1007:1 2:1002:2 3:1003:3 | ins  | upd 1:1001:1007 | del  | stmt 2,5", false},
		{"computed where rollback", "INSERT INTO upd_log VALUES (3, 0, 0)", "UPDATE t SET v = v + 1 WHERE id % 2 = 1",
			"1:1007:1 2:1002:2 3:1003:3 | ins  | upd 3:0:0 | del  | stmt ", true},
		{"delete using rollback", "INSERT INTO del_log VALUES (3, 0)", "DELETE FROM t USING s WHERE s.id = t.id",
			"1:1007:1 2:1002:2 3:1003:3 | ins  | upd  | del 3:0 | stmt ", true},
		{"upsert rollback", "INSERT INTO ins_log VALUES (4, 0)", "INSERT INTO t VALUES (1, 5, 1), (4, 40, 4) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
			"1:1007:1 2:1002:2 3:1003:3 | ins 4:0 | upd  | del  | stmt ", true},
		{"insert select rollback", "INSERT INTO ins_log VALUES (13, 0)", "INSERT INTO t SELECT id + 10, w, id + 10 FROM s",
			"1:1007:1 2:1002:2 3:1003:3 | ins 13:0 | upd  | del  | stmt ", true},
	}
	for _, mode := range triggerShapeModes {
		t.Run(mode, func(t *testing.T) {
			_, exec := openTriggerShapeDB(t, mode, triggerShapeSchema(false))
			for _, step := range steps {
				if step.setup != "" {
					if _, err := exec.Exec(step.setup); err != nil {
						t.Fatalf("%s setup: %v", step.name, err)
					}
				}
				_, err := exec.Exec(step.sql)
				if step.fails != (err != nil) {
					t.Fatalf("%s: err = %v, want failure %v", step.name, err, step.fails)
				}
				if got := triggerShapeState(t, exec); got != step.state {
					t.Errorf("%s:\n got %s\nwant %s", step.name, got, step.state)
				}
			}
		})
	}
}

// An upsert keeps separate transition tables for the rows it inserted and the
// rows it updated, as PostgreSQL does; a join-selected UPDATE fills its own.
func TestTriggerShapesTransitionTables(t *testing.T) {
	schema := []string{
		"CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)",
		"CREATE TABLE s(id INTEGER PRIMARY KEY, w INTEGER)",
		"CREATE TABLE ins_batch(id INTEGER PRIMARY KEY, v INTEGER)",
		"CREATE TABLE upd_batch(id INTEGER PRIMARY KEY, v INTEGER)",
		"CREATE TABLE ins_count(id INTEGER PRIMARY KEY)",
		"CREATE TABLE upd_count(id INTEGER PRIMARY KEY)",
		"CREATE FUNCTION save_ins() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO ins_batch(id, v) SELECT id, v FROM fresh; RETURN NULL; END; $$",
		"CREATE FUNCTION save_upd() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO upd_batch(id, v) SELECT id, v FROM added; RETURN NULL; END; $$",
		"CREATE FUNCTION count_ins() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO ins_count(id) SELECT COUNT(*) FROM fresh; RETURN NULL; END; $$",
		"CREATE FUNCTION count_upd() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO upd_count(id) SELECT COUNT(*) FROM added; RETURN NULL; END; $$",
		"CREATE TRIGGER save_ins AFTER INSERT ON t REFERENCING NEW TABLE AS fresh FOR EACH STATEMENT EXECUTE FUNCTION save_ins()",
		"CREATE TRIGGER save_upd AFTER UPDATE ON t REFERENCING NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION save_upd()",
		"CREATE TRIGGER count_ins AFTER INSERT ON t REFERENCING NEW TABLE AS fresh FOR EACH STATEMENT EXECUTE FUNCTION count_ins()",
		"CREATE TRIGGER count_upd AFTER UPDATE ON t REFERENCING NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION count_upd()",
		"INSERT INTO t VALUES (1, 1), (2, 2)",
		"INSERT INTO s VALUES (2, 20)",
		"DELETE FROM ins_batch", "DELETE FROM ins_count",
	}
	state := func(t *testing.T, exec triggerShapeExec) string {
		t.Helper()
		got := "ins " + triggerShapeRows(t, exec, "SELECT id, v FROM ins_batch ORDER BY id") +
			" | upd " + triggerShapeRows(t, exec, "SELECT id, v FROM upd_batch ORDER BY id") +
			" | counts " + triggerShapeRows(t, exec, "SELECT id FROM ins_count") +
			"/" + triggerShapeRows(t, exec, "SELECT id FROM upd_count")
		for _, q := range []string{"DELETE FROM ins_batch", "DELETE FROM upd_batch", "DELETE FROM ins_count", "DELETE FROM upd_count"} {
			if _, err := exec.Exec(q); err != nil {
				t.Fatal(err)
			}
		}
		return got
	}
	for _, mode := range triggerShapeModes {
		t.Run(mode, func(t *testing.T) {
			_, exec := openTriggerShapeDB(t, mode, schema)
			for _, step := range []struct{ sql, want string }{
				{"INSERT INTO t VALUES (1, 10), (5, 50), (6, 60) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
					"ins 5:50 6:60 | upd 1:10 | counts 2/1"},
				{"UPDATE t SET v = s.w FROM s WHERE s.id = t.id", "ins  | upd 2:20 | counts /1"},
			} {
				if _, err := exec.Exec(step.sql); err != nil {
					t.Fatalf("%s: %v", step.sql, err)
				}
				if got := state(t, exec); got != step.want {
					t.Errorf("%s:\n got %s\nwant %s", step.sql, got, step.want)
				}
			}
		})
	}
}

// A statement whose filter reads a temporary table runs on a durable target
// as one statement too.
func TestTriggerShapesReadingTemporaryTables(t *testing.T) {
	schema := append(triggerShapeSchema(false),
		"CREATE TEMP TABLE x(id INTEGER PRIMARY KEY, w INTEGER)",
		"INSERT INTO x VALUES (1, 100), (2, 200)",
	)
	for _, mode := range []string{"file", "file/transaction"} {
		t.Run(mode, func(t *testing.T) {
			_, exec := openTriggerShapeDB(t, mode, schema)
			for _, step := range []struct{ sql, state string }{
				{"UPDATE t SET v = 0 WHERE id IN (SELECT id FROM x WHERE w < 0)",
					"1:1001:1 2:1002:2 3:1003:3 | ins  | upd  | del  | stmt 2,5"},
				{"INSERT INTO t SELECT id + 30, w, id + 30 FROM x WHERE w < 0",
					"1:1001:1 2:1002:2 3:1003:3 | ins  | upd  | del  | stmt 1,4"},
				{"DELETE FROM t WHERE id IN (SELECT id FROM x WHERE w < 0)",
					"1:1001:1 2:1002:2 3:1003:3 | ins  | upd  | del  | stmt 3,6"},
				{"UPDATE t SET v = 5 WHERE id IN (SELECT id FROM x)",
					"1:1005:1 2:1005:2 3:1003:3 | ins  | upd 1:1001:1005 2:1002:1005 | del  | stmt 2,5"},
				{"UPDATE t SET v = x.w FROM x WHERE x.id = t.id",
					"1:1100:1 2:1200:2 3:1003:3 | ins  | upd 1:1005:1100 2:1005:1200 | del  | stmt 2,5"},
				{"INSERT INTO t SELECT id + 20, w, id + 20 FROM x",
					"1:1100:1 2:1200:2 3:1003:3 21:1100:21 22:1200:22 | ins 21:1100 22:1200 | upd  | del  | stmt 1,4"},
				{"DELETE FROM t WHERE id IN (SELECT id FROM x)",
					"3:1003:3 21:1100:21 22:1200:22 | ins  | upd  | del 1:1100 2:1200 | stmt 3,6"},
			} {
				if _, err := exec.Exec(step.sql); err != nil {
					t.Fatalf("%s: %v", step.sql, err)
				}
				if got := triggerShapeState(t, exec); got != step.state {
					t.Errorf("%s:\n got %s\nwant %s", step.sql, got, step.state)
				}
			}
		})
	}
}

// A prepared upsert keeps each event's transition rows apart on every
// execution, including one after a failed execution.
func TestTriggerShapesPreparedReexecution(t *testing.T) {
	schema := []string{
		"CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)",
		"CREATE TABLE ins_batch(id INTEGER PRIMARY KEY, v INTEGER)",
		"CREATE TABLE upd_batch(id INTEGER PRIMARY KEY, v INTEGER)",
		"CREATE FUNCTION save_ins() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO ins_batch(id, v) SELECT id, v FROM fresh; RETURN NULL; END; $$",
		"CREATE FUNCTION save_upd() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO upd_batch(id, v) SELECT id, v FROM added; RETURN NULL; END; $$",
		"CREATE TRIGGER save_ins AFTER INSERT ON t REFERENCING NEW TABLE AS fresh FOR EACH STATEMENT EXECUTE FUNCTION save_ins()",
		"CREATE TRIGGER save_upd AFTER UPDATE ON t REFERENCING NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION save_upd()",
		"CREATE TABLE ins_count(id INTEGER PRIMARY KEY)",
		"CREATE TABLE upd_count(id INTEGER PRIMARY KEY)",
		"CREATE FUNCTION count_ins() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO ins_count(id) SELECT COUNT(*) FROM fresh; RETURN NULL; END; $$",
		"CREATE FUNCTION count_upd() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO upd_count(id) SELECT COUNT(*) FROM added; RETURN NULL; END; $$",
		"CREATE TRIGGER count_ins AFTER INSERT ON t REFERENCING NEW TABLE AS fresh FOR EACH STATEMENT EXECUTE FUNCTION count_ins()",
		"CREATE TRIGGER count_upd AFTER UPDATE ON t REFERENCING NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION count_upd()",
		"INSERT INTO t VALUES (1, 1), (2, 2)",
		"DELETE FROM ins_batch", "DELETE FROM ins_count",
	}
	type preparer interface {
		Prepare(string) (*sql.Stmt, error)
	}
	for _, mode := range triggerShapeModes {
		t.Run(mode, func(t *testing.T) {
			_, exec := openTriggerShapeDB(t, mode, schema)
			upsert, err := exec.(preparer).Prepare("INSERT INTO t VALUES ($1, $2), ($3, $4) ON CONFLICT (id) DO UPDATE SET v = excluded.v")
			if err != nil {
				t.Fatal(err)
			}
			defer upsert.Close()
			state := func() string {
				got := "ins " + triggerShapeRows(t, exec, "SELECT id, v FROM ins_batch ORDER BY id") +
					" | upd " + triggerShapeRows(t, exec, "SELECT id, v FROM upd_batch ORDER BY id") +
					" | counts " + triggerShapeRows(t, exec, "SELECT id FROM ins_count") +
					"/" + triggerShapeRows(t, exec, "SELECT id FROM upd_count")
				for _, q := range []string{"DELETE FROM ins_batch", "DELETE FROM upd_batch", "DELETE FROM ins_count", "DELETE FROM upd_count"} {
					if _, err := exec.Exec(q); err != nil {
						t.Fatal(err)
					}
				}
				return got
			}
			if _, err := upsert.Exec(1, 10, 5, 50); err != nil {
				t.Fatal(err)
			}
			if got, want := state(), "ins 5:50 | upd 1:10 | counts 1/1"; got != want {
				t.Fatalf("first: got %s want %s", got, want)
			}
			if _, err := exec.Exec("INSERT INTO upd_batch VALUES (2, 0)"); err != nil {
				t.Fatal(err)
			}
			if _, err := upsert.Exec(6, 60, 2, 20); err == nil {
				t.Fatal("upsert over a conflicting transition row succeeded")
			}
			if got, want := state(), "ins  | upd 2:0 | counts /"; got != want {
				t.Fatalf("failed: got %s want %s", got, want)
			}
			if _, err := upsert.Exec(7, 70, 2, 30); err != nil {
				t.Fatal(err)
			}
			if got, want := state(), "ins 7:70 | upd 2:30 | counts 1/1"; got != want {
				t.Fatalf("after failure: got %s want %s", got, want)
			}
		})
	}
}

// Join-selected RETURNING reports the written rows after AFTER triggers ran.
func TestTriggerShapesJoinedReturning(t *testing.T) {
	for _, mode := range triggerShapeModes {
		t.Run(mode, func(t *testing.T) {
			_, exec := openTriggerShapeDB(t, mode, triggerShapeSchema(false))
			for _, step := range []struct{ sql, returning, state string }{
				{"UPDATE t SET v = s.w FROM s WHERE s.id = t.id RETURNING t.id, t.v, s.w", "2:1020:20 3:1030:30",
					"1:1001:1 2:1020:2 3:1030:3 | ins  | upd 2:1002:1020 3:1003:1030 | del  | stmt 2,5"},
				{"DELETE FROM t USING s WHERE s.id = t.id AND s.w > 25 RETURNING t.id, t.v", "3:1030",
					"1:1001:1 2:1020:2 | ins  | upd  | del 3:1030 | stmt 3,6"},
				{"DELETE FROM t WHERE id % 2 = 0 RETURNING id, v", "2:1020",
					"1:1001:1 | ins  | upd  | del 2:1020 | stmt 3,6"},
			} {
				if got := triggerShapeRows(t, exec, step.sql); got != step.returning {
					t.Errorf("%s RETURNING = %q, want %q", step.sql, got, step.returning)
				}
				if got := triggerShapeState(t, exec); got != step.state {
					t.Errorf("%s:\n got %s\nwant %s", step.sql, got, step.state)
				}
			}
		})
	}
}

// A BEFORE DELETE guard refuses join-selected deletes, and a cascade from a
// join-selected parent delete fires the child's triggers.
func TestTriggerShapesDeleteGuardAndCascade(t *testing.T) {
	schema := []string{
		"CREATE TABLE s(id INTEGER PRIMARY KEY)",
		"CREATE TABLE guarded(id INTEGER PRIMARY KEY, amount INTEGER)",
		"CREATE FUNCTION guard_del() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF OLD.amount < 0 THEN RAISE EXCEPTION 'locked'; END IF; RETURN OLD; END; $$",
		"CREATE TRIGGER protect BEFORE DELETE ON guarded FOR EACH ROW EXECUTE FUNCTION guard_del()",
		"CREATE TABLE parent(id INTEGER PRIMARY KEY)",
		"CREATE TABLE child(id INTEGER PRIMARY KEY, parent INTEGER REFERENCES parent(id) ON DELETE CASCADE)",
		"CREATE TABLE removed(id INTEGER PRIMARY KEY)",
		"CREATE FUNCTION log_child() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO removed(id) VALUES(OLD.id); RETURN NULL; END; $$",
		"CREATE TRIGGER log_child AFTER DELETE ON child FOR EACH ROW EXECUTE FUNCTION log_child()",
		"INSERT INTO s VALUES (1), (2)",
		"INSERT INTO guarded VALUES (1, 5), (2, -5), (3, 7)",
		"INSERT INTO parent VALUES (1), (2), (3)",
		"INSERT INTO child VALUES (10, 1), (20, 2), (30, 3)",
	}
	for _, mode := range triggerShapeModes {
		t.Run(mode, func(t *testing.T) {
			_, exec := openTriggerShapeDB(t, mode, schema)
			for _, q := range []string{
				"DELETE FROM guarded USING s WHERE s.id = guarded.id",
				"DELETE FROM guarded WHERE id IN (SELECT id FROM s)",
				"DELETE FROM guarded WHERE id % 2 = 0",
			} {
				if _, err := exec.Exec(q); err == nil || !strings.Contains(err.Error(), "locked") {
					t.Fatalf("%s: err = %v, want the guard's exception", q, err)
				}
			}
			if _, err := exec.Exec("DELETE FROM guarded WHERE id % 2 = 1"); err != nil {
				t.Fatal(err)
			}
			if got := triggerShapeRows(t, exec, "SELECT id FROM guarded ORDER BY id"); got != "2" {
				t.Fatalf("guarded rows = %s, want 2", got)
			}
			for _, q := range []string{
				"DELETE FROM parent USING s WHERE s.id = parent.id AND s.id = 1",
				"DELETE FROM parent WHERE id % 2 = 0",
			} {
				if _, err := exec.Exec(q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			if got := triggerShapeRows(t, exec, "SELECT id FROM removed ORDER BY id"); got != "10 20" {
				t.Fatalf("child trigger logged %q, want 10 20", got)
			}
			if got := triggerShapeRows(t, exec, "SELECT id FROM child ORDER BY id"); got != "30" {
				t.Fatalf("children = %q, want 30", got)
			}
		})
	}
}
