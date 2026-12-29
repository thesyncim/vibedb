package driver

import (
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	ast "github.com/thesyncim/vibedb-ext/sql"
)

func TestProcedure100Params(t *testing.T) {
	buildParams := func(n int) (decl, vals, callArgs, dropTypes string) {
		var d, v, c, dt strings.Builder
		for i := 1; i <= n; i++ {
			if i > 1 {
				d.WriteByte(',')
				v.WriteByte(',')
				c.WriteByte(',')
				dt.WriteByte(',')
			}
			fmt.Fprintf(&d, "p%d INTEGER", i)
			fmt.Fprintf(&v, "$%d", i)
			c.WriteString(strconv.Itoa(i))
			dt.WriteString("INTEGER")
		}
		return d.String(), v.String(), c.String(), dt.String()
	}

	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "memory" {
				db = OpenMemory()
			} else {
				var err error
				db, err = sql.Open("vibedb", filepath.Join(t.TempDir(), "p100.vdb"))
				if err != nil {
					t.Fatal(err)
				}
			}
			defer db.Close()
			db.SetMaxOpenConns(1)

			if _, err := db.Exec("CREATE TABLE wide_sums (id INTEGER PRIMARY KEY, total INTEGER)"); err != nil {
				t.Fatal(err)
			}

			// 100-parameter PL/pgSQL procedure summing all 100 inputs.
			decl100, _, call100, drop100 := buildParams(100)
			var sumExpr strings.Builder
			for i := 1; i <= 100; i++ {
				if i > 1 {
					sumExpr.WriteByte('+')
				}
				fmt.Fprintf(&sumExpr, "p%d", i)
			}
			procSQL := fmt.Sprintf(`CREATE PROCEDURE sum100(%s) LANGUAGE plpgsql AS $$
				DECLARE s INTEGER;
				BEGIN
					s := %s;
					INSERT INTO wide_sums (id, total) VALUES (1, s);
				END $$`, decl100, sumExpr.String())
			if _, err := db.Exec(procSQL); err != nil {
				t.Fatalf("create 100-param plpgsql proc: %v", err)
			}
			if _, err := db.Exec("CALL sum100(" + call100 + ")"); err != nil {
				t.Fatalf("call 100-param proc: %v", err)
			}
			var got int
			if err := db.QueryRow("SELECT total FROM wide_sums WHERE id = 1").Scan(&got); err != nil || got != 5050 {
				t.Fatalf("got=%d want=5050 err=%v", got, err)
			}

			// 100-parameter DROP works.
			if _, err := db.Exec("DROP PROCEDURE sum100(" + drop100 + ")"); err != nil {
				t.Fatalf("drop 100-param proc: %v", err)
			}

			// 10-parameter SQL procedure with >8 params.
			decl10, _, call10, drop10 := buildParams(10)
			if _, err := db.Exec(fmt.Sprintf("CREATE PROCEDURE ins10(%s) LANGUAGE SQL AS $$ INSERT INTO wide_sums (id, total) VALUES ($1, $2+$3+$4+$5+$6+$7+$8+$9+$10); $$", decl10)); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec("CALL ins10(" + call10 + ")"); err == nil {
				t.Fatal("expected duplicate PK")
			}
			// Call with id=2.
			if _, err := db.Exec("CALL ins10(2,1,2,3,4,5,6,7,8,9)"); err != nil {
				t.Fatal(err)
			}
			if err := db.QueryRow("SELECT total FROM wide_sums WHERE id = 2").Scan(&got); err != nil || got != 45 {
				t.Fatalf("got=%d want=45 err=%v", got, err)
			}
			if _, err := db.Exec("DROP PROCEDURE ins10(" + drop10 + ")"); err != nil {
				t.Fatal(err)
			}

			// 10-OUT parameter procedure (>8 outputs).
			var outDecl, outBody, outCall strings.Builder
			for i := 1; i <= 10; i++ {
				if i > 1 {
					outDecl.WriteByte(',')
					outCall.WriteByte(',')
				}
				fmt.Fprintf(&outDecl, "OUT o%d INTEGER", i)
				fmt.Fprintf(&outBody, "o%d := %d; ", i, i*10)
				outCall.WriteString("NULL")
			}
			if _, err := db.Exec(fmt.Sprintf("CREATE PROCEDURE out10(%s) LANGUAGE plpgsql AS $$ BEGIN %s END $$", outDecl.String(), outBody.String())); err != nil {
				t.Fatal(err)
			}
			row := db.QueryRow("CALL out10(" + outCall.String() + ")")
			var outs [10]int
			dests := make([]any, 10)
			for i := range outs {
				dests[i] = &outs[i]
			}
			if err := row.Scan(dests...); err != nil {
				t.Fatal(err)
			}
			for i, v := range outs {
				if v != (i+1)*10 {
					t.Fatalf("out[%d]=%d want=%d", i, v, (i+1)*10)
				}
			}

			// 101st parameter rejected with syntax error (mapped to 42601 at pgwire).
			decl101, _, _, _ := buildParams(101)
			_, err := db.Exec(fmt.Sprintf("CREATE PROCEDURE too_many(%s) LANGUAGE plpgsql AS $$ BEGIN RETURN; END $$", decl101))
			var parseErr *ast.ParseError
			if !errors.As(err, &parseErr) || !strings.Contains(parseErr.Error(), "at most 100") {
				t.Fatalf("err = %T (%v), want *sql.ParseError mentioning at most 100", err, err)
			}
		})
	}
}

func TestProcedureOverloading(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "overload.vdb")
			open := func() *sql.DB {
				if mode == "memory" {
					return OpenMemory()
				}
				db, err := sql.Open("vibedb", path)
				if err != nil {
					t.Fatal(err)
				}
				return db
			}
			db := open()
			defer func() { db.Close() }()
			db.SetMaxOpenConns(1)

			exec := func(q string, args ...any) {
				t.Helper()
				if _, err := db.Exec(q, args...); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}

			exec("CREATE TABLE log (id INTEGER PRIMARY KEY, tag TEXT)")
			exec("CREATE PROCEDURE record_val(k INTEGER, v INTEGER) LANGUAGE plpgsql AS $$ BEGIN INSERT INTO log (id, tag) VALUES ($1, 'int:' || CAST($2 AS TEXT)); END $$")
			exec("CREATE PROCEDURE record_val(k INTEGER, v TEXT) LANGUAGE plpgsql AS $$ BEGIN INSERT INTO log (id, tag) VALUES ($1, 'text:' || $2); END $$")
			exec("CREATE PROCEDURE record_val(k INTEGER, v BOOLEAN) LANGUAGE plpgsql AS $$ BEGIN INSERT INTO log (id, tag) VALUES ($1, 'bool:' || CAST($2 AS TEXT)); END $$")
			exec("CREATE PROCEDURE record_val(k INTEGER, v DOUBLE) LANGUAGE plpgsql AS $$ BEGIN INSERT INTO log (id, tag) VALUES ($1, 'double:' || CAST($2 AS TEXT)); END $$")
			exec("CREATE PROCEDURE record_val(k INTEGER) LANGUAGE plpgsql AS $$ BEGIN INSERT INTO log (id, tag) VALUES ($1, 'arity1'); END $$")

			if mode == "durable" {
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				db = open()
				db.SetMaxOpenConns(1)
			}

			exec("CALL record_val(1, 42)")
			exec("CALL record_val(2, 'hi')")
			exec("CALL record_val(3, true)")
			exec("CALL record_val(4, 3.5)")
			exec("CALL record_val(5)")

			// Bound parameter overload dispatch via a single prepared CALL.
			stmt, err := db.Prepare("CALL record_val($1, $2)")
			if err != nil {
				t.Fatal(err)
			}
			defer stmt.Close()
			if _, err := stmt.Exec(int64(6), int64(99)); err != nil {
				t.Fatal(err)
			}
			if _, err := stmt.Exec(int64(7), "bound"); err != nil {
				t.Fatal(err)
			}

			// Duplicate exact signature rejected with 42723.
			_, err = db.Exec("CREATE PROCEDURE record_val(k INTEGER, v TEXT) LANGUAGE SQL AS $$ DELETE FROM log WHERE id=$1; $$")
			requireExtSQLState(t, err, "42723")

			// CREATE OR REPLACE replaces only the matching overload.
			exec("CREATE OR REPLACE PROCEDURE record_val(k INTEGER, v TEXT) LANGUAGE plpgsql AS $$ BEGIN INSERT INTO log (id, tag) VALUES ($1, 'v2:' || $2); END $$")
			exec("CALL record_val(8, 'new')")
			exec("CALL record_val(9, 7)")

			// Ambiguous NULL call rejected with 42725.
			_, err = db.Exec("CALL record_val(10, NULL)")
			requireExtSQLState(t, err, "42725")

			// Ambiguous DROP without arg list rejected with 42725.
			_, err = db.Exec("DROP PROCEDURE record_val")
			requireExtSQLState(t, err, "42725")

			// Dropping one overload preserves siblings.
			exec("DROP PROCEDURE record_val(INTEGER, BOOLEAN)")
			_, err = db.Exec("CALL record_val(11, false)")
			requireExtSQLState(t, err, "42883")
			exec("CALL record_val(11, 123)")

			// Ambiguous integer widening: (INTEGER, BIGINT) vs (BIGINT, INTEGER).
			exec("CREATE PROCEDURE ambig(a INTEGER, b BIGINT) LANGUAGE plpgsql AS $$ BEGIN RETURN; END $$")
			exec("CREATE PROCEDURE ambig(a BIGINT, b INTEGER) LANGUAGE plpgsql AS $$ BEGIN RETURN; END $$")
			_, err = db.Exec("CALL ambig(1, 2)")
			requireExtSQLState(t, err, "42725")

			// Verify persisted tags.
			want := map[int]string{
				1: "int:42", 2: "text:hi", 3: "bool:true", 4: "double:3.5", 5: "arity1",
				6: "int:99", 7: "text:bound", 8: "v2:new", 9: "int:7", 11: "int:123",
			}
			for id, w := range want {
				var got string
				if err := db.QueryRow("SELECT tag FROM log WHERE id = ?", id).Scan(&got); err != nil || got != w {
					t.Fatalf("id=%d got=%q want=%q err=%v", id, got, w, err)
				}
			}

			// Drop remaining overloads down to 1, then bare DROP succeeds.
			exec("DROP PROCEDURE record_val(INTEGER, INTEGER)")
			exec("DROP PROCEDURE record_val(INTEGER, TEXT)")
			exec("DROP PROCEDURE record_val(INTEGER, DOUBLE)")
			exec("DROP PROCEDURE record_val")
			_, err = db.Exec("CALL record_val(12)")
			requireExtSQLState(t, err, "42883")
		})
	}
}

func TestDoBlockWritesAndRollback(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "memory" {
				db = OpenMemory()
			} else {
				var err error
				db, err = sql.Open("vibedb", filepath.Join(t.TempDir(), "do_write.vdb"))
				if err != nil {
					t.Fatal(err)
				}
			}
			defer db.Close()
			db.SetMaxOpenConns(1)

			exec := func(q string) {
				t.Helper()
				if _, err := db.Exec(q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			count := func(want int) {
				t.Helper()
				var n int
				if err := db.QueryRow("SELECT count(*) FROM items").Scan(&n); err != nil || n != want {
					t.Fatalf("count=%d want=%d err=%v", n, want, err)
				}
			}

			exec("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)")

			// Basic INSERT / UPDATE / DELETE / SELECT INTO in DO block.
			exec(`DO $$
				DECLARE lbl TEXT;
				BEGIN
					INSERT INTO items (id, label) VALUES (1, 'one');
					INSERT INTO items (id, label) VALUES (2, 'two');
					UPDATE items SET label = 'TWO' WHERE id = 2;
					DELETE FROM items WHERE id = 1;
					SELECT label INTO STRICT lbl FROM items WHERE id = 2;
					ASSERT lbl = 'TWO';
				END $$`)
			count(1)

			// Atomic rollback in autocommit on unhandled exception.
			_, err := db.Exec(`DO $$
				BEGIN
					INSERT INTO items (id, label) VALUES (3, 'three');
					RAISE EXCEPTION 'abort do';
				END $$`)
			requireExtSQLState(t, err, "P0001")
			count(1)

			// Savepoint rollback inside explicit caller tx preserves outer writes.
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec("INSERT INTO items (id, label) VALUES (4, 'outer')"); err != nil {
				_ = tx.Rollback()
				t.Fatal(err)
			}
			_, err = tx.Exec(`DO $$
				BEGIN
					INSERT INTO items (id, label) VALUES (5, 'rolled_back');
					RAISE EXCEPTION 'inner fail';
				END $$`)
			requireExtSQLState(t, err, "P0001")
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			count(2)

			// Exception handler inside DO rolls back only protected block writes.
			exec(`DO $$
				BEGIN
					INSERT INTO items (id, label) VALUES (6, 'kept');
					BEGIN
						INSERT INTO items (id, label) VALUES (2, 'dup');
					EXCEPTION WHEN unique_violation THEN
						UPDATE items SET label = 'updated' WHERE id = 6;
					END;
				END $$`)
			count(3)
			var lbl string
			if err := db.QueryRow("SELECT label FROM items WHERE id = 6").Scan(&lbl); err != nil || lbl != "updated" {
				t.Fatalf("got=%q want=updated err=%v", lbl, err)
			}

			// Dynamic EXECUTE inside DO block.
			exec(`DO $$
				BEGIN
					EXECUTE 'INSERT INTO items (id, label) VALUES ($1, $2)' USING 7, 'dyn';
				END $$`)
			count(4)

			// Dynamic DDL inside DO block.
			exec(`DO $$
				BEGIN
					EXECUTE 'CREATE TABLE do_tmp (id INTEGER PRIMARY KEY, val TEXT)';
					EXECUTE 'INSERT INTO do_tmp (id, val) VALUES ($1, $2)' USING 1, 'ok';
				END $$`)
			if err := db.QueryRow("SELECT val FROM do_tmp WHERE id = 1").Scan(&lbl); err != nil || lbl != "ok" {
				t.Fatalf("do_tmp got=%q err=%v", lbl, err)
			}
		})
	}
}

func TestProcedureExecuteDDL(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "memory" {
				db = OpenMemory()
			} else {
				var err error
				db, err = sql.Open("vibedb", filepath.Join(t.TempDir(), "dyn_ddl.vdb"))
				if err != nil {
					t.Fatal(err)
				}
			}
			defer db.Close()
			db.SetMaxOpenConns(1)

			exec := func(q string) {
				t.Helper()
				if _, err := db.Exec(q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}

			exec(`CREATE PROCEDURE make_table(tbl TEXT) LANGUAGE plpgsql AS $$
				BEGIN
					EXECUTE 'CREATE TABLE ' || tbl || ' (id INTEGER PRIMARY KEY, name TEXT)';
					EXECUTE 'INSERT INTO ' || tbl || ' (id, name) VALUES ($1, $2)' USING 1, 'alpha';
				END $$`)
			exec("CALL make_table('dyn_items')")

			var name string
			if err := db.QueryRow("SELECT name FROM dyn_items WHERE id = 1").Scan(&name); err != nil || name != "alpha" {
				t.Fatalf("got=%q want=alpha err=%v", name, err)
			}

			// Literal DDL in EXECUTE: CREATE INDEX, TRUNCATE, DROP TABLE.
			exec(`CREATE PROCEDURE reset_dyn() LANGUAGE plpgsql AS $$
				BEGIN
					EXECUTE 'CREATE INDEX idx_dyn_name ON dyn_items (name)';
					EXECUTE 'TRUNCATE TABLE dyn_items';
				END $$`)
			exec("CALL reset_dyn()")
			var n int
			if err := db.QueryRow("SELECT count(*) FROM dyn_items").Scan(&n); err != nil || n != 0 {
				t.Fatalf("count after truncate=%d err=%v", n, err)
			}

			// DDL rollback on unhandled error in autocommit.
			exec(`CREATE PROCEDURE failing_ddl() LANGUAGE plpgsql AS $$
				BEGIN
					EXECUTE 'CREATE TABLE should_rollback (id INTEGER PRIMARY KEY)';
					RAISE EXCEPTION 'undo ddl';
				END $$`)
			_, err := db.Exec("CALL failing_ddl()")
			requireExtSQLState(t, err, "P0001")
			if _, err := db.Query("SELECT * FROM should_rollback"); err == nil {
				t.Fatal("should_rollback table survived rollback")
			}

			// DDL rollback inside BEGIN ... EXCEPTION block.
			exec(`CREATE PROCEDURE caught_ddl() LANGUAGE plpgsql AS $$
				BEGIN
					EXECUTE 'INSERT INTO dyn_items (id, name) VALUES (1, ''kept'')';
					BEGIN
						EXECUTE 'CREATE TABLE inner_rollback (id INTEGER PRIMARY KEY)';
						RAISE EXCEPTION 'inner ddl fail';
					EXCEPTION WHEN OTHERS THEN
						NULL;
					END;
				END $$`)
			exec("CALL caught_ddl()")
			if err := db.QueryRow("SELECT count(*) FROM dyn_items").Scan(&n); err != nil || n != 1 {
				t.Fatalf("outer write lost: n=%d err=%v", n, err)
			}
			if _, err := db.Query("SELECT * FROM inner_rollback"); err == nil {
				t.Fatal("inner_rollback table survived exception rollback")
			}

			// Drop table via dynamic EXECUTE.
			exec(`CREATE PROCEDURE drop_dyn(tbl TEXT) LANGUAGE plpgsql AS $$
				BEGIN
					EXECUTE 'DROP TABLE ' || tbl;
				END $$`)
			exec("CALL drop_dyn('dyn_items')")
			if _, err := db.Query("SELECT * FROM dyn_items"); err == nil {
				t.Fatal("dyn_items still exists after DROP")
			}
		})
	}
}

func TestRecordFieldAssignment(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "memory" {
				db = OpenMemory()
			} else {
				var err error
				db, err = sql.Open("vibedb", filepath.Join(t.TempDir(), "rec_assign.vdb"))
				if err != nil {
					t.Fatal(err)
				}
			}
			defer db.Close()
			db.SetMaxOpenConns(1)

			for _, q := range []string{
				"CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)",
				"INSERT INTO items (id, label) VALUES (1, 'orig')",
				`CREATE PROCEDURE mutate_rec(OUT out_id INTEGER, OUT out_label TEXT) LANGUAGE plpgsql AS $$
					DECLARE r RECORD;
					BEGIN
						SELECT id, label INTO STRICT r FROM items WHERE id = 1;
						r.id := r.id + 10;
						r.label = 'edited:' || r.label;
						INSERT INTO items (id, label) VALUES (r.id, r.label);
						r.label := NULL;
						ASSERT r.label IS NULL;
						r.label := 'final';
						out_id := r.id;
						out_label := r.label;
					END $$`,
				`CREATE PROCEDURE assign_unassigned() LANGUAGE plpgsql AS $$
					DECLARE r RECORD;
					BEGIN
						r.id := 1;
					END $$`,
				`CREATE PROCEDURE assign_missing() LANGUAGE plpgsql AS $$
					DECLARE r RECORD;
					BEGIN
						SELECT id INTO STRICT r FROM items WHERE id = 1;
						r.nonexistent := 'boom';
					END $$`,
			} {
				if _, err := db.Exec(q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}

			var outID int
			var outLabel string
			if err := db.QueryRow("CALL mutate_rec(NULL, NULL)").Scan(&outID, &outLabel); err != nil {
				t.Fatal(err)
			}
			if outID != 11 || outLabel != "final" {
				t.Fatalf("got (%d, %q) want (11, final)", outID, outLabel)
			}
			var saved string
			if err := db.QueryRow("SELECT label FROM items WHERE id = 11").Scan(&saved); err != nil || saved != "edited:orig" {
				t.Fatalf("saved=%q want=edited:orig err=%v", saved, err)
			}

			// Works in DO blocks as well.
			if _, err := db.Exec(`DO $$
				DECLARE r RECORD;
				BEGIN
					SELECT id, label INTO STRICT r FROM items WHERE id = 1;
					r.id := 22;
					r.label := 'from_do';
					INSERT INTO items (id, label) VALUES (r.id, r.label);
				END $$`); err != nil {
				t.Fatal(err)
			}
			if err := db.QueryRow("SELECT label FROM items WHERE id = 22").Scan(&saved); err != nil || saved != "from_do" {
				t.Fatalf("saved=%q want=from_do err=%v", saved, err)
			}

			// Unassigned record field assignment -> 55000.
			_, err := db.Exec("CALL assign_unassigned()")
			requireExtSQLState(t, err, "55000")

			// Missing field assignment -> 42703.
			_, err = db.Exec("CALL assign_missing()")
			requireExtSQLState(t, err, "42703")

			// Field assignment on non-record variable rejected at compile time.
			_, err = db.Exec(`CREATE PROCEDURE bad_nonrec() LANGUAGE plpgsql AS $$
				DECLARE x INTEGER := 1;
				BEGIN
					x.foo := 2;
				END $$`)
			if err == nil {
				t.Fatal("expected compile error for non-record field assignment")
			}
		})
	}
}
