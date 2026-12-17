package pgwire

import (
	"io"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
)

func checkRoutineTag(t *testing.T, msgs []backendMessage, want string) {
	t.Helper()
	if has(msgs, msgErrorResponse) {
		t.Fatalf("%s: %s", want, formatError(find(t, msgs, msgErrorResponse).body))
	}
	if has(msgs, msgRowDescription) || has(msgs, msgDataRow) || countTag(msgs, msgCommandComplete) != 1 || commandTagOf(t, msgs) != want {
		t.Fatalf("%s: unexpected response %s", want, tags(msgs))
	}
}

func TestProcedureWire(t *testing.T) {
	for _, protocol := range []string{"simple", "extended"} {
		t.Run(protocol, func(t *testing.T) {
			c := connectSQLCatalog(t)
			exec := func(query, tag string) {
				t.Helper()
				var msgs []backendMessage
				if protocol == "simple" {
					msgs = c.query(query)
				} else {
					msgs = extendedSQL(c, query, nil)
				}
				checkRoutineTag(t, msgs, tag)
				if protocol == "extended" && !has(msgs, msgNoData) {
					t.Fatalf("missing NoData for %s", query)
				}
			}
			exec("CREATE TABLE proc_sink (id INTEGER PRIMARY KEY)", "CREATE TABLE")
			exec("CREATE PROCEDURE public.add_row(n integer) LANGUAGE SQL AS $$ INSERT INTO proc_sink (id) VALUES ($1) $$", "CREATE PROCEDURE")
			exec("CALL public.add_row(1)", "CALL")
			exec("CREATE OR REPLACE PROCEDURE public.add_row(n integer) LANGUAGE SQL AS $$ INSERT INTO proc_sink (id) VALUES ($1) $$", "CREATE PROCEDURE")
			exec("CALL public.add_row(2)", "CALL")
			checkRoutineTag(t, c.query("BEGIN"), "BEGIN")
			exec("CALL public.add_row(9)", "CALL")
			checkRoutineTag(t, c.query("ROLLBACK"), "ROLLBACK")
			exec("DROP PROCEDURE public.add_row(integer)", "DROP PROCEDURE")
			exec("DROP PROCEDURE IF EXISTS public.add_row(integer)", "DROP PROCEDURE")
			if rows := rowsOf(t, requireSelect(t, c, "SELECT id FROM proc_sink ORDER BY id")); len(rows) != 2 || string(rows[0][0]) != "1" || string(rows[1][0]) != "2" {
				t.Fatalf("rows %q", rows)
			}
		})
	}
}

func TestProcedureNamedBind(t *testing.T) {
	c := connectSQLCatalog(t)
	checkRoutineTag(t, c.query("CREATE TABLE proc_sink (id INTEGER PRIMARY KEY)"), "CREATE TABLE")
	checkRoutineTag(t, c.query("CREATE PROCEDURE add_row(n integer) LANGUAGE SQL AS $$ INSERT INTO proc_sink (id) VALUES ($1) $$"), "CREATE PROCEDURE")
	c.send(msgParse, parseMsg("add", "CALL add_row($1)", oidInt4))
	c.send(msgDescribe, describeMsg(targetStatement, "add"))
	c.send(msgSync, nil)
	msgs := c.until(msgReadyForQuery)
	if has(msgs, msgErrorResponse) {
		t.Fatal(formatError(find(t, msgs, msgErrorResponse).body))
	}
	if got := decodeParameterDescription(t, find(t, msgs, msgParameterDesc).body); len(got) != 1 || got[0] != oidInt4 || !has(msgs, msgNoData) {
		t.Fatalf("describe %v %s", got, tags(msgs))
	}
	for _, value := range []struct {
		format int16
		data   []byte
	}{
		{formatText, []byte("3")}, {formatBinary, []byte{0, 0, 0, 4}},
	} {
		c.send(msgBind, bindMsg("", "add", []int16{value.format}, [][]byte{value.data}, nil))
		c.send(msgDescribe, describeMsg(targetPortal, ""))
		c.send(msgExecute, executeMsg("", 0))
		c.send(msgSync, nil)
		msgs = c.until(msgReadyForQuery)
		checkRoutineTag(t, msgs, "CALL")
		if !has(msgs, msgNoData) {
			t.Fatal("expected NoData")
		}
	}
	if rows := rowsOf(t, requireSelect(t, c, "SELECT id FROM proc_sink ORDER BY id")); len(rows) != 2 || string(rows[0][0]) != "3" || string(rows[1][0]) != "4" {
		t.Fatalf("rows %q", rows)
	}
}

func TestDoWire(t *testing.T) {
	c := connectSQLCatalog(t)
	checkRoutineTag(t, c.query("DO $$ BEGIN NULL; END $$;"), "DO")
	checkRoutineTag(t, extendedSQL(c, "DO $$ DECLARE i int := 0; BEGIN FOR j IN 1..3 LOOP i := i + j; END LOOP; IF i <> 6 THEN RAISE EXCEPTION 'bad'; END IF; END $$;", nil), "DO")
	expectError(t, c.query("DO $$ BEGIN RAISE EXCEPTION 'boom'; END $$;"), "P0001")
	expectError(t, extendedSQL(c, "DO $$ BEGIN RAISE EXCEPTION 'boom'; END $$;", nil), "P0001")
}

func BenchmarkProcedureCommandTag(b *testing.B) {
	var buf [32]byte
	b.ReportAllocs()
	for b.Loop() {
		_ = appendRuntimeCommandTag(buf[:0], sqlast.KindCall, 1, "")
	}
}

// Exercise the cached simple-query path through command encoding. The
// embedded backend handles the statement. No socket latency is included.
func BenchmarkRoutineSimpleWire(b *testing.B) {
	db := testDatabase(b, "items", nil)
	srv, err := NewServer(db, Options{Auth: Trust()})
	if err != nil {
		b.Fatal(err)
	}
	defer srv.Close()
	backend, err := srv.backend.NewSession(b.Context(), SessionIdentity{User: "tester"})
	if err != nil {
		b.Fatal(err)
	}
	defer backend.Close()
	s := &session{server: srv, sql: backend, user: "tester", w: newWriter(io.Discard, 4096), statements: make(map[string]*prepared), portals: make(map[string]*portal)}
	defer s.clearSimpleCache()
	run := func(b *testing.B, q string) {
		if err := s.runSimple(q); err != nil {
			b.Fatal(err)
		}
		if err := s.w.flush(); err != nil {
			b.Fatal(err)
		}
	}
	run(b, "CREATE TABLE proc_sink (id INTEGER PRIMARY KEY)")
	run(b, "CREATE PROCEDURE remove_row(n integer) LANGUAGE SQL AS $$ DELETE FROM proc_sink WHERE id = $1 $$")
	for _, stmt := range []struct{ name, sql string }{{"call", "CALL remove_row(1)"}, {"do", "DO $$ BEGIN NULL; END $$"}} {
		b.Run(stmt.name, func(b *testing.B) {
			run(b, stmt.sql)
			b.ReportAllocs()
			for b.Loop() {
				run(b, stmt.sql)
			}
		})
	}
}
