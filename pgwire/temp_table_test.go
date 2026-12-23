package pgwire

import (
	"strings"
	"testing"
)

func TestTempTablePGWireLifecycleCopyAndDiscard(t *testing.T) {
	srv := newTestServer(t, Options{})
	c1 := dial(t, srv)
	c1.startup(map[string]string{"user": "tester", "database": "app"})
	c2 := dial(t, srv)
	c2.startup(map[string]string{"user": "tester", "database": "app"})

	// Permanent table for shadowing verification.
	wireOK(t, c1.query(`CREATE TABLE shared_tbl (id INT PRIMARY KEY, v TEXT)`))
	wireOK(t, c1.query(`INSERT INTO shared_tbl (id, v) VALUES (1, 'perm')`))

	// Invalid ON COMMIT on permanent table -> SQLSTATE 42601.
	expectError(t, c1.query(`CREATE TABLE bad_on_commit (id INT PRIMARY KEY) ON COMMIT DROP`), sqlstateSyntaxError)

	// Multi-statement simple query with BEGIN; CREATE TEMP TABLE ... ON COMMIT DROP; INSERT; SELECT; COMMIT;
	multiMsgs := c1.query(`BEGIN; CREATE TEMP TABLE ms_drop (id INT PRIMARY KEY, v TEXT) ON COMMIT DROP; INSERT INTO ms_drop (id, v) VALUES (1, 'inside'); SELECT v FROM ms_drop; COMMIT`)
	wireOK(t, multiMsgs)
	if rows := rowsOf(t, multiMsgs); len(rows) != 1 || string(rows[0][0]) != `"inside"` {
		t.Fatalf("multi-statement temp rows = %q, want [[\"inside\"]]", rows)
	}
	// Dropped on commit!
	expectError(t, c1.query(`SELECT id FROM ms_drop`), sqlstateUndefinedTable)

	// Shadowing + COPY FROM / COPY TO on pg_temp.shared_tbl
	wireOK(t, c1.query(`CREATE TEMP TABLE shared_tbl (id INT PRIMARY KEY, v TEXT)`))
	c1.send(msgQuery, append([]byte(`COPY pg_temp.shared_tbl (id, v) FROM STDIN`), 0))
	resp := c1.recv()
	if resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse, got %q (%s)", resp.tag, string(resp.body))
	}
	c1.send(msgCopyData, []byte("10\ttemp-a\n20\ttemp-b\n"))
	c1.send(msgCopyDone, nil)
	wireOK(t, c1.until(msgReadyForQuery))

	rows1 := rowsOf(t, c1.query(`SELECT id, v FROM shared_tbl ORDER BY id`))
	if len(rows1) != 2 || string(rows1[0][1]) != `"temp-a"` || string(rows1[1][1]) != `"temp-b"` {
		t.Fatalf("c1 shadowed temp rows = %q", rows1)
	}
	// c2 still sees permanent row.
	rows2 := rowsOf(t, c2.query(`SELECT id, v FROM shared_tbl ORDER BY id`))
	if len(rows2) != 1 || string(rows2[0][1]) != `"perm"` {
		t.Fatalf("c2 permanent rows = %q, want [[1 \"perm\"]]", rows2)
	}

	// COPY TO STDOUT from pg_temp.shared_tbl.
	outMsgs := c1.query(`COPY pg_temp.shared_tbl (id, v) TO STDOUT`)
	wireOK(t, outMsgs)
	var copyOut strings.Builder
	for _, m := range outMsgs {
		if m.tag == msgCopyData {
			copyOut.Write(m.body)
		}
	}
	if copyOut.String() != "10\ttemp-a\n20\ttemp-b\n" {
		t.Fatalf("COPY pg_temp.shared_tbl TO STDOUT = %q, want %q", copyOut.String(), "10\ttemp-a\n20\ttemp-b\n")
	}

	// DISCARD ALL drops session temp tables, exposing permanent shared_tbl again.
	wireOK(t, c1.query(`DISCARD ALL`))
	rows1After := rowsOf(t, c1.query(`SELECT id, v FROM shared_tbl ORDER BY id`))
	if len(rows1After) != 1 || string(rows1After[0][1]) != `"perm"` {
		t.Fatalf("c1 after DISCARD ALL = %q, want [[1 \"perm\"]]", rows1After)
	}
}
