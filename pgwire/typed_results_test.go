package pgwire

import (
	"testing"
)

func TestPostgreSQLTypedResultsProjection(t *testing.T) {
	srv, err := NewServer(testDatabase(t, "items", nil), Options{Auth: Trust(), Database: "typed"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "bob", "database": "typed"})

	requireWireOK(t, c.query(`CREATE TABLE typed_items (id TEXT PRIMARY KEY, name TEXT NOT NULL, qty INTEGER NOT NULL, price DOUBLE PRECISION NOT NULL, active BOOLEAN NOT NULL)`))
	requireWireOK(t, c.query(`INSERT INTO typed_items (id, name, qty, price, active) VALUES ('i1', 'widget', 42, 3.5, true)`))

	// Default (off): plain projections remain json (OID 114), text is JSON-quoted.
	defaultMsgs := c.query(`SELECT name, qty, price, active FROM typed_items WHERE id = 'i1'`)
	defaultDesc := decodeRowDescription(t, find(t, defaultMsgs, msgRowDescription).body)
	for i, col := range defaultDesc {
		if col.oid != oidJSON {
			t.Fatalf("default col[%d] (%s) OID = %d, want oidJSON (%d)", i, col.name, col.oid, oidJSON)
		}
	}
	defaultRows := rowsOf(t, defaultMsgs)
	if len(defaultRows) != 1 || string(defaultRows[0][0]) != `"widget"` {
		t.Fatalf("default rows = %q, want JSON-quoted \"widget\"", defaultRows)
	}

	// Enable native typed results: plain projections emit text/int8/float8/bool OIDs and unquoted text!
	requireWireOK(t, c.query(`SET vibedb.typed_results = on`))
	typedMsgs := c.query(`SELECT name, qty, price, active FROM typed_items WHERE id = 'i1'`)
	typedDesc := decodeRowDescription(t, find(t, typedMsgs, msgRowDescription).body)
	wantOIDs := []int32{oidText, oidInt8, oidFloat8, oidBool}
	for i, want := range wantOIDs {
		if typedDesc[i].oid != want {
			t.Fatalf("typed col[%d] (%s) OID = %d, want %d", i, typedDesc[i].name, typedDesc[i].oid, want)
		}
	}
	typedRows := rowsOf(t, typedMsgs)
	if len(typedRows) != 1 ||
		string(typedRows[0][0]) != "widget" ||
		string(typedRows[0][1]) != "42" ||
		string(typedRows[0][2]) != "3.5" ||
		string(typedRows[0][3]) != "t" {
		t.Fatalf("typed rows = %q, want [widget 42 3.5 t]", typedRows)
	}

	// Resetting returns cleanly to JSON OID 114 (clearing simple query cache too).
	requireWireOK(t, c.query(`RESET vibedb.typed_results`))
	resetMsgs := c.query(`SELECT name, qty, price, active FROM typed_items WHERE id = 'i1'`)
	resetDesc := decodeRowDescription(t, find(t, resetMsgs, msgRowDescription).body)
	if resetDesc[0].oid != oidJSON {
		t.Fatalf("after RESET col[0] OID = %d, want oidJSON (%d)", resetDesc[0].oid, oidJSON)
	}
}
