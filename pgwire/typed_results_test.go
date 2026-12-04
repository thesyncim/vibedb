package pgwire

import (
	"bytes"
	"encoding/binary"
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

func TestPostgreSQLTypedResultsSpecializedOIDsBinaryAndText(t *testing.T) {
	srv, err := NewServer(testDatabase(t, "items", nil), Options{Auth: Trust(), Database: "typed"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "bob", "database": "typed"})

	requireWireOK(t, c.query(`CREATE TABLE events (
		id TEXT PRIMARY KEY,
		d DATE NOT NULL,
		tm TIME NOT NULL,
		ts TIMESTAMP NOT NULL,
		tstz TIMESTAMPTZ NOT NULL,
		u UUID NOT NULL,
		raw BYTEA NOT NULL,
		amt NUMERIC(12,2) NOT NULL
	)`))
	requireWireOK(t, c.query(`SET vibedb.typed_results = on`))
	insMsgs := c.query(`INSERT INTO events (id, d, tm, ts, tstz, u, raw, amt) VALUES (
		'e1', '2026-05-01', '14:30:15.5', '2026-05-01 14:30:15', '2026-05-01T14:30:15Z',
		'550e8400-e29b-41d4-a716-446655440000', '\xdeadbeef', 12345.67
	) RETURNING id, d, u, amt`)
	retDesc := decodeRowDescription(t, find(t, insMsgs, msgRowDescription).body)
	wantRetOIDs := []int32{oidText, oidDate, oidUUID, oidNumeric}
	for i, want := range wantRetOIDs {
		if retDesc[i].oid != want {
			t.Fatalf("RETURNING col[%d] (%s) OID = %d, want %d", i, retDesc[i].name, retDesc[i].oid, want)
		}
	}

	// Text format check over SELECT with table alias and SELECT *.
	txtMsgs := c.query(`SELECT e.d, e.tm, e.ts, e.tstz, e.u, e.raw, e.amt FROM events e WHERE e.id = 'e1'`)
	txtDesc := decodeRowDescription(t, find(t, txtMsgs, msgRowDescription).body)
	wantOIDs := []int32{oidDate, oidTime, oidTimestamp, oidTimestamptz, oidUUID, oidBytea, oidNumeric}
	for i, want := range wantOIDs {
		if txtDesc[i].oid != want {
			t.Fatalf("text col[%d] (%s) OID = %d, want %d", i, txtDesc[i].name, txtDesc[i].oid, want)
		}
	}
	txtRows := rowsOf(t, txtMsgs)
	if len(txtRows) != 1 ||
		string(txtRows[0][0]) != "2026-05-01" ||
		string(txtRows[0][4]) != "550e8400-e29b-41d4-a716-446655440000" ||
		string(txtRows[0][5]) != `\xdeadbeef` ||
		string(txtRows[0][6]) != "12345.67" {
		t.Fatalf("text rows = %q", txtRows)
	}

	// Binary format check via extended Parse/Bind(formatBinary)/Execute!
	c.send(msgParse, parseMsg("bin_ev", `SELECT d, tm, ts, tstz, u, raw, amt FROM events WHERE id = 'e1'`))
	c.send(msgBind, bindMsg("", "bin_ev", nil, nil, []int16{formatBinary}))
	c.send(msgDescribe, append([]byte{'P'}, 0))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	binMsgs := c.until(msgReadyForQuery)
	binDesc := decodeRowDescription(t, find(t, binMsgs, msgRowDescription).body)
	for i, want := range wantOIDs {
		if binDesc[i].oid != want || binDesc[i].format != formatBinary {
			t.Fatalf("binary col[%d] = (oid=%d fmt=%d), want (%d %d)", i, binDesc[i].oid, binDesc[i].format, want, formatBinary)
		}
	}
	binRows := rowsOf(t, binMsgs)
	if len(binRows) != 1 {
		t.Fatalf("binary rows count = %d, want 1", len(binRows))
	}
	// Date: 2026-05-01 - 2000-01-01 = 9617 days.
	if got := int32(binary.BigEndian.Uint32(binRows[0][0])); got != 9617 {
		t.Fatalf("binary date days = %d, want 9617", got)
	}
	// Time: 14:30:15.5 = (14*3600 + 30*60 + 15)*1e6 + 500000 = 52215500000 us.
	if got := int64(binary.BigEndian.Uint64(binRows[0][1])); got != 52215500000 {
		t.Fatalf("binary time us = %d, want 52215500000", got)
	}
	// UUID: 16 raw bytes.
	wantUUID := []byte{0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00}
	if !bytes.Equal(binRows[0][4], wantUUID) {
		t.Fatalf("binary uuid = %x, want %x", binRows[0][4], wantUUID)
	}
	// Bytea: 0xdeadbeef raw bytes.
	if !bytes.Equal(binRows[0][5], []byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Fatalf("binary bytea = %x, want deadbeef", binRows[0][5])
	}
	// Numeric 12345.67 -> ndigits=3, weight=1, sign=0, dscale=2, digits=[1, 2345, 6700].
	wantNum := []byte{0, 3, 0, 1, 0, 0, 0, 2, 0, 1, 0x09, 0x29, 0x1a, 0x2c}
	if !bytes.Equal(binRows[0][6], wantNum) {
		t.Fatalf("binary numeric = %x, want %x", binRows[0][6], wantNum)
	}
}
