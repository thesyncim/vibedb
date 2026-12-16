package pgwire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strings"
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

func TestCellWireSizeMatchesAppendDataRowAllNativeTypedOIDs(t *testing.T) {
	cells, _ := querySingleRowCells(t,
		[]string{`{
			"d":"2026-05-01",
			"tm":"14:30:15.5",
			"ts":"2026-05-01 14:30:15.123456",
			"tstz":"2026-05-01T14:30:15.123456Z",
			"u":"550e8400-e29b-41d4-a716-446655440000",
			"bhex":"\\xdeadbeef",
			"bempty":"\\x",
			"braw":"hello-raw",
			"binvalid":"\\xZZ",
			"num":12345.67,
			"numstr":"-99999999999999999999.12345",
			"numzero":"0.00",
			"numsci":"1.25e6",
			"numnan":"NaN"
		}`},
		`SELECT d, tm, ts, tstz, u, bhex, bempty, braw, binvalid, num, numstr, numzero, numsci, numnan FROM items`,
	)
	cols := []column{
		{name: "d", typ: typeDate},
		{name: "tm", typ: typeTime},
		{name: "ts", typ: typeTimestamp},
		{name: "tstz", typ: typeTimestamptz},
		{name: "u", typ: typeUUID},
		{name: "bhex", typ: typeBytea},
		{name: "bempty", typ: typeBytea},
		{name: "braw", typ: typeBytea},
		{name: "binvalid", typ: typeBytea},
		{name: "num", typ: typeNumeric},
		{name: "numstr", typ: typeNumeric},
		{name: "numzero", typ: typeNumeric},
		{name: "numsci", typ: typeNumeric},
		{name: "numnan", typ: typeNumeric},
	}

	for _, format := range []int16{formatText, formatBinary} {
		frame, err := appendDataRow(nil, cells, cols, []int16{format})
		if err != nil {
			t.Fatalf("appendDataRow(format=%d): %v", format, err)
		}
		fields := decodeSingleDataRowFrame(t, frame)
		if len(fields) != len(cols) {
			t.Fatalf("format=%d decoded %d fields, want %d", format, len(fields), len(cols))
		}
		for i, col := range cols {
			gotSize, err := cellWireSize(cells[i], col.typ, format)
			if err != nil {
				t.Fatalf("cellWireSize(col=%s, format=%d): %v", col.name, format, err)
			}
			if gotSize != len(fields[i]) {
				t.Fatalf("col=%s format=%d: cellWireSize=%d != len(appendDataRow)=%d (val=%x)",
					col.name, format, gotSize, len(fields[i]), fields[i])
			}
		}
	}

	// Verify bytea raw vs hex text and binary encodings explicitly.
	txtFrame, err := appendDataRow(nil, cells, cols, []int16{formatText})
	if err != nil {
		t.Fatal(err)
	}
	txtFields := decodeSingleDataRowFrame(t, txtFrame)
	if string(txtFields[5]) != `\xdeadbeef` {
		t.Fatalf("bytea hex text = %q, want \\xdeadbeef", txtFields[5])
	}
	if string(txtFields[6]) != `\x` {
		t.Fatalf("bytea empty hex text = %q, want \\x", txtFields[6])
	}
	if string(txtFields[7]) != `\x68656c6c6f2d726177` {
		t.Fatalf("bytea raw text = %q, want \\x68656c6c6f2d726177", txtFields[7])
	}

	binFrame, err := appendDataRow(nil, cells, cols, []int16{formatBinary})
	if err != nil {
		t.Fatal(err)
	}
	binFields := decodeSingleDataRowFrame(t, binFrame)
	if !bytes.Equal(binFields[5], []byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Fatalf("bytea hex binary = %x, want deadbeef", binFields[5])
	}
	if len(binFields[6]) != 0 {
		t.Fatalf("bytea empty hex binary = %x, want empty", binFields[6])
	}
	if string(binFields[7]) != "hello-raw" {
		t.Fatalf("bytea raw binary = %q, want hello-raw", binFields[7])
	}

	// Verify invalid values in binary format fail consistently in both cellWireSize and appendDataRow.
	badCells, _ := querySingleRowCells(t,
		[]string{`{"bad":"not-a-valid-value"}`},
		`SELECT bad FROM items`,
	)
	for _, typ := range []columnType{typeDate, typeTime, typeTimestamp, typeTimestamptz, typeUUID, typeNumeric} {
		if _, err := cellWireSize(badCells[0], typ, formatBinary); err == nil {
			t.Fatalf("cellWireSize(oid=%d, binary) expected error on invalid value", typ.oid)
		}
		if _, err := appendDataRow(nil, badCells, []column{{name: "bad", typ: typ}}, []int16{formatBinary}); err == nil {
			t.Fatalf("appendDataRow(oid=%d, binary) expected error on invalid value", typ.oid)
		}
	}
}

func TestPostgreSQLTypedResultsLargeAndBoundedPortals(t *testing.T) {
	srv, err := NewServer(testDatabase(t, "items", nil), Options{Auth: Trust(), Database: "typed"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "bob", "database": "typed"})

	requireWireOK(t, c.query(`CREATE TABLE typed_large (
		id INTEGER PRIMARY KEY,
		d DATE NOT NULL,
		tm TIME NOT NULL,
		ts TIMESTAMP NOT NULL,
		tstz TIMESTAMPTZ NOT NULL,
		u UUID NOT NULL,
		raw BYTEA NOT NULL,
		amt NUMERIC(12,2) NOT NULL
	)`))

	// Insert enough rows with a ~256-byte bytea payload so total wire result size
	// exceeds retainedBuffer (64 KiB) in both text and binary wire formats, forcing
	// checkDataRows -> cellWireSize on all 7 native typed OIDs.
	const totalRows = 320
	hexPayload := `\x` + strings.Repeat("ab", 256) // 514 bytes text, 256 bytes binary
	for start := 1; start <= totalRows; start += 40 {
		var sb strings.Builder
		sb.WriteString(`INSERT INTO typed_large (id, d, tm, ts, tstz, u, raw, amt) VALUES `)
		for id := start; id < start+40 && id <= totalRows; id++ {
			if id > start {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb,
				"(%d, '2026-05-01', '14:30:15.5', '2026-05-01 14:30:15', '2026-05-01T14:30:15Z', '550e8400-e29b-41d4-a716-446655440000', '%s', %d.25)",
				id, hexPayload, id,
			)
		}
		requireWireOK(t, c.query(sb.String()))
	}

	requireWireOK(t, c.query(`SET vibedb.typed_results = on`))

	wantOIDs := []int32{oidDate, oidTime, oidTimestamp, oidTimestamptz, oidUUID, oidBytea, oidNumeric}
	selectSQL := `SELECT d, tm, ts, tstz, u, raw, amt FROM typed_large ORDER BY id`

	// 1. >64 KiB simple text result set.
	txtMsgs := c.query(selectSQL)
	requireWireOK(t, txtMsgs)
	txtDesc := decodeRowDescription(t, find(t, txtMsgs, msgRowDescription).body)
	for i, want := range wantOIDs {
		if txtDesc[i].oid != want {
			t.Fatalf("large text col[%d] OID = %d, want %d", i, txtDesc[i].oid, want)
		}
	}
	if got := len(rowsOf(t, txtMsgs)); got != totalRows {
		t.Fatalf("large text row count = %d, want %d", got, totalRows)
	}

	// 2. >64 KiB extended binary result set.
	c.send(msgParse, parseMsg("large_bin", selectSQL))
	c.send(msgBind, bindMsg("", "large_bin", nil, nil, []int16{formatBinary}))
	c.send(msgDescribe, append([]byte{'P'}, 0))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	binMsgs := c.until(msgReadyForQuery)
	requireWireOK(t, binMsgs)
	binDesc := decodeRowDescription(t, find(t, binMsgs, msgRowDescription).body)
	for i, want := range wantOIDs {
		if binDesc[i].oid != want || binDesc[i].format != formatBinary {
			t.Fatalf("large binary col[%d] = (oid=%d fmt=%d), want (%d %d)", i, binDesc[i].oid, binDesc[i].format, want, formatBinary)
		}
	}
	binRows := rowsOf(t, binMsgs)
	if len(binRows) != totalRows {
		t.Fatalf("large binary row count = %d, want %d", len(binRows), totalRows)
	}
	if len(binRows[0][5]) != 256 {
		t.Fatalf("large binary bytea len = %d, want 256", len(binRows[0][5]))
	}

	// 3. Bounded portal execution (maxRows > 0) in both text and binary modes
	// inside an explicit transaction block so the suspended portal survives Sync.
	for _, tc := range []struct {
		name   string
		format int16
	}{
		{"text", formatText},
		{"binary", formatBinary},
	} {
		requireWireOK(t, c.query(`BEGIN`))
		stmtName := "bounded_" + tc.name
		portalName := "p_" + tc.name
		c.send(msgParse, parseMsg(stmtName, selectSQL))
		c.send(msgBind, bindMsg(portalName, stmtName, nil, nil, []int16{tc.format}))
		c.send(msgDescribe, append([]byte{'P'}, append([]byte(portalName), 0)...))
		c.send(msgExecute, executeMsg(portalName, 7))
		c.send(msgSync, nil)
		page1 := c.until(msgReadyForQuery)
		requireWireOK(t, page1)
		find(t, page1, msgPortalSuspended)
		if got := len(rowsOf(t, page1)); got != 7 {
			t.Fatalf("bounded %s page 1 rows = %d, want 7", tc.name, got)
		}

		// Resume the suspended portal to completion.
		c.send(msgExecute, executeMsg(portalName, 0))
		c.send(msgSync, nil)
		page2 := c.until(msgReadyForQuery)
		requireWireOK(t, page2)
		if got := len(rowsOf(t, page2)); got != totalRows-7 {
			t.Fatalf("bounded %s page 2 rows = %d, want %d", tc.name, got, totalRows-7)
		}
		requireWireOK(t, c.query(`COMMIT`))
	}
}

func TestWriterFlushReleasesOversizedBuffer(t *testing.T) {
	var sink bytes.Buffer
	w := newWriter(&sink, 16<<10)

	// Small message stays within retainedBuffer and keeps its scratch buffer.
	w.begin(msgDataRow)
	w.raw(bytes.Repeat([]byte("a"), 1024))
	w.end()
	if err := w.flush(); err != nil {
		t.Fatalf("flush small: %v", err)
	}
	if cap(w.buf) == 0 || cap(w.buf) > retainedBuffer {
		t.Fatalf("small message cap(w.buf) = %d, want in (0, %d]", cap(w.buf), retainedBuffer)
	}

	// Oversized message (> retainedBuffer) releases w.buf on flush.
	w.begin(msgDataRow)
	w.raw(bytes.Repeat([]byte("b"), retainedBuffer+4096))
	w.end()
	if cap(w.buf) <= retainedBuffer {
		t.Fatalf("expected oversized w.buf cap > %d before flush, got %d", retainedBuffer, cap(w.buf))
	}
	if err := w.flush(); err != nil {
		t.Fatalf("flush oversized: %v", err)
	}
	if w.buf != nil || cap(w.buf) != 0 {
		t.Fatalf("after flush oversized cap(w.buf) = %d, want 0 (released)", cap(w.buf))
	}

	// Subsequent messages still work cleanly.
	sink.Reset()
	w.readyForQuery(statusIdle)
	if err := w.flush(); err != nil {
		t.Fatalf("flush follow-up: %v", err)
	}
	if got := sink.Bytes(); len(got) != 6 || got[0] != msgReadyForQuery || got[5] != statusIdle {
		t.Fatalf("follow-up ReadyForQuery bytes = %x", got)
	}
}

func TestServerDefaultTypedResults(t *testing.T) {
	srv, err := NewServer(testDatabase(t, "items", nil), Options{Auth: Trust(), Database: "typed", DefaultTypedResults: true})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	c := dial(t, srv)
	c.startup(map[string]string{"user": "bob", "database": "typed"})
	requireWireOK(t, c.query("CREATE TABLE typed_default (id INTEGER PRIMARY KEY, label TEXT)"))
	for _, tc := range []struct {
		command string
		oid     int32
	}{
		{"", oidText}, {"SET vibedb.typed_results = off", oidJSON}, {"RESET vibedb.typed_results", oidText}, {"SET vibedb.typed_results = off", oidJSON}, {"RESET ALL", oidText},
	} {
		if tc.command != "" {
			requireWireOK(t, c.query(tc.command))
		}
		msgs := c.query("SELECT label FROM typed_default")
		requireWireOK(t, msgs)
		cols := decodeRowDescription(t, find(t, msgs, msgRowDescription).body)
		if len(cols) != 1 || cols[0].oid != tc.oid {
			t.Fatalf("after %q: columns %+v, want OID %d", tc.command, cols, tc.oid)
		}
	}
}

func TestTypedLengthResults(t *testing.T) {
	srv, err := NewServer(testDatabase(t, "items", nil), Options{Auth: Trust(), Database: "typed", DefaultTypedResults: true})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	c := dial(t, srv)
	c.startup(map[string]string{"user": "bob", "database": "typed"})
	msgs := c.query("SELECT length('été'), char_length('é'), character_length('hello'), octet_length('é')")
	requireWireOK(t, msgs)
	desc := decodeRowDescription(t, find(t, msgs, msgRowDescription).body)
	rows := rowsOf(t, msgs)
	if len(desc) != 4 || len(rows) != 1 {
		t.Fatalf("description %v, rows %q", desc, rows)
	}
	for i, want := range []string{"3", "1", "5", "2"} {
		if desc[i].oid != oidInt4 || desc[i].size != 4 || string(rows[0][i]) != want {
			t.Fatalf("column %d: %+v, %q", i, desc[i], rows[0][i])
		}
	}
	cells, _ := querySingleRowCells(t, []string{`{"v":"abcdef","big":2147483648,"f":1.5}`}, "SELECT char_length(v), big, f FROM items")
	for _, format := range []int16{formatText, formatBinary} {
		frame, err := appendDataRow(nil, cells[:1], []column{{typ: typeInt4}}, []int16{format})
		if err != nil {
			t.Fatal(err)
		}
		raw := decodeSingleDataRowFrame(t, frame)[0]
		n, err := cellWireSize(cells[0], typeInt4, format)
		if err != nil || len(raw) != n {
			t.Fatalf("int4 length = %d, want %d, %v", len(raw), n, err)
		}
		if format == formatBinary && (len(raw) != 4 || binary.BigEndian.Uint32(raw) != 6) || format == formatText && string(raw) != "6" {
			t.Fatalf("length format %d: %x", format, raw)
		}
		for i := 1; i < len(cells); i++ {
			if _, err := cellWireSize(cells[i], typeInt4, format); err == nil {
				t.Fatalf("invalid int4 passed preflight: %s", cells[i])
			}
			if _, err := appendDataRow(nil, cells[i:i+1], []column{{typ: typeInt4}}, []int16{format}); err == nil {
				t.Fatalf("invalid int4 encoded: %s", cells[i])
			}
		}
	}
}
