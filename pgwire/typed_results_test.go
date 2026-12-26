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
	wantOIDs := []int32{oidText, oidInt4, oidFloat8, oidBool}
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

func TestDataRowAllNativeTypedOIDs(t *testing.T) {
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

	// Verify invalid values in binary format fail.
	badCells, _ := querySingleRowCells(t,
		[]string{`{"bad":"not-a-valid-value"}`},
		`SELECT bad FROM items`,
	)
	for _, typ := range []columnType{typeDate, typeTime, typeTimestamp, typeTimestamptz, typeUUID, typeNumeric} {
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
	// rowEncoder.verify on all 7 native typed OIDs.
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
	w := newWriter(&sink, 2*retainedBuffer)

	// Small message stays within retainedBuffer and keeps its output buffer.
	w.begin(msgDataRow)
	w.raw(bytes.Repeat([]byte("a"), 1024))
	w.end()
	if err := w.flush(); err != nil {
		t.Fatalf("flush small: %v", err)
	}
	if cap(w.out) == 0 || cap(w.out) > retainedBuffer {
		t.Fatalf("small message cap(w.out) = %d, want in (0, %d]", cap(w.out), retainedBuffer)
	}

	// Oversized message (> retainedBuffer) releases w.out on flush.
	w.begin(msgDataRow)
	w.raw(bytes.Repeat([]byte("b"), retainedBuffer+4096))
	w.end()
	if cap(w.out) <= retainedBuffer {
		t.Fatalf("expected oversized w.out cap > %d before flush, got %d", retainedBuffer, cap(w.out))
	}
	if err := w.flush(); err != nil {
		t.Fatalf("flush oversized: %v", err)
	}
	if w.out != nil || cap(w.out) != 0 {
		t.Fatalf("after flush oversized cap(w.out) = %d, want 0 (released)", cap(w.out))
	}

	// Auto-flush in end() when len(out) >= flushAt also releases oversized buffers.
	w = newWriter(&sink, 16<<10)
	w.begin(msgDataRow)
	w.raw(bytes.Repeat([]byte("c"), retainedBuffer+4096))
	w.end()
	if w.out != nil || cap(w.out) != 0 {
		t.Fatalf("after auto-flush oversized cap(w.out) = %d, want 0 (released)", cap(w.out))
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
		if format == formatBinary && (len(raw) != 4 || binary.BigEndian.Uint32(raw) != 6) || format == formatText && string(raw) != "6" {
			t.Fatalf("length format %d: %x", format, raw)
		}
		for i := 1; i < len(cells); i++ {
			if _, err := appendDataRow(nil, cells[i:i+1], []column{{typ: typeInt4}}, []int16{format}); err == nil {
				t.Fatalf("invalid int4 encoded: %s", cells[i])
			}
		}
	}
}

func TestTypedResultsComplexMultiTenantTextOutput(t *testing.T) {
	srv, err := NewServer(testDatabase(t, "items", nil), Options{Auth: Trust(), Database: "typed", DefaultTypedResults: true})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "tester", "database": "typed"})

	for _, ddl := range []string{
		`CREATE TABLE accounts (
			tenant_id integer NOT NULL,
			account_id text NOT NULL,
			name text NOT NULL,
			name_tsv tsvector NOT NULL,
			PRIMARY KEY (tenant_id, account_id)
		)`,
		`CREATE TABLE entities (
			tenant_id integer NOT NULL,
			entity_id text NOT NULL,
			kind text NOT NULL,
			title text NOT NULL,
			title_tsv tsvector NOT NULL,
			attrs jsonb NOT NULL,
			disabled boolean NOT NULL DEFAULT false,
			hidden boolean NOT NULL DEFAULT false,
			is_public boolean NOT NULL DEFAULT false,
			deleted_at bigint,
			last_event_at bigint,
			created_at bigint NOT NULL,
			PRIMARY KEY (tenant_id, entity_id)
		)`,
		`CREATE TABLE memberships (
			tenant_id integer NOT NULL,
			entity_id text NOT NULL,
			account_id text NOT NULL,
			deleted_at bigint,
			PRIMARY KEY (tenant_id, entity_id, account_id)
		)`,
	} {
		requireWireOK(t, c.query(ddl))
	}

	requireWireOK(t, c.query(`INSERT INTO accounts (tenant_id, account_id, name, name_tsv) VALUES
		(1, 'acct-00001', 'person-0001', to_tsvector('simple', 'person member')),
		(1, 'acct-00002', 'person-0002', to_tsvector('simple', 'rareacct01 member')),
		(1, 'acct-00010', 'team-0010', to_tsvector('simple', 'team member'))`))
	requireWireOK(t, c.query(`INSERT INTO entities (tenant_id, entity_id, kind, title, title_tsv, attrs, disabled, hidden, is_public, deleted_at, last_event_at, created_at) VALUES
		(1, 'ent-000101', 'group', 'alpha one', to_tsvector('simple', 'rareterm01 group'), '{"tier":"gold","region":"eu"}'::jsonb, false, false, true, NULL, 1700000002000, 1700000001000),
		(1, 'ent-000102', 'direct', 'beta two', to_tsvector('simple', 'alpha direct'), '{"tier":"gold","region":"eu"}'::jsonb, false, false, false, NULL, 1700000003000, 1700000001500)`))
	requireWireOK(t, c.query(`INSERT INTO memberships (tenant_id, entity_id, account_id, deleted_at) VALUES
		(1, 'ent-000101', 'acct-00001', NULL),
		(1, 'ent-000101', 'acct-00002', NULL),
		(1, 'ent-000101', 'acct-00010', NULL),
		(1, 'ent-000102', 'acct-00010', NULL)`))

	queries := []struct {
		name     string
		sql      string
		wantOIDs []int32
		wantRow  []string
	}{
		{
			name: "aliased_select",
			sql:  `SELECT e.entity_id FROM entities e WHERE e.tenant_id = 1 ORDER BY e.entity_id ASC LIMIT 1`,
			wantOIDs: []int32{
				oidText,
			},
			wantRow: []string{"ent-000101"},
		},
		{
			name: "cross_table_or_exists",
			sql: `SELECT e.entity_id
FROM entities e
WHERE e.tenant_id = 1
  AND e.deleted_at IS NULL
  AND (
    e.title_tsv @@ to_tsquery('simple', 'rareterm01')
    OR EXISTS (
      SELECT 1
      FROM memberships m
      JOIN accounts a ON a.tenant_id = m.tenant_id AND a.account_id = m.account_id
      WHERE m.tenant_id = e.tenant_id
        AND m.entity_id = e.entity_id
        AND m.deleted_at IS NULL
        AND a.name_tsv @@ to_tsquery('simple', 'rareacct01')
    )
  )
ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
LIMIT 1`,
			wantOIDs: []int32{oidText},
			wantRow:  []string{"ent-000101"},
		},
		{
			name: "materialized_cte_lateral",
			sql: `WITH filtered AS MATERIALIZED (
  SELECT e.tenant_id, e.entity_id,
    ROW_NUMBER() OVER (ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC) AS _row_order
  FROM entities e
  WHERE e.tenant_id = 1
    AND e.deleted_at IS NULL
    AND EXISTS (
      SELECT 1 FROM memberships m
      WHERE m.tenant_id = e.tenant_id AND m.entity_id = e.entity_id AND m.account_id = 'acct-00010' AND m.deleted_at IS NULL
    )
  ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
  LIMIT 1
)
SELECT f.entity_id, a.account_id
FROM filtered f
JOIN LATERAL (
  SELECT m.account_id FROM memberships m
  WHERE m.tenant_id = f.tenant_id AND m.entity_id = f.entity_id AND m.deleted_at IS NULL
  ORDER BY m.account_id ASC LIMIT 1
) a ON true
ORDER BY f._row_order`,
			wantOIDs: []int32{oidText, oidText},
			wantRow:  []string{"ent-000102", "acct-00010"},
		},
		{
			name: "semi_join_attrs",
			sql: `SELECT e.entity_id
FROM entities e
WHERE e.tenant_id = 1
  AND e.deleted_at IS NULL
  AND e.disabled IS NOT true
  AND e.hidden IS NOT true
  AND e.attrs @> '{"tier":"gold"}'::jsonb
  AND EXISTS (
    SELECT 1 FROM memberships m
    WHERE m.tenant_id = e.tenant_id AND m.entity_id = e.entity_id AND m.account_id = 'acct-00010' AND m.deleted_at IS NULL
  )
ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
LIMIT 1`,
			wantOIDs: []int32{oidText},
			wantRow:  []string{"ent-000102"},
		},
		{
			name: "multi_member_intersection",
			sql: `SELECT e.entity_id
FROM entities e
WHERE e.tenant_id = 1
  AND e.deleted_at IS NULL
  AND NOT (e.attrs ? 'suppressed_reason')
  AND EXISTS (
    SELECT 1 FROM memberships m
    WHERE m.tenant_id = e.tenant_id AND m.entity_id = e.entity_id AND m.account_id = 'acct-00001' AND m.deleted_at IS NULL
  )
  AND EXISTS (
    SELECT 1 FROM memberships m
    WHERE m.tenant_id = e.tenant_id AND m.entity_id = e.entity_id AND m.account_id = 'acct-00002' AND m.deleted_at IS NULL
  )
ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
LIMIT 1`,
			wantOIDs: []int32{oidText},
			wantRow:  []string{"ent-000101"},
		},
	}

	checkResult := func(t *testing.T, label string, msgs []backendMessage, wantOIDs []int32, wantRow []string) {
		t.Helper()
		requireWireOK(t, msgs)
		desc := decodeRowDescription(t, find(t, msgs, msgRowDescription).body)
		if len(desc) != len(wantOIDs) {
			t.Fatalf("%s: got %d cols, want %d", label, len(desc), len(wantOIDs))
		}
		for i, wantOID := range wantOIDs {
			if desc[i].oid != wantOID {
				t.Fatalf("%s: col[%d] (%s) OID = %d, want %d", label, i, desc[i].name, desc[i].oid, wantOID)
			}
		}
		rows := rowsOf(t, msgs)
		if len(rows) != 1 || len(rows[0]) != len(wantRow) {
			t.Fatalf("%s: rows = %q, want single row %q", label, rows, wantRow)
		}
		for i, want := range wantRow {
			if got := string(rows[0][i]); got != want {
				t.Fatalf("%s: col[%d] = %q, want unquoted %q", label, i, got, want)
			}
		}
	}

	for _, q := range queries {
		t.Run("simple/"+q.name, func(t *testing.T) {
			checkResult(t, "simple/"+q.name, c.query(q.sql), q.wantOIDs, q.wantRow)
		})
		t.Run("extended/"+q.name, func(t *testing.T) {
			c.send(msgParse, parseMsg("", q.sql))
			c.send(msgBind, bindMsg("", "", nil, nil, nil))
			c.send(msgDescribe, append([]byte{'P'}, 0))
			c.send(msgExecute, executeMsg("", 1))
			c.send(msgSync, nil)
			checkResult(t, "extended/"+q.name, c.until(msgReadyForQuery), q.wantOIDs, q.wantRow)
		})
	}
}
