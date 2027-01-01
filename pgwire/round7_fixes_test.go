package pgwire

import (
	"bytes"
	"encoding/binary"
	"math"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

func TestRound7BindNumericTextNormalization(t *testing.T) {
	cases := []struct {
		raw  string
		want string
	}{
		{raw: ".01 ", want: "0.01"},
		{raw: " .01", want: "0.01"},
		{raw: " .01 ", want: "0.01"},
		{raw: ".5", want: "0.5"},
		{raw: "-.01 ", want: "-0.01"},
		{raw: "-.5", want: "-0.5"},
		{raw: "+.01", want: "0.01"},
		{raw: "+.1e2", want: "0.1e2"},
		{raw: "1.", want: "1"},
		{raw: "-1.", want: "-1"},
		{raw: "1.e5", want: "1e5"},
		{raw: "1_000.2_5", want: "1000.25"},
		{raw: "-0.", want: "0"},
		{raw: "+0.0 ", want: "0"},
		{raw: "00012.3400", want: "12.3400"},
	}
	for _, tc := range cases {
		t.Run(tc.raw, func(t *testing.T) {
			stmt := &prepared{wireParams: 1, paramOIDs: []int32{oidNumeric}}
			m := &frontendMessage{
				params:       [][]byte{[]byte(tc.raw)},
				paramFormats: []int16{formatText},
			}
			reserved := m.paramDecodeReserve(stmt)
			decodeStore := make([]byte, 0, reserved)
			var slot boundValueSlot
			val, err := bindParameter([]byte(tc.raw), formatText, oidNumeric, sqldriver.ParamScalar, sqldriver.ParamTypeUnspecified, &slot, &decodeStore)
			if err != nil {
				t.Fatalf("bindParameter(%q): unexpected error: %v", tc.raw, err)
			}
			if cap(decodeStore) > reserved {
				t.Fatalf("bindParameter(%q): decodeStore cap=%d grew past reserved=%d", tc.raw, cap(decodeStore), reserved)
			}
			num, ok := val.(*query.Number)
			if !ok {
				t.Fatalf("bindParameter(%q): got %T, want *query.Number", tc.raw, val)
			}
			if !vibejson.ValidNumber([]byte(*num)) {
				t.Fatalf("bindParameter(%q): produced invalid JSON number %q", tc.raw, *num)
			}
			if string(*num) != tc.want {
				t.Fatalf("bindParameter(%q): got %q, want %q", tc.raw, *num, tc.want)
			}
		})
	}
}

func TestRound7CopyExactDecimalSlot(t *testing.T) {
	col := sqldriver.ColumnInfo{SQLType: "NUMERIC(38,10)", Types: sqlast.TypeNumber}
	cases := []struct {
		raw  string
		want string
	}{
		{raw: "9007199254740993.25", want: "9007199254740993.25"},
		{raw: "123456789012345678901234567890.0000000001", want: "123456789012345678901234567890.0000000001"},
		{raw: ".01 ", want: "0.01"},
		{raw: "-.05", want: "-0.05"},
		{raw: "+12.50", want: "12.50"},
		{raw: "10.", want: "10"},
	}
	var slot copyValueSlot
	for _, tc := range cases {
		val, err := convertCopyFieldSlot([]byte(tc.raw), col, &slot)
		if err != nil {
			t.Fatalf("convertCopyFieldSlot(%q): %v", tc.raw, err)
		}
		num, ok := val.(*query.Number)
		if !ok {
			t.Fatalf("convertCopyFieldSlot(%q): got %T (%v), want *query.Number", tc.raw, val, val)
		}
		if string(*num) != tc.want {
			t.Fatalf("convertCopyFieldSlot(%q): got %q, want %q", tc.raw, *num, tc.want)
		}
	}
	for _, bad := range []string{"NaN", "Infinity", "-Infinity", "not_a_number"} {
		if _, err := convertCopyFieldSlot([]byte(bad), col, &slot); err == nil {
			t.Fatalf("convertCopyFieldSlot(%q): expected error", bad)
		}
	}
}

func TestRound7CopyToQueryAliasesBinaryAndText(t *testing.T) {
	c := connect(t)
	requireWireOK(t, c.query(`CREATE TABLE r7_items (id BIGINT PRIMARY KEY, score DOUBLE PRECISION, active BOOLEAN, ts TIMESTAMPTZ)`))
	requireWireOK(t, c.query(`INSERT INTO r7_items (id, score, active, ts) VALUES (42, 3.5, true, '2025-01-02T03:04:05Z')`))

	// Binary COPY with column aliases must encode using the source column types.
	c.send(msgQuery, append([]byte(`COPY (SELECT id AS item_id, score AS s, active AS flag, ts AS created FROM r7_items) TO STDOUT (FORMAT BINARY)`), 0))
	msgs := c.until(msgReadyForQuery)
	requireWireOK(t, msgs)
	var bin bytes.Buffer
	for _, m := range msgs {
		if m.tag == msgCopyData {
			bin.Write(m.body)
		}
	}
	data := bin.Bytes()
	if !bytes.HasPrefix(data, []byte(copyBinarySignature)) {
		t.Fatalf("missing COPY binary signature")
	}
	off := len(copyBinarySignature) + 8
	if fc := int16(binary.BigEndian.Uint16(data[off : off+2])); fc != 4 {
		t.Fatalf("field count = %d, want 4", fc)
	}
	off += 2
	// item_id (int8 = 8 bytes)
	if fl := int32(binary.BigEndian.Uint32(data[off : off+4])); fl != 8 {
		t.Fatalf("item_id binary length = %d, want 8", fl)
	}
	off += 4
	if id := int64(binary.BigEndian.Uint64(data[off : off+8])); id != 42 {
		t.Fatalf("item_id = %d, want 42", id)
	}
	off += 8
	// s (float8 = 8 bytes)
	if fl := int32(binary.BigEndian.Uint32(data[off : off+4])); fl != 8 {
		t.Fatalf("s binary length = %d, want 8", fl)
	}
	off += 4
	if f := math.Float64frombits(binary.BigEndian.Uint64(data[off : off+8])); f != 3.5 {
		t.Fatalf("s = %v, want 3.5", f)
	}
	off += 8
	// flag (bool = 1 byte)
	if fl := int32(binary.BigEndian.Uint32(data[off : off+4])); fl != 1 || data[off+4] != 1 {
		t.Fatalf("flag binary = len %d val %x, want len 1 val 1", fl, data[off+4])
	}
	off += 5
	// created (timestamptz = 8 bytes)
	if fl := int32(binary.BigEndian.Uint32(data[off : off+4])); fl != 8 {
		t.Fatalf("created binary length = %d, want 8", fl)
	}

	// Text COPY with aliased timestamptz must still format as PostgreSQL timestamp text.
	c.send(msgQuery, append([]byte(`COPY (SELECT ts AS created FROM r7_items) TO STDOUT`), 0))
	msgs = c.until(msgReadyForQuery)
	requireWireOK(t, msgs)
	var txt bytes.Buffer
	for _, m := range msgs {
		if m.tag == msgCopyData {
			txt.Write(m.body)
		}
	}
	got := strings.TrimSpace(txt.String())
	if strings.Contains(got, "T") {
		t.Fatalf("aliased timestamptz COPY text used ISO 'T' format %q instead of PG text format", got)
	}
}

func TestRound7SameSyncPipelineStopsOnFirstFailure(t *testing.T) {
	c := connect(t)
	requireWireOK(t, c.query(`CREATE TABLE r7_pipe (id BIGINT PRIMARY KEY, note TEXT)`))
	requireWireOK(t, c.query(`INSERT INTO r7_pipe (id, note) VALUES (1, 'existing')`))

	const ins = `INSERT INTO r7_pipe (id, note) VALUES ($1, $2)`
	c.send(msgParse, parseMsg("ins", ins, oidInt8, oidText))
	c.send(msgSync, nil)
	requireWireOK(t, c.until(msgReadyForQuery))

	// Same Sync batch: stmt 1 hits duplicate PK; stmt 2 is a disjoint key and
	// MUST NOT execute or commit.
	var batch []byte
	batch = appendFrontendFrame(batch, msgBind, bindMsg("", "ins", []int16{formatText, formatText}, [][]byte{[]byte("1"), []byte("dup")}, nil))
	batch = appendFrontendFrame(batch, msgExecute, executeMsg("", 0))
	batch = appendFrontendFrame(batch, msgBind, bindMsg("", "ins", []int16{formatText, formatText}, [][]byte{[]byte("2"), []byte("must_not_commit")}, nil))
	batch = appendFrontendFrame(batch, msgExecute, executeMsg("", 0))
	batch = appendFrontendFrame(batch, msgSync, nil)
	c.sendRaw(batch)

	msgs := c.until(msgReadyForQuery)
	expectError(t, msgs, sqlstateUniqueViolation)
	if countTag(msgs, msgCommandComplete) != 0 {
		t.Fatalf("expected no CommandComplete after failure in same Sync batch, got %s", tags(msgs))
	}

	rows := rowsOf(t, c.query(`SELECT id FROM r7_pipe ORDER BY id`))
	if len(rows) != 1 || string(rows[0][0]) != "1" {
		t.Fatalf("rows after failed same-Sync batch = %v, want only id=1", rows)
	}
}

func TestRound7ArrayEncoderTrimsWhitespaceNull(t *testing.T) {
	enc := arrayEncoder{arrayOp: arrayOpFor(1007, formatText)}
	got, err := enc.value([]byte(" null \t"))
	if err != nil {
		t.Fatalf("arrayEncoder.value whitespace null: %v", err)
	}
	if got != nil {
		t.Fatalf("arrayEncoder.value whitespace null = %q, want nil", got)
	}

	val, err := enc.value([]byte(" 42 "))
	if err != nil {
		t.Fatalf("arrayEncoder.value whitespace int: %v", err)
	}
	if string(val) != "42" {
		t.Fatalf("arrayEncoder.value whitespace int = %q, want 42", val)
	}

	// Verify full array text encoding with whitespace around NULL elements.
	cell, err := query.ParseJSONCell([]byte(`[1, null, 3]`))
	if err != nil {
		t.Fatalf("ParseJSONCell: %v", err)
	}
	out, err := enc.appendArray(nil, &cell, math.MaxInt)
	if err != nil {
		t.Fatalf("appendArray: %v", err)
	}
	if string(out[4:]) != "{1,NULL,3}" {
		t.Fatalf("appendArray = %q, want {1,NULL,3}", out[4:])
	}
}

func TestRound7SuspendedPortalFinalCommandCompleteCount(t *testing.T) {
	c := connect(t)
	requireWireOK(t, c.query(`CREATE TABLE r7_portal (id BIGINT PRIMARY KEY)`))
	requireWireOK(t, c.query(`INSERT INTO r7_portal (id) VALUES (1), (2)`))

	requireWireOK(t, c.query(`BEGIN`))
	c.send(msgParse, parseMsg("", `SELECT id FROM r7_portal ORDER BY id`))
	c.send(msgBind, bindMsg("p2", "", nil, nil, nil))
	c.send(msgExecute, executeMsg("p2", 2))
	c.send(msgSync, nil)
	page1 := c.until(msgReadyForQuery)
	requireWireOK(t, page1)
	if !has(page1, msgPortalSuspended) || len(rowsOf(t, page1)) != 2 {
		t.Fatalf("tx page1: tags=%s rows=%d, want PortalSuspended with 2 rows", tags(page1), len(rowsOf(t, page1)))
	}

	c.send(msgExecute, executeMsg("p2", 2))
	c.send(msgSync, nil)
	page2 := c.until(msgReadyForQuery)
	requireWireOK(t, page2)
	if len(rowsOf(t, page2)) != 0 {
		t.Fatalf("tx page2 rows = %d, want 0", len(rowsOf(t, page2)))
	}
	if tag := commandTagOf(t, page2); tag != "SELECT 0" {
		t.Fatalf("tx page2 CommandComplete tag = %q, want SELECT 0", tag)
	}
	requireWireOK(t, c.query(`COMMIT`))
}
