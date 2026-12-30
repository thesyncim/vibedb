package pgwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibekit/pgv3enc"
	"io"
	"math"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

func bindParameter(
	raw []byte,
	format int16,
	oid int32,
	role sqldriver.ParamKind,
	inferred sqldriver.ParamType,
	slot *boundValueSlot,
	decodeStore *[]byte,
) (any, error) {
	return bindParameterWithJSONContainer(raw, format, oid, role, inferred, false, slot, decodeStore)
}

func encodeBinaryInt32(v int32) []byte {
	return binary.BigEndian.AppendUint32(nil, uint32(v))
}

func encodeBinaryInt64(v int64) []byte {
	return binary.BigEndian.AppendUint64(nil, uint64(v))
}

func encodeBinaryNumericRaw(ndigits, weight int16, sign, dscale uint16, digits ...uint16) []byte {
	out := make([]byte, 0, 8+2*len(digits))
	out = binary.BigEndian.AppendUint16(out, uint16(ndigits))
	out = binary.BigEndian.AppendUint16(out, uint16(weight))
	out = binary.BigEndian.AppendUint16(out, sign)
	out = binary.BigEndian.AppendUint16(out, dscale)
	for _, d := range digits {
		out = binary.BigEndian.AppendUint16(out, d)
	}
	return out
}

func pgMicrosOf(t time.Time) int64 {
	u := t.UTC()
	return (u.Unix()-pgEpochUnix)*1_000_000 + int64(u.Nanosecond()/1000)
}

func TestTypedParametersRoundTripBinaryAndText(t *testing.T) {
	srv, err := NewServer(testDatabase(t, "items", nil), Options{Auth: Trust(), Database: "typed"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "bob", "database": "typed"})

	requireWireOK(t, c.query(`CREATE TABLE typed_events (
		id TEXT PRIMARY KEY,
		d DATE,
		tm TIME,
		ts TIMESTAMP,
		tstz TIMESTAMPTZ,
		u UUID,
		raw BYTEA,
		amt NUMERIC(24,6)
	)`))
	requireWireOK(t, c.query(`SET vibedb.typed_results = on`))

	insertOIDs := []int32{
		oidText, oidDate, oidTime, oidTimestamp, oidTimestamptz, oidUUID, oidBytea, oidNumeric,
	}
	insertSQL := `INSERT INTO typed_events (id, d, tm, ts, tstz, u, raw, amt) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`
	c.send(msgParse, parseMsg("ins_ev", insertSQL, insertOIDs...))
	c.send(msgDescribe, describeMsg(targetStatement, "ins_ev"))
	c.send(msgSync, nil)
	parseMsgs := c.until(msgReadyForQuery)
	requireWireOK(t, parseMsgs)

	gotParamOIDs := decodeParameterDescription(t, find(t, parseMsgs, msgParameterDesc).body)
	if len(gotParamOIDs) != len(insertOIDs) {
		t.Fatalf("ParameterDescription len = %d, want %d", len(gotParamOIDs), len(insertOIDs))
	}
	for i, want := range insertOIDs {
		if gotParamOIDs[i] != want {
			t.Fatalf("ParameterDescription[%d] = %d, want %d", i, gotParamOIDs[i], want)
		}
	}

	// 1. Insert using binary format for all 7 typed scalar OIDs.
	tsVal := time.Date(2026, 5, 1, 14, 30, 15, 123456000, time.UTC)
	tsMicros := pgMicrosOf(tsVal)
	uuidRaw := []byte{0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00}
	byteaRaw := []byte{0x00, 0xde, 0xad, 0xbe, 0xef, 0xff}
	// 900719925474099312.345000 (> 2^53, preserves exact digits and trailing scale zeros)
	numBin, err := pgv3enc.AppendNumericBinary(nil, "900719925474099312.345000")
	if err != nil {
		t.Fatal(err)
	}
	binParams := [][]byte{
		[]byte("bin1"),
		encodeBinaryInt32(9617),        // 2026-05-01
		encodeBinaryInt64(52215500000), // 14:30:15.5
		encodeBinaryInt64(tsMicros),    // 2026-05-01 14:30:15.123456
		encodeBinaryInt64(tsMicros),    // 2026-05-01T14:30:15.123456Z
		uuidRaw,                        // 550e8400-e29b-41d4-a716-446655440000
		byteaRaw,                       // \x00deadbeefff
		numBin,                         // 900719925474099312.345000
	}
	c.send(msgBind, bindMsg("", "ins_ev", []int16{formatBinary}, binParams, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	requireWireOK(t, c.until(msgReadyForQuery))

	// Verify text result mode for bin1.
	selText := c.query(`SELECT d, tm, ts, tstz, u, raw, amt FROM typed_events WHERE id = 'bin1'`)
	requireWireOK(t, selText)
	textRows := rowsOf(t, selText)
	wantText := []string{
		"2026-05-01",
		"14:30:15.5",
		"2026-05-01 14:30:15.123456",
		"2026-05-01 14:30:15.123456+00",
		"550e8400-e29b-41d4-a716-446655440000",
		`\x00deadbeefff`,
		"900719925474099312.345000",
	}
	if len(textRows) != 1 || len(textRows[0]) != len(wantText) {
		t.Fatalf("bin1 text rows = %q", textRows)
	}
	for i, want := range wantText {
		if string(textRows[0][i]) != want {
			t.Fatalf("bin1 text col[%d] = %q, want %q", i, string(textRows[0][i]), want)
		}
	}

	// Verify binary result mode for bin1 is the exact bit-for-bit inverse.
	c.send(msgParse, parseMsg("sel_bin", `SELECT d, tm, ts, tstz, u, raw, amt FROM typed_events WHERE id = $1`, oidText))
	c.send(msgBind, bindMsg("", "sel_bin", []int16{formatText}, [][]byte{[]byte("bin1")}, []int16{formatBinary}))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	selBinMsgs := c.until(msgReadyForQuery)
	requireWireOK(t, selBinMsgs)
	binRows := rowsOf(t, selBinMsgs)
	if len(binRows) != 1 || len(binRows[0]) != 7 {
		t.Fatalf("bin1 binary rows = %v", binRows)
	}
	for i := range 7 {
		if !bytes.Equal(binRows[0][i], binParams[i+1]) {
			t.Fatalf("bin1 binary round-trip col[%d] = %x, want %x", i, binRows[0][i], binParams[i+1])
		}
	}

	// 2. Insert pre-2000 negative temporal offsets, empty bytea, and negative fractional numeric in binary.
	negNumBin, err := pgv3enc.AppendNumericBinary(nil, "-0.000500")
	if err != nil {
		t.Fatal(err)
	}
	preY2KParams := [][]byte{
		[]byte("pre_y2k"),
		encodeBinaryInt32(-1),      // 1999-12-31
		encodeBinaryInt64(1),       // 00:00:00.000001
		encodeBinaryInt64(-500000), // 1999-12-31 23:59:59.5
		encodeBinaryInt64(-1),      // 1999-12-31T23:59:59.999999Z
		make([]byte, 16),           // 00000000-0000-0000-0000-000000000000
		[]byte{},                   // empty non-NULL bytea -> \x
		negNumBin,                  // -0.000500
	}
	c.send(msgBind, bindMsg("", "ins_ev", []int16{formatBinary}, preY2KParams, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	requireWireOK(t, c.until(msgReadyForQuery))

	selPreText := c.query(`SELECT d, tm, ts, tstz, u, raw, amt FROM typed_events WHERE id = 'pre_y2k'`)
	requireWireOK(t, selPreText)
	preTextRows := rowsOf(t, selPreText)
	wantPreText := []string{
		"1999-12-31",
		"00:00:00.000001",
		"1999-12-31 23:59:59.5",
		"1999-12-31 23:59:59.999999+00",
		"00000000-0000-0000-0000-000000000000",
		`\x`,
		"-0.000500",
	}
	for i, want := range wantPreText {
		if string(preTextRows[0][i]) != want {
			t.Fatalf("pre_y2k text col[%d] = %q, want %q", i, string(preTextRows[0][i]), want)
		}
	}

	c.send(msgBind, bindMsg("", "sel_bin", []int16{formatText}, [][]byte{[]byte("pre_y2k")}, []int16{formatBinary}))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	preBinRows := rowsOf(t, c.until(msgReadyForQuery))
	for i := range 7 {
		if !bytes.Equal(preBinRows[0][i], preY2KParams[i+1]) {
			t.Fatalf("pre_y2k binary round-trip col[%d] = %x, want %x", i, preBinRows[0][i], preY2KParams[i+1])
		}
	}

	// 3. Insert using text format with realistic non-canonical PG/pgx spellings.
	textParams := [][]byte{
		[]byte("txt1"),
		[]byte("  2026-05-01  "),
		[]byte("14:30:15.500000"),
		[]byte("2026-05-01 14:30:15.123456"),
		[]byte("2026-05-01 16:30:15.123456+02:00"),
		[]byte("{550E8400-E29B-41D4-A716-446655440000}"),
		[]byte(`\000\336\255\276\357\377`),
		[]byte("900719925474099312.345000"),
	}
	c.send(msgBind, bindMsg("", "ins_ev", []int16{formatText}, textParams, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	requireWireOK(t, c.until(msgReadyForQuery))

	c.send(msgBind, bindMsg("", "sel_bin", []int16{formatText}, [][]byte{[]byte("txt1")}, []int16{formatBinary}))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	txtBinRows := rowsOf(t, c.until(msgReadyForQuery))
	for i := range 7 {
		if !bytes.Equal(txtBinRows[0][i], binParams[i+1]) {
			t.Fatalf("txt1 binary round-trip col[%d] = %x, want %x", i, txtBinRows[0][i], binParams[i+1])
		}
	}

	// 4. Cross-format WHERE equality: text query matches bin1+txt1, binary query matches bin1+txt1.
	whereSQL := `SELECT id FROM typed_events WHERE d = $1 AND tm = $2 AND ts = $3 AND tstz = $4 AND u = $5 AND raw = $6 AND amt = $7 ORDER BY id`
	c.send(msgParse, parseMsg("where_all", whereSQL, insertOIDs[1:]...))
	c.send(msgBind, bindMsg("", "where_all", []int16{formatText}, textParams[1:], nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	whereTxtRows := rowsOf(t, c.until(msgReadyForQuery))
	if len(whereTxtRows) != 2 || string(whereTxtRows[0][0]) != "bin1" || string(whereTxtRows[1][0]) != "txt1" {
		t.Fatalf("text WHERE rows = %q, want [bin1 txt1]", whereTxtRows)
	}

	c.send(msgBind, bindMsg("", "where_all", []int16{formatBinary}, binParams[1:], nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	whereBinRows := rowsOf(t, c.until(msgReadyForQuery))
	if len(whereBinRows) != 2 || string(whereBinRows[0][0]) != "bin1" || string(whereBinRows[1][0]) != "txt1" {
		t.Fatalf("binary WHERE rows = %q, want [bin1 txt1]", whereBinRows)
	}

	// 5. INSERT ... RETURNING with binary params and binary results.
	retSQL := insertSQL + ` RETURNING d, tm, ts, tstz, u, raw, amt`
	c.send(msgParse, parseMsg("ins_ret", retSQL, insertOIDs...))
	retParams := append([][]byte{[]byte("ret1")}, binParams[1:]...)
	c.send(msgBind, bindMsg("", "ins_ret", []int16{formatBinary}, retParams, []int16{formatBinary}))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	retMsgs := c.until(msgReadyForQuery)
	requireWireOK(t, retMsgs)
	retRows := rowsOf(t, retMsgs)
	if len(retRows) != 1 || len(retRows[0]) != 7 {
		t.Fatalf("RETURNING rows = %v", retRows)
	}
	for i := range 7 {
		if !bytes.Equal(retRows[0][i], binParams[i+1]) {
			t.Fatalf("RETURNING binary col[%d] = %x, want %x", i, retRows[0][i], binParams[i+1])
		}
	}

	// 6. NULL binding for all 7 OIDs in both binary and text formats.
	for _, tc := range []struct {
		id  string
		fmt int16
	}{
		{id: "null_bin", fmt: formatBinary},
		{id: "null_txt", fmt: formatText},
	} {
		nullParams := [][]byte{[]byte(tc.id), nil, nil, nil, nil, nil, nil, nil}
		c.send(msgBind, bindMsg("", "ins_ev", []int16{tc.fmt}, nullParams, nil))
		c.send(msgExecute, executeMsg("", 0))
		c.send(msgSync, nil)
		requireWireOK(t, c.until(msgReadyForQuery))

		c.send(msgBind, bindMsg("", "sel_bin", []int16{formatText}, [][]byte{[]byte(tc.id)}, []int16{tc.fmt}))
		c.send(msgExecute, executeMsg("", 0))
		c.send(msgSync, nil)
		nullRows := rowsOf(t, c.until(msgReadyForQuery))
		if len(nullRows) != 1 || len(nullRows[0]) != 7 {
			t.Fatalf("%s rows = %v", tc.id, nullRows)
		}
		for i, cell := range nullRows[0] {
			if cell != nil {
				t.Fatalf("%s col[%d] = %q, want SQL NULL", tc.id, i, cell)
			}
		}
	}
}

func TestByteaScalarAndDocumentSlotCoexist(t *testing.T) {
	srv, err := NewServer(testDatabase(t, "items", nil), Options{Auth: Trust(), Database: "typed"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "bob", "database": "typed"})

	requireWireOK(t, c.query(`CREATE TABLE blobs (id TEXT PRIMARY KEY, payload BYTEA)`))
	requireWireOK(t, c.query(`SET vibedb.typed_results = on`))

	// Scalar BYTEA parameter in binary mode encodes raw bytes to hex `\x...`.
	rawPayload := []byte{0x00, 0x01, 0xfe, 0xff}
	c.send(msgParse, parseMsg("ins_blob", `INSERT INTO blobs (id, payload) VALUES ($1, $2)`, oidText, oidBytea))
	c.send(msgBind, bindMsg("", "ins_blob", []int16{formatText, formatBinary}, [][]byte{[]byte("b1"), rawPayload}, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	requireWireOK(t, c.until(msgReadyForQuery))

	// Whole-document "$doc" parameter with oidBytea in binary mode still accepts raw JSON bytes.
	docJSON := []byte(`{"id":"b1","payload":"\\x010203"}`)
	c.send(msgParse, parseMsg("upd_doc", `UPDATE blobs SET "$doc" = $1 WHERE id = $2`, oidBytea, oidText))
	c.send(msgBind, bindMsg("", "upd_doc", []int16{formatBinary, formatText}, [][]byte{docJSON, []byte("b1")}, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	requireWireOK(t, c.until(msgReadyForQuery))

	c.send(msgParse, parseMsg("sel_blob", `SELECT payload FROM blobs WHERE id = $1`, oidText))
	c.send(msgBind, bindMsg("", "sel_blob", []int16{formatText}, [][]byte{[]byte("b1")}, []int16{formatBinary}))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	rows := rowsOf(t, c.until(msgReadyForQuery))
	if len(rows) != 1 || !bytes.Equal(rows[0][0], []byte{0x01, 0x02, 0x03}) {
		t.Fatalf("after document bytea update, payload = %x, want 010203", rows)
	}
}

func TestBinaryNumericExactDecodingAndRoundTrip(t *testing.T) {
	t.Run("round-trip via appendPGNumericBinary", func(t *testing.T) {
		cases := []string{
			"0",
			"0.0",
			"0.00",
			"0.0000",
			"1",
			"-1",
			"42",
			"-42",
			"9999",
			"10000",
			"-10000",
			"12345.67",
			"-12345.67",
			"12345.6700",
			"5.00",
			"-5.00",
			"0.5",
			"-0.5",
			"0.000005",
			"0.0000050",
			"0.00000001",
			"-0.0000000100",
			"1230000000000",
			"-1230000000000.00",
			"123456789012345678901234567890.98765432109876543210",
			"-99999999999999999999999999999999999999.999999999999",
		}
		for _, want := range cases {
			wire, err := pgv3enc.AppendNumericBinary(nil, want)
			if err != nil {
				t.Fatalf("pgv3enc.AppendNumericBinary(%q): %v", want, err)
			}
			got, err := appendDecodedBinaryNumeric(nil, wire)
			if err != nil {
				t.Fatalf("appendDecodedBinaryNumeric(%q): %v", want, err)
			}
			if string(got) != want {
				t.Fatalf("binary numeric round-trip(%q) = %q", want, string(got))
			}
			if !vibejson.ValidNumber(got) {
				t.Fatalf("decoded numeric %q is not a valid JSON number", got)
			}
			if bound := pgv3enc.BinaryNumericMaxLen(wire); bound < len(got) {
				t.Fatalf("pgv3enc.BinaryNumericMaxLen(%q) = %d < decoded len %d", want, bound, len(got))
			}
		}
	})

	t.Run("non-canonical and boundary binary numerics", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			raw  []byte
			want string
		}{
			{
				name: "negative zero normalizes to 0",
				raw:  encodeBinaryNumericRaw(0, 0, pgNumericNeg, 0),
				want: "0",
			},
			{
				name: "zero with dscale=3",
				raw:  encodeBinaryNumericRaw(0, 0, pgNumericPos, 3),
				want: "0.000",
			},
			{
				name: "non-canonical all-zero digits",
				raw:  encodeBinaryNumericRaw(2, 1, pgNumericNeg, 2, 0, 0),
				want: "0.00",
			},
			{
				name: "leading and trailing zero groups",
				raw:  encodeBinaryNumericRaw(4, 1, pgNumericPos, 2, 0, 12, 3400, 0),
				want: "12.34",
			},
			{
				name: "implicit trailing integer zero groups",
				raw:  encodeBinaryNumericRaw(2, 3, pgNumericPos, 0, 1, 2300),
				want: "1230000000000",
			},
			{
				name: "dscale smaller than actual fractional digits preserves precision",
				raw:  encodeBinaryNumericRaw(1, -1, pgNumericPos, 0, 5000),
				want: "0.5",
			},
			{
				name: "max weight 32767",
				raw:  encodeBinaryNumericRaw(1, 32767, pgNumericPos, 0, 1),
				want: "1" + strings.Repeat("0", 32767*4),
			},
			{
				name: "max dscale 16383 on zero",
				raw:  encodeBinaryNumericRaw(0, 0, pgNumericPos, 16383),
				want: "0." + strings.Repeat("0", 16383),
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				got, err := appendDecodedBinaryNumeric(nil, tc.raw)
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if string(got) != tc.want {
					t.Fatalf("decoded len=%d got=%q..., want len=%d", len(got), string(got[:min(len(got), 32)]), len(tc.want))
				}
				if !vibejson.ValidNumber(got) {
					t.Fatalf("decoded numeric is not a valid JSON number")
				}
				if bound := pgv3enc.BinaryNumericMaxLen(tc.raw); bound < len(got) {
					t.Fatalf("binaryNumericMaxLen = %d < actual %d", bound, len(got))
				}
			})
		}
	})
}

func TestTypedParametersTextVariants(t *testing.T) {
	for _, tc := range []struct {
		name string
		oid  int32
		raw  string
		want string
	}{
		{name: "date canonical", oid: oidDate, raw: "2026-05-01", want: "2026-05-01"},
		{name: "date leap 2000", oid: oidDate, raw: "2000-02-29", want: "2000-02-29"},
		{name: "date leap 2024", oid: oidDate, raw: "2024-02-29", want: "2024-02-29"},
		{name: "date min", oid: oidDate, raw: "0001-01-01", want: "0001-01-01"},
		{name: "date max", oid: oidDate, raw: "9999-12-31", want: "9999-12-31"},
		{name: "date RFC3339", oid: oidDate, raw: "2026-05-01T18:45:00Z", want: "2026-05-01"},
		{name: "time HH:MM", oid: oidTime, raw: "14:30", want: "14:30:00"},
		{name: "time single hour", oid: oidTime, raw: "9:05:03", want: "09:05:03"},
		{name: "time 24:00:00", oid: oidTime, raw: "24:00:00", want: "24:00:00"},
		{name: "time 24:00:00.000000", oid: oidTime, raw: "24:00:00.000000", want: "24:00:00"},
		{name: "time truncates sub-microsecond", oid: oidTime, raw: "14:30:15.123456789", want: "14:30:15.123456"},
		{name: "timestamp ISO T", oid: oidTimestamp, raw: "2026-05-01T14:30:15.500", want: "2026-05-01 14:30:15.5"},
		{name: "timestamp date-only", oid: oidTimestamp, raw: "2026-05-01", want: "2026-05-01 00:00:00"},
		{name: "timestamp discards zone", oid: oidTimestamp, raw: "2026-05-01 14:30:15+02:00", want: "2026-05-01 14:30:15"},
		{name: "timestamptz pg +00", oid: oidTimestamptz, raw: "2026-05-01 14:30:15+00", want: "2026-05-01T14:30:15Z"},
		{name: "timestamptz pgx second offset", oid: oidTimestamptz, raw: "2026-05-01 14:30:15+02:30:15", want: "2026-05-01T12:00:00Z"},
		{name: "timestamptz compact offset", oid: oidTimestamptz, raw: "2026-05-01 14:30:15-0500", want: "2026-05-01T19:30:15Z"},
		{name: "timestamptz pgx space Z", oid: oidTimestamptz, raw: "2026-05-01 14:30:15.500000Z", want: "2026-05-01T14:30:15.5Z"},
		{name: "uuid lowercase", oid: oidUUID, raw: "550e8400-e29b-41d4-a716-446655440000", want: "550e8400-e29b-41d4-a716-446655440000"},
		{name: "uuid compact", oid: oidUUID, raw: "550E8400E29B41D4A716446655440000", want: "550e8400-e29b-41d4-a716-446655440000"},
		{name: "uuid optional group separators", oid: oidUUID, raw: "550e-8400e29b-41d4-a716-4466-5544-0000", want: "550e8400-e29b-41d4-a716-446655440000"},
		{name: "uuid braced whitespace", oid: oidUUID, raw: "  {550e8400-e29b-41d4-a716-446655440000}  ", want: "550e8400-e29b-41d4-a716-446655440000"},
		{name: "bytea empty hex", oid: oidBytea, raw: `\x`, want: `\x`},
		{name: "bytea canonical hex", oid: oidBytea, raw: `\xdeadbeef`, want: `\xdeadbeef`},
		{name: "bytea upper spaced hex", oid: oidBytea, raw: `\X DE AD BE EF`, want: `\xdeadbeef`},
		{name: "bytea empty escape", oid: oidBytea, raw: "", want: `\x`},
		{name: "bytea escape text and octal", oid: oidBytea, raw: `hi\\\000\377`, want: `\x68695c00ff`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var slot boundValueSlot
			decodeStore := make([]byte, 0, 128)
			val, err := bindParameter([]byte(tc.raw), formatText, tc.oid, sqldriver.ParamScalar, sqldriver.ParamTypeUnspecified, &slot, &decodeStore)
			if err != nil {
				t.Fatalf("bindParameter(%q): %v", tc.raw, err)
			}
			sp, ok := val.(*string)
			if !ok || *sp != tc.want {
				t.Fatalf("bound = %#v, want *string(%q)", val, tc.want)
			}
		})
	}
}

func TestTypedParametersMalformedAndAdversarialErrors(t *testing.T) {
	c := connect(t)

	for _, tc := range []struct {
		name     string
		oid      int32
		format   int16
		raw      []byte
		wantCode string
	}{
		// Numeric binary errors
		{name: "numeric binary empty", oid: oidNumeric, format: formatBinary, raw: []byte{}, wantCode: sqlstateProtocolViolation},
		{name: "numeric binary short header", oid: oidNumeric, format: formatBinary, raw: []byte{0, 1, 0, 0}, wantCode: sqlstateProtocolViolation},
		{name: "numeric binary negative ndigits", oid: oidNumeric, format: formatBinary, raw: encodeBinaryNumericRaw(-1, 0, 0, 0), wantCode: sqlstateInvalidBinaryRepresentation},
		{name: "numeric binary truncated digits", oid: oidNumeric, format: formatBinary, raw: encodeBinaryNumericRaw(2, 0, 0, 0, 1), wantCode: sqlstateProtocolViolation},
		{name: "numeric binary trailing bytes", oid: oidNumeric, format: formatBinary, raw: append(encodeBinaryNumericRaw(1, 0, 0, 0, 1), 0, 0), wantCode: sqlstateInvalidBinaryRepresentation},
		{name: "numeric binary NaN", oid: oidNumeric, format: formatBinary, raw: encodeBinaryNumericRaw(0, 0, pgNumericNaN, 0), wantCode: sqlstateInvalidTextRepresentation},
		{name: "numeric binary +Inf", oid: oidNumeric, format: formatBinary, raw: encodeBinaryNumericRaw(0, 0, pgNumericPInf, 0), wantCode: sqlstateNumericValueOutOfRange},
		{name: "numeric binary -Inf", oid: oidNumeric, format: formatBinary, raw: encodeBinaryNumericRaw(0, 0, pgNumericNInf, 0), wantCode: sqlstateNumericValueOutOfRange},
		{name: "numeric binary invalid sign", oid: oidNumeric, format: formatBinary, raw: encodeBinaryNumericRaw(0, 0, 0x1234, 0), wantCode: sqlstateInvalidBinaryRepresentation},
		{name: "numeric binary invalid dscale", oid: oidNumeric, format: formatBinary, raw: encodeBinaryNumericRaw(0, 0, pgNumericPos, 0x4000), wantCode: sqlstateInvalidBinaryRepresentation},
		{name: "numeric binary digit 10000", oid: oidNumeric, format: formatBinary, raw: encodeBinaryNumericRaw(1, 0, pgNumericPos, 0, 10000), wantCode: sqlstateInvalidBinaryRepresentation},
		{name: "numeric binary digit 65535", oid: oidNumeric, format: formatBinary, raw: encodeBinaryNumericRaw(1, 0, pgNumericPos, 0, 65535), wantCode: sqlstateInvalidBinaryRepresentation},
		{name: "numeric binary scale overflow", oid: oidNumeric, format: formatBinary, raw: encodeBinaryNumericRaw(1, -5000, pgNumericPos, 0, 1), wantCode: sqlstateNumericValueOutOfRange},
		// Date binary & text errors
		{name: "date binary short", oid: oidDate, format: formatBinary, raw: []byte{0, 0, 1}, wantCode: sqlstateProtocolViolation},
		{name: "date binary long", oid: oidDate, format: formatBinary, raw: []byte{0, 0, 0, 1, 0}, wantCode: sqlstateInvalidBinaryRepresentation},
		{name: "date binary +inf", oid: oidDate, format: formatBinary, raw: encodeBinaryInt32(math.MaxInt32), wantCode: sqlstateNumericValueOutOfRange},
		{name: "date binary -inf", oid: oidDate, format: formatBinary, raw: encodeBinaryInt32(math.MinInt32), wantCode: sqlstateNumericValueOutOfRange},
		{name: "date binary below min", oid: oidDate, format: formatBinary, raw: encodeBinaryInt32(minISODateDays - 1), wantCode: sqlstateNumericValueOutOfRange},
		{name: "date binary above max", oid: oidDate, format: formatBinary, raw: encodeBinaryInt32(maxISODateDays + 1), wantCode: sqlstateNumericValueOutOfRange},
		{name: "date text bad calendar", oid: oidDate, format: formatText, raw: []byte("2026-02-29"), wantCode: sqlstateInvalidTextRepresentation},
		{name: "date text 1900 non-leap", oid: oidDate, format: formatText, raw: []byte("1900-02-29"), wantCode: sqlstateInvalidTextRepresentation},
		{name: "date text year 0", oid: oidDate, format: formatText, raw: []byte("0000-01-01"), wantCode: sqlstateNumericValueOutOfRange},
		{name: "date text infinity", oid: oidDate, format: formatText, raw: []byte("infinity"), wantCode: sqlstateNumericValueOutOfRange},
		{name: "date text garbage", oid: oidDate, format: formatText, raw: []byte("not-a-date"), wantCode: sqlstateInvalidTextRepresentation},
		// Time binary & text errors
		{name: "time binary short", oid: oidTime, format: formatBinary, raw: []byte{0, 0, 0, 0}, wantCode: sqlstateProtocolViolation},
		{name: "time binary long", oid: oidTime, format: formatBinary, raw: make([]byte, 9), wantCode: sqlstateInvalidBinaryRepresentation},
		{name: "time binary negative", oid: oidTime, format: formatBinary, raw: encodeBinaryInt64(-1), wantCode: sqlstateNumericValueOutOfRange},
		{name: "time binary > 24h", oid: oidTime, format: formatBinary, raw: encodeBinaryInt64(maxPGTimeMicros + 1), wantCode: sqlstateNumericValueOutOfRange},
		{name: "time text 25h", oid: oidTime, format: formatText, raw: []byte("25:00:00"), wantCode: sqlstateInvalidTextRepresentation},
		{name: "time text 24:00:01", oid: oidTime, format: formatText, raw: []byte("24:00:01"), wantCode: sqlstateInvalidTextRepresentation},
		{name: "time text 24:00:00.0000001", oid: oidTime, format: formatText, raw: []byte("24:00:00.0000001"), wantCode: sqlstateInvalidTextRepresentation},
		{name: "time text trailing dot", oid: oidTime, format: formatText, raw: []byte("12:00:00."), wantCode: sqlstateInvalidTextRepresentation},
		// Timestamp & timestamptz binary & text errors
		{name: "timestamp binary short", oid: oidTimestamp, format: formatBinary, raw: make([]byte, 7), wantCode: sqlstateProtocolViolation},
		{name: "timestamp binary long", oid: oidTimestamp, format: formatBinary, raw: make([]byte, 9), wantCode: sqlstateInvalidBinaryRepresentation},
		{name: "timestamp binary +inf", oid: oidTimestamp, format: formatBinary, raw: encodeBinaryInt64(math.MaxInt64), wantCode: sqlstateNumericValueOutOfRange},
		{name: "timestamp binary -inf", oid: oidTimestamp, format: formatBinary, raw: encodeBinaryInt64(math.MinInt64), wantCode: sqlstateNumericValueOutOfRange},
		{name: "timestamp binary below min", oid: oidTimestamp, format: formatBinary, raw: encodeBinaryInt64(minISOTimestampMicros - 1), wantCode: sqlstateNumericValueOutOfRange},
		{name: "timestamp binary above max", oid: oidTimestamp, format: formatBinary, raw: encodeBinaryInt64(maxISOTimestampMicros + 1), wantCode: sqlstateNumericValueOutOfRange},
		{name: "timestamptz binary +inf", oid: oidTimestamptz, format: formatBinary, raw: encodeBinaryInt64(math.MaxInt64), wantCode: sqlstateNumericValueOutOfRange},
		{name: "timestamptz binary -inf", oid: oidTimestamptz, format: formatBinary, raw: encodeBinaryInt64(math.MinInt64), wantCode: sqlstateNumericValueOutOfRange},
		{name: "timestamp text infinity", oid: oidTimestamp, format: formatText, raw: []byte("-infinity"), wantCode: sqlstateNumericValueOutOfRange},
		{name: "timestamptz text utc underflow", oid: oidTimestamptz, format: formatText, raw: []byte("0001-01-01T00:00:00+02:00"), wantCode: sqlstateNumericValueOutOfRange},
		{name: "timestamptz text garbage", oid: oidTimestamptz, format: formatText, raw: []byte("yesterday"), wantCode: sqlstateInvalidTextRepresentation},
		// UUID binary & text errors
		{name: "uuid binary short", oid: oidUUID, format: formatBinary, raw: make([]byte, 15), wantCode: sqlstateProtocolViolation},
		{name: "uuid binary long", oid: oidUUID, format: formatBinary, raw: make([]byte, 17), wantCode: sqlstateInvalidBinaryRepresentation},
		{name: "uuid text short", oid: oidUUID, format: formatText, raw: []byte("550e8400-e29b-41d4-a716-44665544000"), wantCode: sqlstateInvalidTextRepresentation},
		{name: "uuid text bad hex", oid: oidUUID, format: formatText, raw: []byte("gggggggg-gggg-gggg-gggg-gggggggggggg"), wantCode: sqlstateInvalidTextRepresentation},
		{name: "uuid text unclosed brace", oid: oidUUID, format: formatText, raw: []byte("{550e8400-e29b-41d4-a716-446655440000"), wantCode: sqlstateInvalidTextRepresentation},
		// Bytea text errors
		{name: "bytea text odd hex", oid: oidBytea, format: formatText, raw: []byte(`\x123`), wantCode: sqlstateInvalidTextRepresentation},
		{name: "bytea text bad hex", oid: oidBytea, format: formatText, raw: []byte(`\xzz`), wantCode: sqlstateInvalidTextRepresentation},
		{name: "bytea text dangling backslash", oid: oidBytea, format: formatText, raw: []byte(`abc\`), wantCode: sqlstateInvalidTextRepresentation},
		{name: "bytea text bad octal 400", oid: oidBytea, format: formatText, raw: []byte(`\400`), wantCode: sqlstateInvalidTextRepresentation},
		{name: "bytea text bad escape", oid: oidBytea, format: formatText, raw: []byte(`\a`), wantCode: sqlstateInvalidTextRepresentation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c.send(msgParse, parseMsg("", `SELECT id FROM users WHERE name = $1`, tc.oid))
			c.send(msgBind, bindMsg("", "", []int16{tc.format}, [][]byte{tc.raw}, nil))
			c.send(msgSync, nil)
			expectError(t, c.until(msgReadyForQuery), tc.wantCode)
		})
	}
}

func TestTypedBinaryParametersPreventMemoryAmplification(t *testing.T) {
	t.Run("many max-weight binary numerics rejected before decode allocation", func(t *testing.T) {
		const n = 200
		oids := make([]int32, n)
		params := make([][]byte, n)
		hugeWeight := encodeBinaryNumericRaw(1, 32767, pgNumericPos, 0, 1)
		for i := range n {
			oids[i] = oidNumeric
			params[i] = hugeWeight
		}
		stmt := &prepared{wireParams: n, paramOIDs: oids}
		s := &session{
			w:              newWriter(io.Discard, 1<<20),
			sessionObjects: sessionObjects{statements: protocolObjects[prepared]{unnamed: stmt}},
			msg: frontendMessage{
				params:       params,
				paramFormats: []int16{formatBinary},
			},
		}
		err := s.handleBind()
		var pg *pgError
		if !errors.As(err, &pg) || pg.code != sqlstateProgramLimitExceeded {
			t.Fatalf("amplifying binary numerics err = %v, want SQLSTATE %s", err, sqlstateProgramLimitExceeded)
		}
	})

	t.Run("oversized binary bytea hex expansion rejected before decode allocation", func(t *testing.T) {
		raw := make([]byte, 6<<20) // 6 MiB raw + 12 MiB hex > 16 MiB maxPortalBytes
		stmt := &prepared{wireParams: 1, paramOIDs: []int32{oidBytea}}
		s := &session{
			w:              newWriter(io.Discard, 1<<20),
			sessionObjects: sessionObjects{statements: protocolObjects[prepared]{unnamed: stmt}},
			msg: frontendMessage{
				params:       [][]byte{raw},
				paramFormats: []int16{formatBinary},
			},
		}
		err := s.handleBind()
		var pg *pgError
		if !errors.As(err, &pg) || pg.code != sqlstateProgramLimitExceeded {
			t.Fatalf("oversized binary bytea err = %v, want SQLSTATE %s", err, sqlstateProgramLimitExceeded)
		}
	})
}

func TestWarmUnnamedBindTypedParamsAllocationFree(t *testing.T) {
	numWire, err := pgv3enc.AppendNumericBinary(nil, "12345.67")
	if err != nil {
		t.Fatal(err)
	}
	tsMicros := pgMicrosOf(time.Date(2026, 5, 1, 14, 30, 15, 123456000, time.UTC))
	uuidWire := []byte{0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00}

	for _, tc := range []struct {
		name   string
		oid    int32
		format int16
		raw    []byte
	}{
		{name: "binary numeric", oid: oidNumeric, format: formatBinary, raw: numWire},
		{name: "binary date", oid: oidDate, format: formatBinary, raw: encodeBinaryInt32(9617)},
		{name: "text date", oid: oidDate, format: formatText, raw: []byte("2026-05-01")},
		{name: "text date rfc3339", oid: oidDate, format: formatText, raw: []byte("2026-05-01T18:45:00Z")},
		{name: "binary time", oid: oidTime, format: formatBinary, raw: encodeBinaryInt64(52215500000)},
		{name: "text time", oid: oidTime, format: formatText, raw: []byte("14:30:15.5")},
		{name: "binary timestamp", oid: oidTimestamp, format: formatBinary, raw: encodeBinaryInt64(tsMicros)},
		{name: "text timestamp", oid: oidTimestamp, format: formatText, raw: []byte("2026-05-01 14:30:15.123456")},
		{name: "binary timestamptz", oid: oidTimestamptz, format: formatBinary, raw: encodeBinaryInt64(tsMicros)},
		{name: "text timestamptz", oid: oidTimestamptz, format: formatText, raw: []byte("2026-05-01T14:30:15.123456Z")},
		{name: "text timestamptz offset", oid: oidTimestamptz, format: formatText, raw: []byte("2026-05-01 16:30:15.123456+02:00")},
		{name: "binary uuid", oid: oidUUID, format: formatBinary, raw: uuidWire},
		{name: "text uuid", oid: oidUUID, format: formatText, raw: []byte("550e8400-e29b-41d4-a716-446655440000")},
		{name: "text uuid uppercase", oid: oidUUID, format: formatText, raw: []byte("550E8400-E29B-41D4-A716-446655440000")},
		{name: "binary bytea", oid: oidBytea, format: formatBinary, raw: []byte{0xde, 0xad, 0xbe, 0xef}},
		{name: "text bytea hex", oid: oidBytea, format: formatText, raw: []byte(`\xdeadbeef`)},
		{name: "text bytea escape", oid: oidBytea, format: formatText, raw: []byte(`hello\000world`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt := &prepared{wireParams: 1, paramOIDs: []int32{tc.oid}}
			s := &session{
				w:              newWriter(io.Discard, 1<<20),
				sessionObjects: sessionObjects{statements: protocolObjects[prepared]{unnamed: stmt}},
				msg: frontendMessage{
					params:       [][]byte{tc.raw},
					paramFormats: []int16{tc.format},
				},
			}
			if err := s.handleBind(); err != nil {
				t.Fatalf("warm Bind: %v", err)
			}
			if allocs := testing.AllocsPerRun(100, func() {
				if err := s.handleBind(); err != nil {
					panic(err)
				}
			}); allocs != 0 {
				t.Fatalf("warm unnamed Bind (%s) allocated %.2f times, want zero", tc.name, allocs)
			}
		})
	}
}

func FuzzBindTypedParameters(f *testing.F) {
	oids := []int32{oidNumeric, oidDate, oidTime, oidTimestamp, oidTimestamptz, oidUUID, oidBytea}
	f.Add(uint8(0), uint8(0), []byte(""))
	f.Add(uint8(0), uint8(1), encodeBinaryNumericRaw(3, 1, 0, 2, 1, 2345, 6700))
	f.Add(uint8(0), uint8(1), encodeBinaryNumericRaw(0, 0, pgNumericNaN, 0))
	f.Add(uint8(0), uint8(1), encodeBinaryNumericRaw(-1, 0, 0, 0))
	f.Add(uint8(0), uint8(1), encodeBinaryNumericRaw(1, 0, 0, 0, 10000))
	f.Add(uint8(1), uint8(1), encodeBinaryInt32(9617))
	f.Add(uint8(1), uint8(1), encodeBinaryInt32(math.MaxInt32))
	f.Add(uint8(2), uint8(1), encodeBinaryInt64(52215500000))
	f.Add(uint8(3), uint8(1), encodeBinaryInt64(-500000))
	f.Add(uint8(4), uint8(1), encodeBinaryInt64(math.MinInt64))
	f.Add(uint8(5), uint8(1), make([]byte, 16))
	f.Add(uint8(6), uint8(1), []byte{0x00, 0xde, 0xad, 0xff})
	f.Add(uint8(6), uint8(0), []byte(`\xdeadbeef`))
	f.Add(uint8(6), uint8(0), []byte(`hello\000\\`))

	f.Fuzz(func(t *testing.T, oidIdx, fmtFlag uint8, raw []byte) {
		if len(raw) > 4096 {
			raw = raw[:4096]
		}
		oid := oids[int(oidIdx)%len(oids)]
		format := int16(fmtFlag & 1)
		stmt := &prepared{wireParams: 1, paramOIDs: []int32{oid}}
		m := &frontendMessage{
			params:       [][]byte{raw},
			paramFormats: []int16{format},
		}
		reserved := m.paramDecodeReserve(stmt)
		decodeStore := make([]byte, 0, reserved)
		var slot boundValueSlot
		val, err := bindParameter(raw, format, oid, sqldriver.ParamScalar, sqldriver.ParamTypeUnspecified, &slot, &decodeStore)
		if err != nil {
			var pg *pgError
			if !errors.As(err, &pg) || len(pg.code) != 5 {
				t.Fatalf("unexpected unclassified error %T: %v", err, err)
			}
			return
		}
		if cap(decodeStore) > reserved {
			t.Fatalf("oid=%d fmt=%d grew decodeStore cap=%d past reserved=%d", oid, format, cap(decodeStore), reserved)
		}
		switch v := val.(type) {
		case *query.Number:
			if !vibejson.ValidNumber([]byte(*v)) {
				t.Fatalf("oid=%d fmt=%d produced invalid JSON number %q", oid, format, *v)
			}
		case *string:
			if !utf8.ValidString(*v) || strings.IndexByte(*v, 0) >= 0 {
				t.Fatalf("oid=%d fmt=%d produced invalid PostgreSQL UTF-8 string", oid, format)
			}
		default:
			t.Fatalf("oid=%d fmt=%d produced unexpected value type %T", oid, format, val)
		}
	})
}

func TestBindTextNumericClassifiedSQLState(t *testing.T) {
	cases := []struct {
		name     string
		oid      int32
		raw      string
		wantCode string
	}{
		{name: "empty_numeric", oid: oidNumeric, raw: "", wantCode: sqlstateInvalidTextRepresentation},
		{name: "invalid_numeric", oid: oidNumeric, raw: "abc", wantCode: sqlstateInvalidTextRepresentation},
		{name: "invalid_int4", oid: oidInt4, raw: "not-an-int", wantCode: sqlstateInvalidTextRepresentation},
		{name: "overflow_int2", oid: oidInt2, raw: "99999", wantCode: sqlstateNumericValueOutOfRange},
		{name: "overflow_int4", oid: oidInt4, raw: "99999999999", wantCode: sqlstateNumericValueOutOfRange},
		{name: "invalid_float8", oid: oidFloat8, raw: "", wantCode: sqlstateInvalidTextRepresentation},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var decodeStore []byte
			var slot boundValueSlot
			_, err := bindParameter([]byte(tc.raw), formatText, tc.oid, sqldriver.ParamScalar, sqldriver.ParamTypeUnspecified, &slot, &decodeStore)
			var pg *pgError
			if !errors.As(err, &pg) {
				t.Fatalf("bindParameter(%d, %q) returned %T (%v), want *pgError", tc.oid, tc.raw, err, err)
			}
			if pg.code != tc.wantCode {
				t.Fatalf("bindParameter(%d, %q) SQLSTATE = %q, want %q", tc.oid, tc.raw, pg.code, tc.wantCode)
			}
		})
	}
}

func BenchmarkPostgresUUIDInput(b *testing.B) {
	raw := []byte("{550e8400-e29b-41d4-a716-446655440000}")
	var dst [16]byte
	b.ReportAllocs()
	for b.Loop() {
		if !parsePGUUIDText(raw, &dst) {
			b.Fatal("invalid UUID")
		}
	}
}
