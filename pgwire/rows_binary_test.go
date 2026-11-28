package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func querySingleRowCells(t testing.TB, docs []string, sql string) ([]query.Cell, []column) {
	t.Helper()
	db := testDatabase(t, "items", docs)
	sess, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	stmt, err := sess.Prepare(context.Background(), sql)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	var rc sqldriver.Cursor
	if err := stmt.QueryInto(context.Background(), nil, &rc); err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	cursor := rc.Snapshot()
	if !cursor.Next() {
		t.Fatalf("query %q returned no rows", sql)
	}
	cols := columnsFor(nil, stmt.Columns(), stmt.AppendSchema(nil))
	cells := make([]query.Cell, len(cols))
	for i := range cols {
		cells[i] = cursor.Cell(i)
	}
	return cells, cols
}

func decodeSingleDataRowFrame(t *testing.T, frame []byte) [][]byte {
	t.Helper()
	if len(frame) < 7 || frame[0] != msgDataRow {
		t.Fatalf("invalid DataRow frame: len=%d tag=%q", len(frame), frame[:min(1, len(frame))])
	}
	msgLen := int(binary.BigEndian.Uint32(frame[1:5]))
	if msgLen != len(frame)-1 {
		t.Fatalf("DataRow length header = %d, want %d", msgLen, len(frame)-1)
	}
	f := fields{b: frame[5:]}
	n := f.int16()
	row := make([][]byte, 0, n)
	for range n {
		size := f.int32()
		if size == -1 {
			row = append(row, nil)
			continue
		}
		if size == 0 {
			row = append(row, []byte{})
			continue
		}
		row = append(row, append([]byte(nil), f.slice(int(size))...))
	}
	if err := f.end(); err != nil {
		t.Fatalf("malformed DataRow: %v", err)
	}
	return row
}

func TestNativeScalarBinaryAndTextEncoding(t *testing.T) {
	cells, _ := querySingleRowCells(t,
		[]string{`{"i":-9223372036854775808,"f":-3.141592653589793,"fi":42,"b":true,"bf":false,"s":"café \"hi\"\n","empty":"","n":null,"j":{"k":[1,2]}}`},
		`SELECT i, f, fi, b, bf, s, empty, n, j FROM items`,
	)

	// Verify each OID with both binary and text formats, and verify cellWireSize == appendCell == appendDataRow.
	cols := []column{
		{name: "i", typ: typeInt8},
		{name: "f", typ: typeFloat8},
		{name: "fi", typ: typeFloat8},
		{name: "b", typ: typeBool},
		{name: "bf", typ: typeBool},
		{name: "s", typ: typeText},
		{name: "empty", typ: typeVarchar},
		{name: "n", typ: typeFloat8},
		{name: "j", typ: typeJSON},
	}

	// Binary format
	binFrame, err := appendDataRow(nil, cells, cols, []int16{formatBinary})
	if err != nil {
		t.Fatalf("appendDataRow binary: %v", err)
	}
	binFields := decodeSingleDataRowFrame(t, binFrame)
	if len(binFields) != len(cols) {
		t.Fatalf("binary field count = %d, want %d", len(binFields), len(cols))
	}
	if len(binFields[0]) != 8 || int64(binary.BigEndian.Uint64(binFields[0])) != math.MinInt64 {
		t.Fatalf("binary int8 = %x, want MinInt64", binFields[0])
	}
	if len(binFields[1]) != 8 || math.Float64frombits(binary.BigEndian.Uint64(binFields[1])) != -3.141592653589793 {
		t.Fatalf("binary float8 = %x, want -3.141592653589793", binFields[1])
	}
	if len(binFields[2]) != 8 || math.Float64frombits(binary.BigEndian.Uint64(binFields[2])) != 42.0 {
		t.Fatalf("binary float8 from int = %x, want 42.0", binFields[2])
	}
	if !bytes.Equal(binFields[3], []byte{1}) {
		t.Fatalf("binary bool true = %x, want 01", binFields[3])
	}
	if !bytes.Equal(binFields[4], []byte{0}) {
		t.Fatalf("binary bool false = %x, want 00", binFields[4])
	}
	if string(binFields[5]) != "café \"hi\"\n" {
		t.Fatalf("binary text = %q, want unquoted UTF-8", binFields[5])
	}
	if binFields[6] == nil || len(binFields[6]) != 0 {
		t.Fatalf("binary empty varchar = %#v, want non-nil empty slice", binFields[6])
	}
	if binFields[7] != nil {
		t.Fatalf("binary NULL = %#v, want nil", binFields[7])
	}
	if string(binFields[8]) != `{"k":[1,2]}` {
		t.Fatalf("binary json = %q, want %q", binFields[8], `{"k":[1,2]}`)
	}

	// Text format
	txtFrame, err := appendDataRow(nil, cells, cols, nil)
	if err != nil {
		t.Fatalf("appendDataRow text: %v", err)
	}
	txtFields := decodeSingleDataRowFrame(t, txtFrame)
	if string(txtFields[0]) != "-9223372036854775808" {
		t.Fatalf("text int8 = %q", txtFields[0])
	}
	if string(txtFields[1]) != "-3.141592653589793" {
		t.Fatalf("text float8 = %q", txtFields[1])
	}
	if string(txtFields[2]) != "42" {
		t.Fatalf("text float8 from int = %q", txtFields[2])
	}
	if string(txtFields[3]) != "t" || string(txtFields[4]) != "f" {
		t.Fatalf("text bools = %q, %q", txtFields[3], txtFields[4])
	}
	if string(txtFields[5]) != "café \"hi\"\n" {
		t.Fatalf("text string = %q", txtFields[5])
	}
	if txtFields[6] == nil || len(txtFields[6]) != 0 {
		t.Fatalf("text empty varchar = %#v", txtFields[6])
	}
	if txtFields[7] != nil {
		t.Fatalf("text NULL = %#v, want nil", txtFields[7])
	}
	if string(txtFields[8]) != `{"k":[1,2]}` {
		t.Fatalf("text json = %q", txtFields[8])
	}

	// Cross-check cellWireSize against appendDataRow for both formats.
	for _, format := range []int16{formatText, formatBinary} {
		wantFields := txtFields
		if format == formatBinary {
			wantFields = binFields
		}
		for i, col := range cols {
			if cells[i].IsNull() {
				continue
			}
			sz, err := cellWireSize(cells[i], col.typ, format)
			if err != nil {
				t.Fatalf("cellWireSize(col=%s, fmt=%d): %v", col.name, format, err)
			}
			if sz != len(wantFields[i]) {
				t.Fatalf("col=%s fmt=%d: cellWireSize=%d != len(appendDataRow)=%d", col.name, format, sz, len(wantFields[i]))
			}
		}
	}

	// Verify oidName and oidBPChar as well as computed oidJSON (cell.Payload() == nil).
	computedCells, _ := querySingleRowCells(t,
		[]string{`{"a":1}`},
		`SELECT COUNT(*) AS cnt FROM items`,
	)
	if computedCells[0].Payload() != nil {
		t.Fatalf("expected COUNT(*) cell to have nil Payload(), got %q", computedCells[0].Payload())
	}
	for _, format := range []int16{formatText, formatBinary} {
		frame, err := appendDataRow(nil, computedCells, []column{{name: "cnt", typ: typeJSON}}, []int16{format})
		if err != nil {
			t.Fatalf("appendDataRow computed oidJSON (fmt=%d): %v", format, err)
		}
		fields := decodeSingleDataRowFrame(t, frame)
		if len(fields) != 1 || string(fields[0]) != "1" {
			t.Fatalf("computed oidJSON (fmt=%d) = %q, want [1]", format, fields)
		}
		sz, err := cellWireSize(computedCells[0], typeJSON, format)
		if err != nil || sz != len(fields[0]) {
			t.Fatalf("computed oidJSON cellWireSize = %d, err=%v, want %d", sz, err, len(fields[0]))
		}
	}

	strCols := []column{{name: "s1", typ: typeName}, {name: "s2", typ: typeBPChar}}
	strCells := []query.Cell{cells[5], cells[6]}
	for _, format := range []int16{formatText, formatBinary} {
		frame, err := appendDataRow(nil, strCells, strCols, []int16{format})
		if err != nil {
			t.Fatalf("appendDataRow name/bpchar (fmt=%d): %v", format, err)
		}
		fields := decodeSingleDataRowFrame(t, frame)
		if string(fields[0]) != "café \"hi\"\n" || fields[1] == nil || len(fields[1]) != 0 {
			t.Fatalf("name/bpchar (fmt=%d) = %#v", format, fields)
		}
	}

	// Mixed per-column formats.
	mixedFormats := []int16{formatBinary, formatText, formatBinary, formatText, formatBinary, formatText, formatBinary, formatText, formatBinary}
	mixedFrame, err := appendDataRow(nil, cells, cols, mixedFormats)
	if err != nil {
		t.Fatalf("appendDataRow mixed: %v", err)
	}
	mixedFields := decodeSingleDataRowFrame(t, mixedFrame)
	if !bytes.Equal(mixedFields[0], binFields[0]) || !bytes.Equal(mixedFields[1], txtFields[1]) ||
		!bytes.Equal(mixedFields[2], binFields[2]) || !bytes.Equal(mixedFields[3], txtFields[3]) ||
		!bytes.Equal(mixedFields[4], binFields[4]) {
		t.Fatalf("mixed format mismatch")
	}

	// Short per-column formats (len(formats) > 1 && len(formats) < len(cells)):
	// trailing columns must fall back to formatText, matching formatFor.
	shortFormats := []int16{formatBinary, formatBinary}
	shortFrame, err := appendDataRow(nil, cells, cols, shortFormats)
	if err != nil {
		t.Fatalf("appendDataRow short formats: %v", err)
	}
	shortFields := decodeSingleDataRowFrame(t, shortFrame)
	if !bytes.Equal(shortFields[0], binFields[0]) || !bytes.Equal(shortFields[1], binFields[1]) ||
		!bytes.Equal(shortFields[2], txtFields[2]) || !bytes.Equal(shortFields[3], txtFields[3]) ||
		!bytes.Equal(shortFields[4], txtFields[4]) {
		t.Fatalf("short per-column formats did not fall back to formatText for trailing columns")
	}
}

func TestAppendDataRowErrorPathsAndTruncate(t *testing.T) {
	cells, _ := querySingleRowCells(t,
		[]string{`{"s":"not-a-number","n":123}`},
		`SELECT s, n FROM items`,
	)

	prefix := []byte("keep-prefix")
	for _, tc := range []struct {
		name string
		cols []column
		fmts []int16
	}{
		{name: "string as int8", cols: []column{{name: "a", typ: typeInt8}, {name: "b", typ: typeInt8}}},
		{name: "string as float8", cols: []column{{name: "a", typ: typeFloat8}, {name: "b", typ: typeFloat8}}},
		{name: "string as bool", cols: []column{{name: "a", typ: typeBool}, {name: "b", typ: typeBool}}},
		{name: "number as text", cols: []column{{name: "a", typ: typeText}, {name: "b", typ: typeText}}},
		{name: "unhandled oid", cols: []column{{name: "a", typ: columnType{oid: 999999}}, {name: "b", typ: typeJSON}}},
		{name: "width mismatch", cols: []column{{name: "a", typ: typeJSON}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst := append([]byte(nil), prefix...)
			out, err := appendDataRow(dst, cells, tc.cols, tc.fmts)
			if err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
			if !bytes.Equal(out, prefix) {
				t.Fatalf("dst was not truncated back to prefix: got %q, want %q", out, prefix)
			}
		})
	}
}

func TestFloat8SpecialValuesAndFixedRow(t *testing.T) {
	if got := string(appendFloat8Text(nil, math.NaN())); got != "NaN" {
		t.Fatalf("NaN text = %q, want NaN", got)
	}
	if got := string(appendFloat8Text(nil, math.Inf(1))); got != "Infinity" {
		t.Fatalf("+Inf text = %q, want Infinity", got)
	}
	if got := string(appendFloat8Text(nil, math.Inf(-1))); got != "-Infinity" {
		t.Fatalf("-Inf text = %q, want -Infinity", got)
	}
	if got := string(appendFloat8Text(nil, math.Copysign(0, -1))); got != "-0" {
		t.Fatalf("-0.0 text = %q, want -0", got)
	}

	if !columnsHaveFixedWireWidth([]column{{typ: typeInt8}, {typ: typeFloat8}, {typ: typeBool}}) {
		t.Fatal("int8+float8+bool should have fixed wire width")
	}
	if columnsHaveFixedWireWidth([]column{{typ: typeInt8}, {typ: typeFloat8}, {typ: typeText}}) {
		t.Fatal("text should not have fixed wire width")
	}

	// Test fixedRow binary float8 encoding (including -0.0) and error handling.
	var buf bytes.Buffer
	w := newWriter(&buf, 4096)
	val := "3.25"
	negZero := "-0"
	if err := w.fixedRow(
		[]column{{name: "f", typ: typeFloat8}, {name: "nz", typ: typeFloat8}},
		[]*string{&val, &negZero},
		[]int16{formatBinary},
	); err != nil {
		t.Fatalf("fixedRow binary float8: %v", err)
	}
	if err := w.flush(); err != nil {
		t.Fatal(err)
	}
	fields := decodeSingleDataRowFrame(t, buf.Bytes())
	if len(fields) != 2 || len(fields[0]) != 8 || math.Float64frombits(binary.BigEndian.Uint64(fields[0])) != 3.25 {
		t.Fatalf("fixedRow binary float8 = %x, want 3.25", fields)
	}
	if len(fields[1]) != 8 || binary.BigEndian.Uint64(fields[1]) != math.Float64bits(math.Copysign(0, -1)) {
		t.Fatalf("fixedRow binary -0.0 = %x, want 8000000000000000", fields[1])
	}

	bad := "not-a-float"
	if err := w.fixedRow([]column{{name: "f", typ: typeFloat8}}, []*string{&bad}, []int16{formatBinary}); err == nil {
		t.Fatal("fixedRow accepted invalid float8 in binary format")
	}
}

func TestAppendDataRowMaxDataRowBytesBoundary(t *testing.T) {
	// Construct a single chunk of 1 MiB text and repeat it across columns so
	// that the final column crosses maxDataRowBytes mid-row for every scalar OID.
	const chunkSize = 1 << 20 // 1 MiB
	bigChunk := strings.Repeat("a", chunkSize)
	scalarCells, _ := querySingleRowCells(t,
		[]string{fmt.Sprintf(`{"pad":%q,"i":1234567890,"f":3.14159265,"b":true,"s":"hello","j":{"k":1}}`, bigChunk)},
		`SELECT pad, i, f, b, s, j FROM items`,
	)
	computedCells, _ := querySingleRowCells(t,
		[]string{`{"a":1}`},
		`SELECT COUNT(*) FROM items`,
	)
	padCell := scalarCells[0]

	// 15 x 1 MiB = 15 MiB; construct one exact filler cell so that `rem` before
	// the last column is smaller than the final cell's wire size.
	const padCols = 15
	// Total columns = padCols + 1 filler + 1 target = 17.
	const totalCols = padCols + 2
	framing := 2 + 4*totalCols
	remAfterPads := maxDataRowBytes - framing - padCols*chunkSize

	for _, tc := range []struct {
		name   string
		cell   query.Cell
		typ    columnType
		format int16
	}{
		{name: "int8-binary", cell: scalarCells[1], typ: typeInt8, format: formatBinary},
		{name: "int8-text", cell: scalarCells[1], typ: typeInt8, format: formatText},
		{name: "float8-binary", cell: scalarCells[2], typ: typeFloat8, format: formatBinary},
		{name: "float8-text", cell: scalarCells[2], typ: typeFloat8, format: formatText},
		{name: "bool-binary", cell: scalarCells[3], typ: typeBool, format: formatBinary},
		{name: "bool-text", cell: scalarCells[3], typ: typeBool, format: formatText},
		{name: "text", cell: scalarCells[4], typ: typeText, format: formatText},
		{name: "json-payload", cell: scalarCells[5], typ: typeJSON, format: formatText},
		{name: "json-computed", cell: computedCells[0], typ: typeJSON, format: formatText},
	} {
		t.Run(tc.name, func(t *testing.T) {
			targetSize, err := cellWireSize(tc.cell, tc.typ, tc.format)
			if err != nil {
				t.Fatalf("cellWireSize: %v", err)
			}
			// Leave exactly targetSize-1 bytes remaining so the final column
			// exceeds maxDataRowBytes by 1 byte.
			fillerLen := remAfterPads - (targetSize - 1)
			fillerCells, _ := querySingleRowCells(t,
				[]string{fmt.Sprintf(`{"f":%q}`, strings.Repeat("b", fillerLen))},
				`SELECT f FROM items`,
			)

			cols := make([]column, totalCols)
			cells := make([]query.Cell, totalCols)
			for i := range padCols {
				cols[i] = column{name: "pad", typ: typeText}
				cells[i] = padCell
			}
			cols[padCols] = column{name: "filler", typ: typeText}
			cells[padCols] = fillerCells[0]
			cols[padCols+1] = column{name: "target", typ: tc.typ}
			cells[padCols+1] = tc.cell

			prefix := []byte("prefix-bytes")
			dst := append([]byte(nil), prefix...)
			out, err := appendDataRow(dst, cells, cols, []int16{tc.format})
			if err == nil {
				t.Fatalf("expected sqlstateProgramLimitExceeded for %s, got nil", tc.name)
			}
			pgErr, ok := err.(*pgError)
			if !ok || pgErr.code != sqlstateProgramLimitExceeded {
				t.Fatalf("err = %v, want %s", err, sqlstateProgramLimitExceeded)
			}
			if !bytes.Equal(out, prefix) {
				t.Fatalf("dst not truncated to prefix: len=%d, want %d", len(out), len(prefix))
			}
		})
	}
}

func TestExtendedProtocolNativeScalarBinaryEndToEnd(t *testing.T) {
	c := connect(t)

	// 1. COUNT(*) emits oidInt8 (20) with 8-byte BE binary encoding.
	c.send(msgParse, parseMsg("bin_count", `SELECT COUNT(*) AS cnt FROM users`))
	c.send(msgBind, bindMsg("", "bin_count", nil, nil, []int16{formatBinary}))
	c.send(msgDescribe, describeMsg('P', ""))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)

	countMsgs := c.until(msgReadyForQuery)
	countDesc := decodeRowDescription(t, find(t, countMsgs, msgRowDescription).body)
	if len(countDesc) != 1 || countDesc[0].oid != oidInt8 || countDesc[0].size != 8 || countDesc[0].format != formatBinary {
		t.Fatalf("COUNT(*) RowDescription = %+v, want oidInt8 binary", countDesc)
	}
	countRows := rowsOf(t, countMsgs)
	if len(countRows) != 1 || len(countRows[0][0]) != 8 || binary.BigEndian.Uint64(countRows[0][0]) == 0 {
		t.Fatalf("binary int8 COUNT(*) = %x", countRows)
	}

	// 2. Typed scalar expressions: oidBool, oidText, and oidJSON.
	const sql = `SELECT true::BOOLEAN AS flag, 'café'::TEXT AS txt, '{"a":1}'::JSON AS js FROM users WHERE id = 1`

	c.send(msgParse, parseMsg("bin_scalars", sql))
	c.send(msgBind, bindMsg("", "bin_scalars", nil, nil, []int16{formatBinary}))
	c.send(msgDescribe, describeMsg('P', ""))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)

	msgs := c.until(msgReadyForQuery)
	desc := decodeRowDescription(t, find(t, msgs, msgRowDescription).body)
	wantOIDs := []int32{oidBool, oidText, oidJSON}
	if len(desc) != len(wantOIDs) {
		t.Fatalf("RowDescription len = %d, want %d", len(desc), len(wantOIDs))
	}
	for i, wantOID := range wantOIDs {
		if desc[i].oid != wantOID || desc[i].format != formatBinary {
			t.Fatalf("col %d: got oid=%d fmt=%d, want oid=%d fmt=%d", i, desc[i].oid, desc[i].format, wantOID, formatBinary)
		}
	}
	rows := rowsOf(t, msgs)
	if len(rows) != 1 {
		t.Fatalf("got %d rows, want 1", len(rows))
	}
	if !bytes.Equal(rows[0][0], []byte{1}) {
		t.Fatalf("binary bool = %x, want 01", rows[0][0])
	}
	if string(rows[0][1]) != "café" {
		t.Fatalf("binary text = %q, want café", rows[0][1])
	}
	if string(rows[0][2]) != `{"a":1}` {
		t.Fatalf("binary json = %q, want {\"a\":1}", rows[0][2])
	}

	// 3. Mixed per-column formats over the wire.
	c.send(msgBind, bindMsg("", "bin_scalars", nil, nil, []int16{formatText, formatBinary, formatText}))
	c.send(msgDescribe, describeMsg('P', ""))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)

	mixedMsgs := c.until(msgReadyForQuery)
	mixedRows := rowsOf(t, mixedMsgs)
	if len(mixedRows) != 1 || string(mixedRows[0][0]) != "t" ||
		string(mixedRows[0][1]) != "café" || string(mixedRows[0][2]) != `{"a":1}` {
		t.Fatalf("mixed format wire rows = %q", mixedRows)
	}
}

func TestNativeScalarBinaryEncodingZeroAllocs(t *testing.T) {
	cells, _ := querySingleRowCells(t,
		[]string{`{"i":42,"f":3.14159,"b":true,"s":"hello world","j":{"a":1}}`},
		`SELECT i, f, b, s, j FROM items`,
	)
	cols := []column{
		{name: "i", typ: typeInt8},
		{name: "f", typ: typeFloat8},
		{name: "b", typ: typeBool},
		{name: "s", typ: typeText},
		{name: "j", typ: typeJSON},
	}

	for _, tc := range []struct {
		name    string
		formats []int16
	}{
		{name: "all-binary", formats: []int16{formatBinary}},
		{name: "all-text", formats: nil},
		{name: "per-col-mixed", formats: []int16{formatBinary, formatBinary, formatBinary, formatText, formatBinary}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newWriter(io.Discard, 1<<20)
			var enc rowEncoder
			if err := enc.row(w, cells, cols, tc.formats); err != nil {
				t.Fatalf("warm row: %v", err)
			}
			if allocs := testing.AllocsPerRun(100, func() {
				if err := enc.row(w, cells, cols, tc.formats); err != nil {
					panic(err)
				}
			}); allocs != 0 {
				t.Fatalf("rowEncoder.row(%s) allocated %.2f times, want 0", tc.name, allocs)
			}
		})
	}
}

func BenchmarkDataRowBinaryEncoding(b *testing.B) {
	docs := make([]string, 100)
	for i := range docs {
		docs[i] = fmt.Sprintf(`{"id":%d,"score":%d.5,"active":%t,"name":"user-%04d","email":"user-%04d@example.com"}`, i, i*17, i%2 == 0, i, i)
	}
	db := testDatabase(b, "users", docs)
	sess, err := db.NewSession(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	defer sess.Close()
	stmt, err := sess.Prepare(context.Background(), `SELECT id, score, active, name, email FROM users`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()
	var rc sqldriver.Cursor
	if err := stmt.QueryInto(context.Background(), nil, &rc); err != nil {
		b.Fatal(err)
	}
	defer rc.Close()

	cols := []column{
		{name: "id", typ: typeInt8},
		{name: "score", typ: typeFloat8},
		{name: "active", typ: typeBool},
		{name: "name", typ: typeText},
		{name: "email", typ: typeText},
	}
	cells := make([]query.Cell, len(cols))

	for _, tc := range []struct {
		name    string
		formats []int16
	}{
		{name: "binary", formats: []int16{formatBinary}},
		{name: "text", formats: nil},
	} {
		b.Run(tc.name, func(b *testing.B) {
			w := newWriter(io.Discard, 1<<20)
			var encoder rowEncoder
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				cursor := rc.Snapshot()
				for cursor.Next() {
					for c := range cols {
						cells[c] = cursor.Cell(c)
					}
					if err := encoder.row(w, cells, cols, tc.formats); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

func BenchmarkDataRowDirectWriterBuf(b *testing.B) {
	docs := make([]string, 100)
	for i := range docs {
		docs[i] = fmt.Sprintf(`{"id":%d,"score":%d.5,"active":%t,"name":"user-%04d","email":"user-%04d@example.com"}`, i, i*17, i%2 == 0, i, i)
	}
	db := testDatabase(b, "users", docs)
	sess, err := db.NewSession(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	defer sess.Close()
	stmt, err := sess.Prepare(context.Background(), `SELECT id, score, active, name, email FROM users`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()
	var rc sqldriver.Cursor
	if err := stmt.QueryInto(context.Background(), nil, &rc); err != nil {
		b.Fatal(err)
	}
	defer rc.Close()

	cols := []column{
		{name: "id", typ: typeInt8},
		{name: "score", typ: typeFloat8},
		{name: "active", typ: typeBool},
		{name: "name", typ: typeText},
		{name: "email", typ: typeText},
	}
	cells := make([]query.Cell, len(cols))
	w := newWriter(io.Discard, 1<<20)
	formats := []int16{formatBinary}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.buf = w.buf[:0]
		cursor := rc.Snapshot()
		for cursor.Next() {
			for c := range cols {
				cells[c] = cursor.Cell(c)
			}
			var err error
			w.buf, err = appendDataRow(w.buf, cells, cols, formats)
			if err != nil {
				b.Fatal(err)
			}
		}
		w.write(w.buf)
	}
}
