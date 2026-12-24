package pgwire

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"
)

func buildTestBindBody(portal, stmt string, paramFormats []int16, params [][]byte, resultFormats []int16) []byte {
	var body []byte
	body = append(body, portal...)
	body = append(body, 0)
	body = append(body, stmt...)
	body = append(body, 0)
	body = binary.BigEndian.AppendUint16(body, uint16(len(paramFormats)))
	for _, pf := range paramFormats {
		body = binary.BigEndian.AppendUint16(body, uint16(pf))
	}
	body = binary.BigEndian.AppendUint16(body, uint16(len(params)))
	for _, p := range params {
		if p == nil {
			body = binary.BigEndian.AppendUint32(body, 0xffffffff)
		} else {
			body = binary.BigEndian.AppendUint32(body, uint32(len(p)))
			body = append(body, p...)
		}
	}
	body = binary.BigEndian.AppendUint16(body, uint16(len(resultFormats)))
	for _, rf := range resultFormats {
		body = binary.BigEndian.AppendUint16(body, uint16(rf))
	}
	return body
}

func TestParseBindZeroCopyParityAndFailClosed(t *testing.T) {
	i64 := func(v int64) []byte { return binary.BigEndian.AppendUint64(nil, uint64(v)) }
	i32 := func(v int32) []byte { return binary.BigEndian.AppendUint32(nil, uint32(v)) }
	i16 := func(v int16) []byte { return binary.BigEndian.AppendUint16(nil, uint16(v)) }

	body := buildTestBindBody("p1", "s1", []int16{0, 1, 1, 1, 0}, [][]byte{
		[]byte("123456789012345678"),
		i64(math.MinInt64),
		i32(-42),
		i16(-7),
		nil,
	}, []int16{0, 1})

	var view pgBindView
	if !parseBindZeroCopy(body, &view) {
		t.Fatal("expected valid Bind frame to parse")
	}
	if string(view.portal(body)) != "p1" || string(view.stmtName(body)) != "s1" {
		t.Fatalf("unexpected names: portal=%q stmt=%q", view.portal(body), view.stmtName(body))
	}
	if view.paramCount != 5 || view.resultFmtCount != 2 {
		t.Fatalf("unexpected counts: params=%d resultFmts=%d", view.paramCount, view.resultFmtCount)
	}
	if v, isNull, ok := view.decodeInt64(body, 0, 0); !ok || isNull || v != 123456789012345678 {
		t.Fatalf("param 0 = (%d, %v, %v)", v, isNull, ok)
	}
	if v, isNull, ok := view.decodeInt64(body, 1, oidInt8); !ok || isNull || v != math.MinInt64 {
		t.Fatalf("param 1 = (%d, %v, %v)", v, isNull, ok)
	}
	if v, isNull, ok := view.decodeInt64(body, 2, oidInt4); !ok || isNull || v != -42 {
		t.Fatalf("param 2 = (%d, %v, %v)", v, isNull, ok)
	}
	if v, isNull, ok := view.decodeInt64(body, 3, oidInt2); !ok || isNull || v != -7 {
		t.Fatalf("param 3 = (%d, %v, %v)", v, isNull, ok)
	}
	if _, isNull, ok := view.decodeInt64(body, 4, 0); !ok || !isNull {
		t.Fatalf("param 4 NULL = (isNull=%v, ok=%v), want (true, true)", isNull, ok)
	}
	// Verify leading zeros and exact int64 boundaries.
	edgeCases := []struct {
		raw string
		val int64
		ok  bool
	}{
		{"0", 0, true},
		{"-0", 0, true},
		{"00000000000000000042", 42, true},
		{"9223372036854775807", math.MaxInt64, true},
		{"-9223372036854775808", math.MinInt64, true},
		{"9223372036854775808", 0, false},
		{"-9223372036854775809", 0, false},
		{"12345678901234567890", 0, false},
		{"-", 0, false},
		{"+1", 0, false},
		{"12x", 0, false},
	}
	for _, tc := range edgeCases {
		got, ok := parseFusedInt64Param([]byte(tc.raw), formatText, 0)
		if ok != tc.ok || got != tc.val {
			t.Fatalf("parseFusedInt64Param(%q) = (%d, %v), want (%d, %v)", tc.raw, got, ok, tc.val, tc.ok)
		}
	}

	// Single shared param format applies to all parameters.
	shared := buildTestBindBody("", "s2", []int16{1}, [][]byte{i64(7), i64(9)}, nil)
	if !parseBindZeroCopy(shared, &view) {
		t.Fatal("expected shared param format Bind to parse")
	}
	if v, isNull, ok := view.decodeInt64(shared, 1, oidInt8); !ok || isNull || v != 9 {
		t.Fatalf("shared param 1 = (%d, %v, %v)", v, isNull, ok)
	}

	// Fail-closed malformed / truncated / trailing frames.
	badFrames := []struct {
		name string
		raw  []byte
	}{
		{"empty", nil},
		{"missing_portal_nul", []byte("abc")},
		{"missing_stmt_nul", []byte("p\x00stmt")},
		{"truncated_pfmt_count", []byte("\x00\x00\x00")},
		{"invalid_pfmt_code", buildTestBindBody("", "s", []int16{2}, [][]byte{[]byte("1")}, nil)},
		{"mismatched_pfmt_count", buildTestBindBody("", "s", []int16{0, 1}, [][]byte{[]byte("1")}, nil)},
		{"too_many_params", buildTestBindBody("", "s", nil, make([][]byte, pgMaxBindParamSpans+1), nil)},
		{"trailing_byte", append(append([]byte(nil), body...), 0xaa)},
		{"truncated_body", body[:len(body)-1]},
		{"invalid_rfmt_code", buildTestBindBody("", "s", nil, nil, []int16{3})},
		{"negative_param_len", func() []byte {
			var b []byte
			b = append(b, 0, 0, 0, 0, 0, 1)
			b = binary.BigEndian.AppendUint32(b, 0xfffffffe) // -2
			b = append(b, 0, 0)
			return b
		}()},
		{"oversize_param_len", func() []byte {
			var b []byte
			b = append(b, 0, 0, 0, 0, 0, 1)
			b = binary.BigEndian.AppendUint32(b, 99)
			b = append(b, 1, 2, 0, 0)
			return b
		}()},
	}
	for _, tc := range badFrames {
		if parseBindZeroCopy(tc.raw, &view) {
			t.Errorf("expected parseBindZeroCopy to reject %s", tc.name)
		}
	}

	// Warm parse + decode must allocate 0 B/op.
	allocs := testing.AllocsPerRun(500, func() {
		if !parseBindZeroCopy(body, &view) {
			t.Fatal("parse failed")
		}
		if _, _, ok := view.decodeInt64(body, 0, 0); !ok {
			t.Fatal("decode 0 failed")
		}
		if _, _, ok := view.decodeInt64(body, 1, oidInt8); !ok {
			t.Fatal("decode 1 failed")
		}
		if _, _, ok := view.decodeInt64(body, 2, oidInt4); !ok {
			t.Fatal("decode 2 failed")
		}
	})
	if allocs != 0 {
		t.Fatalf("parseBindZeroCopy allocated %.2f allocs/run, want 0", allocs)
	}
}

func TestWireFrameTemplateParityAndZeroAllocs(t *testing.T) {
	cols := []column{
		{name: "id", tableOID: 100, attrNum: 1, typ: columnType{oid: oidInt8, size: 8}},
		{name: "label", tableOID: 100, attrNum: 2, typ: columnType{oid: oidText, size: -1}},
	}
	tpl, err := compileWireFrameTemplate(cols, []int16{0, 1}, "SELECT")
	if err != nil {
		t.Fatalf("compileWireFrameTemplate: %v", err)
	}
	if _, err := compileWireFrameTemplate(cols, nil, ""); err == nil {
		t.Fatal("expected error for empty tag")
	}
	if _, err := compileWireFrameTemplate(cols, nil, "BAD\x00TAG"); err == nil {
		t.Fatal("expected error for NUL tag")
	}

	wantRD, err := encodeRowDescriptionFrame(nil, cols, []int16{0, 1})
	if err != nil {
		t.Fatal(err)
	}
	var wantHead []byte
	wantHead = append(wantHead, fusedBindCompleteBytes[:]...)
	wantHead = append(wantHead, wantRD...)
	gotHead := tpl.appendBindCompleteAndRowDesc(nil)
	if !bytes.Equal(gotHead, wantHead) {
		t.Fatalf("BindComplete+RowDescription mismatch:\n got=%x\nwant=%x", gotHead, wantHead)
	}

	for _, rows := range []int64{0, 1, 64, 100000} {
		for _, status := range []byte{statusIdle, statusInTx, statusFailedT} {
			got := tpl.appendCommandCompleteAndReady(nil, rows, status)
			var want []byte
			want = appendFusedCommandCompleteSelect(want, rows)
			want = append(want, msgReadyForQuery, 0, 0, 0, 5, status)
			if !bytes.Equal(got, want) {
				t.Fatalf("rows=%d status=%c mismatch:\n got=%x\nwant=%x", rows, status, got, want)
			}
		}
	}

	buf := make([]byte, 0, 256)
	allocs := testing.AllocsPerRun(500, func() {
		out := tpl.appendBindCompleteAndRowDesc(buf[:0])
		out = tpl.appendCommandCompleteAndReady(out, 1, statusIdle)
		if len(out) == 0 {
			t.Fatal("empty output")
		}
	})
	if allocs != 0 {
		t.Fatalf("pgWireFrameTemplate allocated %.2f allocs/run, want 0", allocs)
	}
}

func BenchmarkParseBindZeroCopy(b *testing.B) {
	body := buildTestBindBody("", "pt_sel", nil, [][]byte{[]byte("12345678")}, nil)
	b.Run("zero_copy", func(b *testing.B) {
		var view pgBindView
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if !parseBindZeroCopy(body, &view) {
				b.Fatal("parse failed")
			}
			v, isNull, ok := view.decodeInt64(body, 0, 0)
			if !ok || isNull || v != 12345678 {
				b.Fatal("decode failed")
			}
		}
	})
	b.Run("decode_frontend", func(b *testing.B) {
		var msg frontendMessage
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := decodeFrontend(&msg, msgBind, body); err != nil {
				b.Fatal(err)
			}
			v, ok := parseFusedInt64Param(msg.params[0], formatText, 0)
			if !ok || v != 12345678 {
				b.Fatal("decode failed")
			}
			msg.releaseBodyViews()
		}
	})
}
