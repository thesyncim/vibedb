package pgwire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson"
)

func TestCopySWARAndNotifyRCUZeroAllocs(t *testing.T) {
	// 1. Verify SWAR COPY TEXT/CSV escaping parity and control-byte safety (< 0x08).
	textCases := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"plain_ascii_field_0123456789abcdef", "plain_ascii_field_0123456789abcdef"},
		{"with\x01ctrl\x07bytes_0123456789", "with\x01ctrl\x07bytes_0123456789"},
		{"line1\nline2\ttab\\slash\r\b\f\v", `line1\nline2\ttab\\slash\r\b\f\v`},
		{"01234567\t89abcdef", `01234567\t89abcdef`},
		{"0123456\x00\x0e01234567", "0123456\x00\x0e01234567"},
	}
	dst := make([]byte, 0, 128)
	for _, tc := range textCases {
		dst = appendCopyTextFieldSWAR(dst[:0], []byte(tc.in), '\t')
		if string(dst) != tc.want {
			t.Fatalf("appendCopyTextFieldSWAR(%q) = %q, want %q", tc.in, dst, tc.want)
		}
	}

	csvCases := []struct {
		in   string
		want string
	}{
		{"simple_unquoted_value_0123456789", "simple_unquoted_value_0123456789"},
		{"has,comma", `"has,comma"`},
		{`has"quote`, `"has""quote"`},
		{"has\nnewline", `"has` + "\n" + `newline"`},
		{"has\rcr", `"has` + "\r" + `cr"`},
		{"", `""`},
	}
	for _, tc := range csvCases {
		dst = appendCopyCSVFieldSWAR(dst[:0], []byte(tc.in), ',', '"', '"', "", true)
		if string(dst) != tc.want {
			t.Fatalf("appendCopyCSVFieldSWAR(%q) = %q, want %q", tc.in, dst, tc.want)
		}
	}

	// Verify swarFindCSVRecord parity with quoted newlines, escaped quotes, and chunk splits.
	rec := []byte(`alpha_0123456789,"quoted ""field""` + "\n" + `line2",omega_0123456789` + "\nnext")
	wantNL := bytes.LastIndexByte(rec, '\n')
	if got := swarFindCSVRecord(rec, ',', '"', '"'); got != wantNL {
		t.Fatalf("swarFindCSVRecord = %d, want %d", got, wantNL)
	}
	if got := swarFindCSVRecord([]byte(`"unterminated quote"`[:19]), ',', '"', '"'); got != -1 {
		t.Fatalf("expected -1 for unterminated quote, got %d", got)
	}
	if got := swarFindCSVRecord([]byte(`"trailing quote"`), ',', '"', '"'); got != -1 {
		t.Fatalf("expected -1 for trailing quote at chunk end, got %d", got)
	}

	// Warm zero-alloc gates on COPY helpers.
	longPlain := []byte("customer_0000123456789_acme_corporation_us_east_1_production_payload")
	if allocs := testing.AllocsPerRun(200, func() {
		dst = appendCopyTextFieldSWAR(dst[:0], longPlain, '\t')
		dst = appendCopyCSVFieldSWAR(dst[:0], longPlain, ',', '"', '"', `\N`, true)
		if swarFindCSVRecord(rec, ',', '"', '"') != wantNL {
			t.Fatal("bad scan")
		}
	}); allocs != 0 {
		t.Fatalf("COPY helpers warm allocs=%v, want 0", allocs)
	}

	// 2. Verify RCU notifyHub idle + subscribed + stress + 0 allocs warm.
	hub := newNotifyHub()
	if got := hub.publish(1, "empty", "payload"); got != 0 {
		t.Fatalf("empty publish = %d, want 0", got)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		if hub.publish(1, "empty", "payload") != 0 {
			t.Fatal("unexpected delivery")
		}
	}); allocs != 0 {
		t.Fatalf("notifyHub idle publish allocs=%v, want 0", allocs)
	}

	var wg sync.WaitGroup
	sessions := make([]*session, 20)
	for i := range sessions {
		sessions[i] = &session{}
	}
	for g := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			s := sessions[id]
			for i := range 200 {
				ch := fmt.Sprintf("ch_%02d", (id+i)%20)
				hub.subscribe(s, ch)
				hub.publish(int32(id), ch, "p")
				if i%3 == 0 {
					hub.unsubscribe(s, ch)
				}
			}
			hub.unsubscribeAll(s)
		}(g)
	}
	wg.Wait()
	if hub.snap.Load() != nil {
		t.Fatal("expected nil snapshot after all unsubscribes")
	}
}

type legacyNotifyHub struct {
	mu       sync.RWMutex
	channels map[string]map[*session]struct{}
}

func (h *legacyNotifyHub) publishNoop(channel string) int {
	h.mu.RLock()
	subs := h.channels[channel]
	n := len(subs)
	h.mu.RUnlock()
	return n
}

func BenchmarkNotifyHubPublishParallel(b *testing.B) {
	hub := newNotifyHub()
	leg := &legacyNotifyHub{channels: make(map[string]map[*session]struct{})}
	b.Run("LegacyRWMutex_Miss", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if leg.publishNoop("orders") != 0 {
					b.Fatal("bad")
				}
			}
		})
	})
	b.Run("WaitFreeRCU_Miss", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if hub.publish(1, "orders", "") != 0 {
					b.Fatal("bad")
				}
			}
		})
	})
}

func BenchmarkCopySWAR(b *testing.B) {
	longPlain := bytes.Repeat([]byte("customer_00012345_acme_corp_"), 4)
	dst := make([]byte, 0, len(longPlain)+64)
	rec := append(bytes.Repeat([]byte("alpha_0123456789,beta_0123456789,"), 4), '\n')

	legacyText := func(dst, src []byte, delim byte) []byte {
		start := 0
		for i := range len(src) {
			c := src[i]
			var esc byte
			switch c {
			case '\\':
				esc = '\\'
			case '\b':
				esc = 'b'
			case '\f':
				esc = 'f'
			case '\n':
				esc = 'n'
			case '\r':
				esc = 'r'
			case '\t':
				esc = 't'
			case '\v':
				esc = 'v'
			default:
				if c == delim {
					esc = delim
				} else {
					continue
				}
			}
			dst = append(dst, src[start:i]...)
			dst = append(dst, '\\', esc)
			start = i + 1
		}
		return append(dst, src[start:]...)
	}

	b.Run("TextEscape/LegacyByte", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			dst = legacyText(dst[:0], longPlain, '\t')
		}
	})
	b.Run("TextEscape/SWAR", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			dst = appendCopyTextFieldSWAR(dst[:0], longPlain, '\t')
		}
	})
	b.Run("CSVRecord/SWAR", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if swarFindCSVRecord(rec, ',', '"', '"') < 0 {
				b.Fatal("bad")
			}
		}
	})
}

func TestCopyBinaryCodecParityFailClosedAndZeroAllocs(t *testing.T) {
	textCell := func(s string) query.Cell {
		_, c, err := query.AppendTextCell(nil, s)
		if err != nil {
			t.Fatalf("AppendTextCell(%q): %v", s, err)
		}
		return c
	}

	kinds := []copyBinaryKind{
		copyBinInt2,
		copyBinInt4,
		copyBinInt8,
		copyBinFloat4,
		copyBinFloat8,
		copyBinFloatAny,
		copyBinBool,
		copyBinText,
		copyBinBytea,
		copyBinUUID,
		copyBinDate,
		copyBinTimestamp,
		copyBinTimestamptz,
		copyBinJSON,
		copyBinJSONB,
	}
	cells := []query.Cell{
		query.Int64Cell(-1234),
		query.Int64Cell(-987654),
		query.Int64Cell(123456789012345),
		query.FloatSpellingCell(1.5, nil),
		query.FloatSpellingCell(3.141592653589793, nil),
		query.FloatSpellingCell(-0.125, nil),
		query.BoolCell(true),
		textCell("hello\tworld\n\"quoted\""),
		textCell(`\xdeadbeef00ff`),
		textCell("550e8400-e29b-41d4-a716-446655440000"),
		textCell("1999-12-31"),
		textCell("1999-12-31 23:59:59.123456"),
		textCell("2026-01-15 12:34:56.000000+00"),
		query.JSONValueCell([]byte(`{"k":1}`)),
		query.JSONValueCell([]byte(`[true,null,"x"]`)),
	}
	nullRow := make([]query.Cell, len(kinds))
	for i := range nullRow {
		nullRow[i] = query.NullCell()
	}

	// Build a full PGCOPY binary stream: row 1 (all 15 kinds), row 2 (all NULLs).
	var stream, scratch []byte
	stream = appendCopyBinaryHeader(stream)
	var fc [2]byte
	binary.BigEndian.PutUint16(fc[:], uint16(len(kinds)))
	for _, row := range [][]query.Cell{cells, nullRow} {
		stream = append(stream, fc[:]...)
		for i, c := range row {
			var err error
			stream, scratch, err = appendCopyBinaryCell(stream, scratch, c, kinds[i])
			if err != nil {
				t.Fatalf("appendCopyBinaryCell kind=%d: %v", kinds[i], err)
			}
		}
	}
	stream = appendCopyBinaryTrailer(stream)

	// Decode with 1-byte and 7-byte chunk splits to verify mid-header/mid-tuple reassembly.
	for _, step := range []int{len(stream), 7, 1} {
		var dec copyBinaryDecoder
		dec.reset(len(kinds))
		var arena []byte
		slots := make([]copyValueSlot, len(kinds))
		rowIdx := 0
		onRow := func(fields []copyField) error {
			if rowIdx == 1 {
				for i, f := range fields {
					if !f.isNull {
						return fmt.Errorf("row 1 col %d: expected NULL", i)
					}
				}
				rowIdx++
				return nil
			}
			for i, f := range fields {
				if f.isNull {
					return fmt.Errorf("row 0 col %d: unexpected NULL", i)
				}
				v, err := convertCopyBinaryFieldSlot(f.data, kinds[i], &slots[i], &arena)
				if err != nil {
					return fmt.Errorf("col %d kind %d: %w", i, kinds[i], err)
				}
				switch kinds[i] {
				case copyBinInt2:
					if *v.(*int64) != -1234 {
						return fmt.Errorf("int2=%v", *v.(*int64))
					}
				case copyBinInt4:
					if *v.(*int64) != -987654 {
						return fmt.Errorf("int4=%v", *v.(*int64))
					}
				case copyBinInt8:
					if *v.(*int64) != 123456789012345 {
						return fmt.Errorf("int8=%v", *v.(*int64))
					}
				case copyBinFloat4:
					if *v.(*float64) != 1.5 {
						return fmt.Errorf("float4=%v", *v.(*float64))
					}
				case copyBinFloat8:
					if *v.(*float64) != 3.141592653589793 {
						return fmt.Errorf("float8=%v", *v.(*float64))
					}
				case copyBinFloatAny:
					if *v.(*float64) != -0.125 {
						return fmt.Errorf("floatAny=%v", *v.(*float64))
					}
				case copyBinBool:
					if !*v.(*bool) {
						return fmt.Errorf("bool=false")
					}
				case copyBinText:
					if *v.(*string) != "hello\tworld\n\"quoted\"" {
						return fmt.Errorf("text=%q", *v.(*string))
					}
				case copyBinBytea:
					if *v.(*string) != `\xdeadbeef00ff` {
						return fmt.Errorf("bytea=%q", *v.(*string))
					}
				case copyBinUUID:
					if *v.(*string) != "550e8400-e29b-41d4-a716-446655440000" {
						return fmt.Errorf("uuid=%q", *v.(*string))
					}
				case copyBinDate:
					if *v.(*string) != "1999-12-31" {
						return fmt.Errorf("date=%q", *v.(*string))
					}
				case copyBinTimestamp:
					if *v.(*string) != "1999-12-31 23:59:59.123456" {
						return fmt.Errorf("timestamp=%q", *v.(*string))
					}
				case copyBinTimestamptz:
					if *v.(*string) != "2026-01-15T12:34:56Z" {
						return fmt.Errorf("timestamptz=%q", *v.(*string))
					}
				case copyBinJSON:
					if string(v.(vibejson.RawValue).Src) != `{"k":1}` {
						return fmt.Errorf("json=%q", string(v.(vibejson.RawValue).Src))
					}
				case copyBinJSONB:
					if string(v.(vibejson.RawValue).Src) != `[true,null,"x"]` {
						return fmt.Errorf("jsonb=%q", string(v.(vibejson.RawValue).Src))
					}
				}
			}
			rowIdx++
			return nil
		}
		for off := 0; off < len(stream); off += step {
			end := min(off+step, len(stream))
			if err := dec.feed(stream[off:end], len(kinds), onRow); err != nil {
				t.Fatalf("step=%d feed(%d:%d): %v", step, off, end, err)
			}
		}
		if err := dec.finish(); err != nil {
			t.Fatalf("step=%d finish: %v", step, err)
		}
		if rowIdx != 2 {
			t.Fatalf("step=%d decoded %d rows, want 2", step, rowIdx)
		}
	}

	// Verify copyBinFloatAny also accepts 4-byte float32 on import.
	var f4 [4]byte
	binary.BigEndian.PutUint32(f4[:], math.Float32bits(2.25))
	var slot copyValueSlot
	var arena []byte
	fv, err := convertCopyBinaryFieldSlot(f4[:], copyBinFloatAny, &slot, &arena)
	if err != nil || *fv.(*float64) != 2.25 {
		t.Fatalf("copyBinFloatAny 4B: val=%v err=%v", fv, err)
	}

	// Verify fail-closed stream framing checks.
	badStreams := []struct {
		name string
		data []byte
	}{
		{"truncated_header", []byte(copyBinarySignature)[:10]},
		{"bad_signature", append([]byte("PGCOPY\n\xfe\r\n\x00"), make([]byte, 8)...)},
		{"nonzero_flags", func() []byte {
			b := appendCopyBinaryHeader(nil)
			binary.BigEndian.PutUint32(b[11:15], 1<<16)
			return appendCopyBinaryTrailer(b)
		}()},
		{"nonzero_extlen", func() []byte {
			b := appendCopyBinaryHeader(nil)
			binary.BigEndian.PutUint32(b[15:19], 4)
			return appendCopyBinaryTrailer(b)
		}()},
		{"wrong_field_count", func() []byte {
			b := appendCopyBinaryHeader(nil)
			b = append(b, 0, 2, 0xff, 0xff)
			return appendCopyBinaryTrailer(b)
		}()},
		{"negative_field_len", func() []byte {
			b := appendCopyBinaryHeader(nil)
			b = append(b, 0, 1, 0xff, 0xff, 0xff, 0xfe) // -2
			return appendCopyBinaryTrailer(b)
		}()},
		{"missing_trailer", func() []byte {
			return appendCopyBinaryHeader(nil)
		}()},
		{"trailing_bytes", func() []byte {
			b := appendCopyBinaryHeader(nil)
			b = appendCopyBinaryTrailer(b)
			return append(b, 0x00)
		}()},
		{"truncated_tuple", func() []byte {
			b := appendCopyBinaryHeader(nil)
			return append(b, 0, 1, 0, 0, 0, 4, 1, 2)
		}()},
	}
	for _, tc := range badStreams {
		var dec copyBinaryDecoder
		dec.reset(1)
		err := dec.feed(tc.data, 1, func([]copyField) error { return nil })
		if err == nil {
			err = dec.finish()
		}
		if err == nil {
			t.Fatalf("bad stream %q unexpectedly succeeded", tc.name)
		}
	}

	// Verify fail-closed per-kind field validation.
	nan32 := make([]byte, 4)
	binary.BigEndian.PutUint32(nan32, math.Float32bits(float32(math.NaN())))
	inf64 := make([]byte, 8)
	binary.BigEndian.PutUint64(inf64, math.Float64bits(math.Inf(1)))
	badFields := []struct {
		name string
		kind copyBinaryKind
		raw  []byte
	}{
		{"int2_len", copyBinInt2, []byte{0}},
		{"int4_len", copyBinInt4, []byte{0, 0}},
		{"int8_len", copyBinInt8, []byte{0, 0, 0, 0}},
		{"float4_len", copyBinFloat4, make([]byte, 8)},
		{"float8_len", copyBinFloat8, make([]byte, 4)},
		{"floatAny_len", copyBinFloatAny, make([]byte, 2)},
		{"float4_nan", copyBinFloat4, nan32},
		{"float8_inf", copyBinFloat8, inf64},
		{"bool_val", copyBinBool, []byte{2}},
		{"bool_len", copyBinBool, nil},
		{"uuid_len", copyBinUUID, make([]byte, 15)},
		{"date_len", copyBinDate, make([]byte, 8)},
		{"ts_len", copyBinTimestamp, make([]byte, 4)},
		{"tstz_len", copyBinTimestamptz, make([]byte, 4)},
		{"json_bad", copyBinJSON, []byte(`{bad`)},
		{"jsonb_ver", copyBinJSONB, []byte{2, '{', '}'}},
		{"jsonb_empty", copyBinJSONB, nil},
		{"jsonb_bad", copyBinJSONB, []byte{1, '{', 'x'}},
	}
	for _, tc := range badFields {
		if _, err := convertCopyBinaryFieldSlot(tc.raw, tc.kind, &slot, &arena); err == nil {
			t.Fatalf("bad field %q unexpectedly succeeded", tc.name)
		}
	}

	// Verify parseCopyInt64Fast edge cases.
	intCases := []struct {
		in   string
		want int64
		ok   bool
	}{
		{"0", 0, true},
		{"-0", 0, true},
		{"+42", 42, true},
		{"9223372036854775807", math.MaxInt64, true},
		{"-9223372036854775808", math.MinInt64, true},
		{"9223372036854775808", 0, false},
		{"-9223372036854775809", 0, false},
		{"123456789012345678901", 0, false},
		{"", 0, false},
		{"-", 0, false},
		{"+", 0, false},
		{"12a", 0, false},
	}
	for _, tc := range intCases {
		got, ok := parseCopyInt64Fast([]byte(tc.in))
		if ok != tc.ok || (ok && got != tc.want) {
			t.Fatalf("parseCopyInt64Fast(%q) = (%d,%v), want (%d,%v)", tc.in, got, ok, tc.want, tc.ok)
		}
	}

	// Warm zero-alloc gates on binary encode, decode, and integer fast parse.
	dst := make([]byte, 0, 256)
	sc := make([]byte, 0, 64)
	i8Cell := query.Int64Cell(123456789)
	f8Cell := query.FloatSpellingCell(3.5, nil)
	bCell := query.BoolCell(true)
	tCell := textCell("alpha_0123456789")
	tsCell := textCell("2026-01-15 12:34:56.000000+00")
	if allocs := testing.AllocsPerRun(200, func() {
		var err error
		dst, sc, err = appendCopyBinaryCell(dst[:0], sc[:0], i8Cell, copyBinInt8)
		if err != nil {
			t.Fatal(err)
		}
		dst, sc, err = appendCopyBinaryCell(dst, sc[:0], f8Cell, copyBinFloat8)
		if err != nil {
			t.Fatal(err)
		}
		dst, sc, err = appendCopyBinaryCell(dst, sc[:0], bCell, copyBinBool)
		if err != nil {
			t.Fatal(err)
		}
		dst, sc, err = appendCopyBinaryCell(dst, sc[:0], tCell, copyBinText)
		if err != nil {
			t.Fatal(err)
		}
		dst, sc, err = appendCopyBinaryCell(dst, sc[:0], tsCell, copyBinTimestamptz)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("appendCopyBinaryCell warm allocs=%v, want 0", allocs)
	}

	var dec copyBinaryDecoder
	dec.reset(len(kinds))
	arena = make([]byte, 0, 512)
	var i8Bytes [8]byte
	binary.BigEndian.PutUint64(i8Bytes[:], 123456789)
	var f8Bytes [8]byte
	binary.BigEndian.PutUint64(f8Bytes[:], math.Float64bits(3.5))
	rawTuple := make([]byte, 0, 64)
	rawTuple = appendCopyBinaryHeader(rawTuple)
	rawTuple = append(rawTuple, 0, 2, 0, 0, 0, 8)
	rawTuple = append(rawTuple, i8Bytes[:]...)
	rawTuple = append(rawTuple, 0, 0, 0, 8)
	rawTuple = append(rawTuple, f8Bytes[:]...)
	rawTuple = appendCopyBinaryTrailer(rawTuple)
	var fastSlots [2]copyValueSlot
	var decErr error
	onFastRow := func(fields []copyField) error {
		if _, err := convertCopyBinaryFieldSlot(fields[0].data, copyBinInt8, &fastSlots[0], &arena); err != nil {
			return err
		}
		_, err := convertCopyBinaryFieldSlot(fields[1].data, copyBinFloat8, &fastSlots[1], &arena)
		return err
	}
	if allocs := testing.AllocsPerRun(200, func() {
		dec.reset(2)
		arena = arena[:0]
		decErr = dec.feed(rawTuple, 2, onFastRow)
	}); allocs != 0 || decErr != nil {
		t.Fatalf("copyBinaryDecoder.feed warm allocs=%v err=%v, want 0/nil", allocs, decErr)
	}
	intBytes := []byte("9876543210123")
	if allocs := testing.AllocsPerRun(200, func() {
		if v, ok := parseCopyInt64Fast(intBytes); !ok || v != 9876543210123 {
			t.Fatal("bad fast int")
		}
	}); allocs != 0 {
		t.Fatalf("parseCopyInt64Fast warm allocs=%v, want 0", allocs)
	}
}
