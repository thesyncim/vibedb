package colwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func oltp8Spec() []StreamColSpec {
	return []StreamColSpec{
		{Type: StreamColInt64},                      // 0: id
		{Type: StreamColStructural},                 // 1: ts
		{Type: StreamColDict, MaxDictEntries: 4096}, // 2: tenant
		{Type: StreamColDict, MaxDictEntries: 256},  // 3: status
		{Type: StreamColStructural},                 // 4: uid
		{Type: StreamColStructural},                 // 5: ip
		{Type: StreamColDecimal},                    // 6: price
		{Type: StreamColFloat64},                    // 7: latency_ms
	}
}

func makeOLTP8Frame(rows, frame int) []StreamColData {
	ids := make([]int64, rows)
	prices := make([][]byte, rows)
	lat := make([]float64, rows)
	statuses := []string{"ok", "created", "pending", "retry", "refunded"}
	statusRows := make([][]byte, rows)
	for i := range rows {
		ids[i] = int64(frame*rows + i + 1)
		cents := 100 + ((frame*rows + i) * 37 % 9900)
		prices[i] = fmt.Appendf(nil, "%d.%02d", cents/100, cents%100)
		lat[i] = float64(10+(i*13+frame)%490) / 10.0
		statusRows[i] = []byte(statuses[(i+frame)%len(statuses)])
	}
	return []StreamColData{
		{Ints: ids},
		{Strings: makeStreamTimestamps(rows, frame)},
		{Strings: makeStreamDictStrings(rows, 16, "tenant-prod")},
		{Strings: statusRows},
		{Strings: makeStreamUUIDs(rows, frame)},
		{Strings: makeStreamIPv4(rows, frame)},
		{Strings: prices},
		{Floats: lat},
	}
}

func oltp8JSONBytes(cols []StreamColData) []byte {
	rows := len(cols[0].Ints)
	var buf bytes.Buffer
	buf.Grow(rows * 180)
	for i := range rows {
		if i > 0 {
			buf.WriteByte('\n')
		}
		fmt.Fprintf(&buf, `{"id":%d,"ts":%q,"tenant":%q,"status":%q,"uid":%q,"ip":%q,"price":%s,"latency_ms":%.1f}`,
			cols[0].Ints[i], cols[1].Strings[i], cols[2].Strings[i], cols[3].Strings[i],
			cols[4].Strings[i], cols[5].Strings[i], cols[6].Strings[i], cols[7].Floats[i])
	}
	return buf.Bytes()
}

func TestStreamALPWireRoundTripAndPushdown(t *testing.T) {
	var sc StreamDictScratch
	negZero := math.Copysign(0, -1)
	vals := []float64{19.99, 0.0, negZero, -42.5, math.NaN(), math.Inf(1), math.Inf(-1), 100.25, 19.99, 55.75}
	wire, _ := EncodeALPFloat64WireInto(nil, vals, &sc)
	var gotF []float64
	var err error
	gotF, _, err = DecodeALPFloat64WireInto(gotF[:0], wire, &sc)
	if err != nil || len(gotF) != len(vals) {
		t.Fatalf("float decode err=%v len=%d", err, len(gotF))
	}
	for i := range vals {
		if math.Float64bits(gotF[i]) != math.Float64bits(vals[i]) {
			t.Fatalf("float row %d: got %x want %x", i, math.Float64bits(gotF[i]), math.Float64bits(vals[i]))
		}
	}
	// Direct compressed range count on CSW1+ALP1 wire frame.
	var view storeio.ALPView
	kind, err := OpenALPWire(wire, &view)
	if err != nil || kind != CSWKindALPFloat64 {
		t.Fatalf("OpenALPWire float kind=%d err=%v", kind, err)
	}
	cnt, err := view.CountALPFloat64Range(10.0, 60.0, true, true)
	if err != nil || cnt != 3 {
		t.Fatalf("float range count=%d err=%v want 3", cnt, err)
	}

	// Exact JSON decimal spellings incl. trailing zeros & scientific notation.
	decRows := [][]byte{[]byte("19.99"), []byte("100.00"), []byte("100.000"), []byte("-0.42"), []byte("1e-5"), []byte("25.00"), []byte("50.50")}
	decWire, _ := EncodeALPDecimalWireInto(nil, decRows, &sc)
	var decBytes []byte
	var decGot [][]byte
	decBytes, decGot, _, err = DecodeALPDecimalWireInto(decBytes[:0], decGot[:0], decWire, &sc)
	if err != nil || len(decGot) != len(decRows) {
		t.Fatalf("dec decode err=%v len=%d", err, len(decGot))
	}
	for i := range decRows {
		if !bytes.Equal(decGot[i], decRows[i]) {
			t.Fatalf("dec row %d: got %q want %q", i, decGot[i], decRows[i])
		}
	}
	kind, err = OpenALPWire(decWire, &view)
	if err != nil || kind != CSWKindALPDecimal {
		t.Fatalf("OpenALPWire dec kind=%d err=%v", kind, err)
	}
	sel, err := view.FilterALPDecimalRangeInto(nil, storeio.ALPDecimal{Mant: 1999, Scale: 2}, storeio.ALPDecimal{Mant: 5050, Scale: 2}, true, true)
	if err != nil || len(sel) != 3 {
		t.Fatalf("dec range sel=%v err=%v want 3 matches", sel, err)
	}

	// Cross-kind rejection (fail-closed).
	if _, _, _, err := DecodeStructuralWireInto(nil, nil, wire, &sc); !errors.Is(err, ErrStreamDictCorrupt) {
		t.Fatalf("DecodeStructuralWireInto accepted ALP float frame: %v", err)
	}
	if _, _, _, err := DecodeStructuralWireInto(nil, nil, decWire, &sc); !errors.Is(err, ErrStreamDictCorrupt) {
		t.Fatalf("DecodeStructuralWireInto accepted ALP dec frame: %v", err)
	}
	if _, _, err := DecodeALPFloat64WireInto(nil, decWire, &sc); !errors.Is(err, ErrStreamDictCorrupt) {
		t.Fatalf("DecodeALPFloat64WireInto accepted decimal frame: %v", err)
	}
	if _, _, _, err := DecodeALPDecimalWireInto(nil, nil, wire, &sc); !errors.Is(err, ErrStreamDictCorrupt) {
		t.Fatalf("DecodeALPDecimalWireInto accepted float frame: %v", err)
	}
}

func TestStreamBatchV2RoundTripAndFailClosed(t *testing.T) {
	spec := oltp8Spec()
	enc := NewStreamBatchEncoder(spec)
	dec := NewStreamBatchDecoder(spec)
	var out StreamBatchOutput
	var buf []byte

	// Empty frame (0 rows).
	empty := makeOLTP8Frame(0, 0)
	var err error
	buf, err = enc.EncodeBatchInto(buf[:0], empty)
	if err != nil {
		t.Fatal(err)
	}
	if err := dec.DecodeBatchInto(&out, buf); err != nil || out.RowCount != 0 {
		t.Fatalf("empty decode: rows=%d err=%v", out.RowCount, err)
	}

	// Multi-frame round-trip (frames 1..5).
	for f := 1; f <= 5; f++ {
		cols := makeOLTP8Frame(128, f)
		buf, err = enc.EncodeBatchInto(buf[:0], cols)
		if err != nil {
			t.Fatal(err)
		}
		if err := dec.DecodeBatchInto(&out, buf); err != nil {
			t.Fatalf("frame %d decode: %v", f, err)
		}
		if out.RowCount != 128 {
			t.Fatalf("frame %d rows=%d", f, out.RowCount)
		}
		for i := range 128 {
			if out.Cols[0].Ints[i] != cols[0].Ints[i] {
				t.Fatalf("f=%d col0 row %d mismatch", f, i)
			}
			for _, ci := range []int{1, 2, 3, 4, 5, 6} {
				if !bytes.Equal(out.Cols[ci].Strings[i], cols[ci].Strings[i]) {
					t.Fatalf("f=%d col%d row %d: got %q want %q", f, ci, i, out.Cols[ci].Strings[i], cols[ci].Strings[i])
				}
			}
			if math.Float64bits(out.Cols[7].Floats[i]) != math.Float64bits(cols[7].Floats[i]) {
				t.Fatalf("f=%d col7 row %d mismatch", f, i)
			}
		}
	}

	// Direct single-column projection + compressed ALP range pushdown.
	colEnc, colPayload, rc, err := OpenBatchColumn(buf, 7)
	if err != nil || colEnc != StreamEncALPFloat64 || rc != 128 {
		t.Fatalf("OpenBatchColumn col7: enc=%v rc=%d err=%v", colEnc, rc, err)
	}
	var view storeio.ALPView
	if kind, err := OpenALPWire(colPayload, &view); err != nil || kind != CSWKindALPFloat64 {
		t.Fatalf("OpenALPWire col7: kind=%d err=%v", kind, err)
	}
	if _, err := view.CountALPFloat64Range(5.0, 20.0, true, true); err != nil {
		t.Fatal(err)
	}

	// Fail-closed: truncation, bit flips, wrong sequence, atomic rollback.
	goodSeq := dec.FrameSeq()
	goodDict2 := dec.dicts[2].EntryCount()
	goodDict3 := dec.dicts[3].EntryCount()
	for i := range len(buf) {
		if err := dec.DecodeBatchInto(&out, buf[:i]); !errors.Is(err, ErrStreamBatchCorrupt) {
			t.Fatalf("trunc %d: %v", i, err)
		}
	}
	for _, pos := range []int{0, 4, 6, 8, 12, 16, len(buf) / 2, len(buf) - 1} {
		bad := bytes.Clone(buf)
		bad[pos] ^= 1
		if err := dec.DecodeBatchInto(&out, bad); !errors.Is(err, ErrStreamBatchCorrupt) {
			t.Fatalf("flip %d: %v", pos, err)
		}
	}
	// Wrong frameSeq fails closed without mutating decoder.
	if err := dec.DecodeBatchInto(&out, buf); !errors.Is(err, ErrStreamBatchSequence) {
		t.Fatalf("replay seq err=%v", err)
	}
	// Corrupt inner column 6 after valid dict columns 2 & 3 -> atomic rollback!
	enc.Reset()
	dec.Reset()
	f0 := makeOLTP8Frame(32, 0)
	f0Buf, err := enc.EncodeBatchInto(nil, f0)
	if err != nil {
		t.Fatal(err)
	}
	badInner := bytes.Clone(f0Buf)
	// Flip byte inside column 6 payload (near end, before col7 + CRC) and recompute CSB2 CRC.
	offCol7 := len(badInner) - 4 - 8
	badInner[offCol7] ^= 0x40
	binary.LittleEndian.PutUint32(badInner[len(badInner)-4:], storeio.PageChecksum(badInner[:len(badInner)-4]))
	if err := dec.DecodeBatchInto(&out, badInner); err == nil {
		t.Fatal("expected error on corrupt inner column")
	}
	if dec.FrameSeq() != 0 || dec.dicts[2].EntryCount() != 0 || dec.dicts[3].EntryCount() != 0 {
		t.Fatalf("decoder mutated on failed inner column: seq=%d d2=%d d3=%d",
			dec.FrameSeq(), dec.dicts[2].EntryCount(), dec.dicts[3].EntryCount())
	}
	_ = goodSeq
	_ = goodDict2
	_ = goodDict3

	// Encoder atomic rollback when a later dict column overflows maxEntries.
	smallSpec := []StreamColSpec{
		{Type: StreamColDict, MaxDictEntries: 64},
		{Type: StreamColDict, MaxDictEntries: 2},
	}
	se := NewStreamBatchEncoder(smallSpec)
	badCols := []StreamColData{
		{Strings: [][]byte{[]byte("a"), []byte("b"), []byte("c")}},
		{Strings: [][]byte{[]byte("x"), []byte("y"), []byte("z")}},
	}
	if _, err := se.EncodeBatchInto(nil, badCols); !errors.Is(err, ErrStreamDictFull) {
		t.Fatalf("expected ErrStreamDictFull, got %v", err)
	}
	if se.FrameSeq() != 0 || se.dicts[0].EntryCount() != 0 || se.dicts[1].EntryCount() != 0 {
		t.Fatalf("encoder mutated on overflow: seq=%d d0=%d d1=%d",
			se.FrameSeq(), se.dicts[0].EntryCount(), se.dicts[1].EntryCount())
	}
}

func TestStreamDictV2ZeroAllocs(t *testing.T) {
	const rows = 4096
	var sc StreamDictScratch

	// 1. All 5 CSW1 structural kinds decode at 0 allocs/run warm (no 3,072 B alloc!).
	rawRows := make([][]byte, rows)
	for i := range rows {
		rawRows[i] = fmt.Appendf(nil, "%08x%08x", uint64(i)*2654435761, uint64(i)*2246822519)
	}
	for _, tc := range []struct {
		name string
		rows [][]byte
	}{
		{"timestamp", makeStreamTimestamps(rows, 0)},
		{"uuid", makeStreamUUIDs(rows, 0)},
		{"ipv4", makeStreamIPv4(rows, 0)},
		{"fsst_urls", makeStreamURLs(rows, 0)},
		{"raw", rawRows},
	} {
		wire := make([]byte, 0, rows*64)
		wire, _ = EncodeStructuralWireInto(wire[:0], tc.rows, &sc)
		decBytes := make([]byte, 0, rows*128)
		decRows := make([][]byte, 0, rows)
		var err error
		decBytes, decRows, _, err = DecodeStructuralWireInto(decBytes[:0], decRows[:0], wire, &sc)
		if err != nil {
			t.Fatalf("%s warmup: %v", tc.name, err)
		}
		if a := testing.AllocsPerRun(50, func() {
			var err error
			decBytes, decRows, _, err = DecodeStructuralWireInto(decBytes[:0], decRows[:0], wire, &sc)
			if err != nil {
				t.Fatal(err)
			}
		}); a != 0 {
			t.Fatalf("CSW1 decode %s: got %.2f allocs/run, want 0", tc.name, a)
		}
	}

	// 2. ALP1 float64 & decimal encode/decode/range pushdown at 0 allocs/run warm.
	cols := makeOLTP8Frame(rows, 0)
	fWire := make([]byte, 0, rows*16)
	fWire, _ = EncodeALPFloat64WireInto(fWire[:0], cols[7].Floats, &sc)
	fOut := make([]float64, 0, rows)
	fOut, _, _ = DecodeALPFloat64WireInto(fOut[:0], fWire, &sc)
	sel := make([]uint32, 0, rows)
	var view storeio.ALPView
	if a := testing.AllocsPerRun(50, func() {
		fWire, _ = EncodeALPFloat64WireInto(fWire[:0], cols[7].Floats, &sc)
	}); a != 0 {
		t.Fatalf("ALP float64 encode: %.2f allocs/run", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		var err error
		fOut, _, err = DecodeALPFloat64WireInto(fOut[:0], fWire, &sc)
		if err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("ALP float64 decode: %.2f allocs/run", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		_, err := OpenALPWire(fWire, &view)
		if err != nil {
			t.Fatal(err)
		}
		_, err = view.CountALPFloat64Range(10.0, 20.0, true, true)
		if err != nil {
			t.Fatal(err)
		}
		sel, err = view.FilterALPFloat64RangeInto(sel[:0], 10.0, 20.0, true, true)
		if err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("ALP float64 range pushdown: %.2f allocs/run", a)
	}

	dWire := make([]byte, 0, rows*16)
	dWire, _ = EncodeALPDecimalWireInto(dWire[:0], cols[6].Strings, &sc)
	dBytes := make([]byte, 0, rows*16)
	dRows := make([][]byte, 0, rows)
	dBytes, dRows, _, _ = DecodeALPDecimalWireInto(dBytes[:0], dRows[:0], dWire, &sc)
	if a := testing.AllocsPerRun(50, func() {
		dWire, _ = EncodeALPDecimalWireInto(dWire[:0], cols[6].Strings, &sc)
	}); a != 0 {
		t.Fatalf("ALP decimal encode: %.2f allocs/run", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		var err error
		dBytes, dRows, _, err = DecodeALPDecimalWireInto(dBytes[:0], dRows[:0], dWire, &sc)
		if err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("ALP decimal decode: %.2f allocs/run", a)
	}
	loDec := storeio.ALPDecimal{Mant: 1000, Scale: 2}
	hiDec := storeio.ALPDecimal{Mant: 2500, Scale: 2}
	if a := testing.AllocsPerRun(50, func() {
		_, err := OpenALPWire(dWire, &view)
		if err != nil {
			t.Fatal(err)
		}
		sel, err = view.FilterALPDecimalRangeInto(sel[:0], loDec, hiDec, true, true)
		if err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("ALP decimal range pushdown: %.2f allocs/run", a)
	}

	// 3. Full 8-column CSB2 steady-state encode & decode at 0 allocs/run warm.
	spec := oltp8Spec()
	enc := NewStreamBatchEncoder(spec)
	dec := NewStreamBatchDecoder(spec)
	var out StreamBatchOutput
	frameBuf := make([]byte, 0, rows*128)
	var err error
	// Prime dicts in frame 0.
	frameBuf, err = enc.EncodeBatchInto(frameBuf[:0], cols)
	if err != nil {
		t.Fatal(err)
	}
	if err := dec.DecodeBatchInto(&out, frameBuf); err != nil {
		t.Fatal(err)
	}
	// Steady-state frame 1 (0 new dict entries).
	frame1, err := enc.EncodeBatchInto(nil, cols)
	if err != nil {
		t.Fatal(err)
	}
	if err := dec.DecodeBatchInto(&out, frame1); err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(50, func() {
		enc.frameSeq = 1
		enc.dicts[2].generation = 1
		enc.dicts[3].generation = 1
		var err error
		frameBuf, err = enc.EncodeBatchInto(frameBuf[:0], cols)
		if err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("CSB2 8-col encode steady: %.2f allocs/run", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		dec.frameSeq = 1
		dec.dicts[2].generation = 1
		dec.dicts[3].generation = 1
		if err := dec.DecodeBatchInto(&out, frame1); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("CSB2 8-col decode steady: %.2f allocs/run", a)
	}
}

func FuzzStreamBatchV2(f *testing.F) {
	spec := oltp8Spec()
	enc := NewStreamBatchEncoder(spec)
	frame, _ := enc.EncodeBatchInto(nil, makeOLTP8Frame(16, 0))
	f.Add(frame)
	var sc StreamDictScratch
	fw, _ := EncodeALPFloat64WireInto(nil, []float64{1.5, 2.5, math.NaN()}, &sc)
	f.Add(fw)
	dw, _ := EncodeALPDecimalWireInto(nil, [][]byte{[]byte("19.99"), []byte("100.00")}, &sc)
	f.Add(dw)
	f.Fuzz(func(t *testing.T, data []byte) {
		var view storeio.ALPView
		var sc StreamDictScratch
		_, _ = OpenALPWire(data, &view)
		_, _, _ = DecodeALPFloat64WireInto(nil, data, &sc)
		_, _, _, _ = DecodeALPDecimalWireInto(nil, nil, data, &sc)
		_, _, _, _ = DecodeStructuralWireInto(nil, nil, data, &sc)
		_, _, _, _ = OpenBatchColumn(data, 0)
		dec := NewStreamBatchDecoder(spec)
		var out StreamBatchOutput
		_ = dec.DecodeBatchInto(&out, data)
	})
}

func TestStreamBatchV2CorpusReport(t *testing.T) {
	const rowsPerFrame = 4096
	spec := oltp8Spec()
	for _, frames := range []int{1, 2, 10, 100} {
		enc := NewStreamBatchEncoder(spec)
		var buf []byte
		var f1Bytes, fNBytes, totalBytes, jsonTotal, flateTotal int
		for f := range frames {
			cols := makeOLTP8Frame(rowsPerFrame, f)
			var err error
			buf, err = enc.EncodeBatchInto(buf[:0], cols)
			if err != nil {
				t.Fatal(err)
			}
			if f == 0 {
				f1Bytes = len(buf)
			} else {
				fNBytes += len(buf)
			}
			totalBytes += len(buf)
			if f < 2 || frames <= 10 {
				jb := oltp8JSONBytes(cols)
				jsonTotal += len(jb)
				flateTotal += flateBytes(jb)
			}
		}
		sampleFrames := frames
		if frames > 10 {
			sampleFrames = 2
		}
		f2Avg := 0.0
		if frames > 1 {
			f2Avg = float64(fNBytes) / float64((frames-1)*rowsPerFrame)
		}
		t.Logf("CSB2 8-col frames=%3d | json=%6.2f | flate=%5.2f | f1=%5.2f | f2..N=%5.2f | total=%5.2f B/row",
			frames,
			float64(jsonTotal)/float64(sampleFrames*rowsPerFrame),
			float64(flateTotal)/float64(sampleFrames*rowsPerFrame),
			float64(f1Bytes)/float64(rowsPerFrame),
			f2Avg,
			float64(totalBytes)/float64(frames*rowsPerFrame))
	}
}

func BenchmarkStreamBatchV2(b *testing.B) {
	const rows = 4096
	spec := oltp8Spec()
	cols := makeOLTP8Frame(rows, 0)
	enc := NewStreamBatchEncoder(spec)
	dec := NewStreamBatchDecoder(spec)
	var out StreamBatchOutput
	var sc StreamDictScratch

	frameBuf := make([]byte, 0, rows*128)
	var err error
	frameBuf, err = enc.EncodeBatchInto(frameBuf[:0], cols)
	if err != nil {
		b.Fatal(err)
	}
	if err := dec.DecodeBatchInto(&out, frameBuf); err != nil {
		b.Fatal(err)
	}
	frame1, err := enc.EncodeBatchInto(nil, cols)
	if err != nil {
		b.Fatal(err)
	}
	if err := dec.DecodeBatchInto(&out, frame1); err != nil {
		b.Fatal(err)
	}

	b.Run("CSB2_8col/EncodeSteady", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			enc.frameSeq = 1
			enc.dicts[2].generation = 1
			enc.dicts[3].generation = 1
			frameBuf, err = enc.EncodeBatchInto(frameBuf[:0], cols)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
		b.ReportMetric(float64(len(frameBuf))/float64(rows), "wireB/row")
	})
	b.Run("CSB2_8col/DecodeSteady", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			dec.frameSeq = 1
			dec.dicts[2].generation = 1
			dec.dicts[3].generation = 1
			if err := dec.DecodeBatchInto(&out, frame1); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
	})

	// ALP1 wire bench.
	fWire, _ := EncodeALPFloat64WireInto(nil, cols[7].Floats, &sc)
	fOut := make([]float64, 0, rows)
	b.Run("ALP_Float64/Encode", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			fWire, _ = EncodeALPFloat64WireInto(fWire[:0], cols[7].Floats, &sc)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
		b.ReportMetric(float64(len(fWire))/float64(rows), "wireB/row")
	})
	b.Run("ALP_Float64/Decode", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			fOut, _, err = DecodeALPFloat64WireInto(fOut[:0], fWire, &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
	})
	var view storeio.ALPView
	b.Run("ALP_Float64/RangeCount", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := OpenALPWire(fWire, &view); err != nil {
				b.Fatal(err)
			}
			if _, err := view.CountALPFloat64Range(10.0, 20.0, true, true); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
	})
}
