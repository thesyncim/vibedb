package pgwirecluster

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/pgwire"
	"math"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
)

func csb2TestSpec() ([]colwire.StreamColSpec, []column) {
	spec := []colwire.StreamColSpec{
		{Type: colwire.StreamColInt64},                      // 0: id (int8)
		{Type: colwire.StreamColStructural},                 // 1: ts (timestamptz)
		{Type: colwire.StreamColDict, MaxDictEntries: 4096}, // 2: tenant (text)
		{Type: colwire.StreamColDict, MaxDictEntries: 256},  // 3: status (text)
		{Type: colwire.StreamColStructural},                 // 4: uid (uuid)
		{Type: colwire.StreamColStructural},                 // 5: ip (text)
		{Type: colwire.StreamColDecimal},                    // 6: price (numeric)
		{Type: colwire.StreamColFloat64},                    // 7: latency_ms (float8)
	}
	cols := []column{
		{name: "id", typ: typeInt8},
		{name: "ts", typ: typeTimestamptz},
		{name: "tenant", typ: typeText},
		{name: "status", typ: typeText},
		{name: "uid", typ: typeUUID},
		{name: "ip", typ: typeText},
		{name: "price", typ: typeNumeric},
		{name: "latency_ms", typ: typeFloat8},
	}
	return spec, cols
}

func makeCSB2TestBatch(rows, frame int) []colwire.StreamColData {
	ids := make([]int64, rows)
	ts := make([][]byte, rows)
	tenants := make([][]byte, rows)
	statuses := make([][]byte, rows)
	uids := make([][]byte, rows)
	ips := make([][]byte, rows)
	prices := make([][]byte, rows)
	lats := make([]float64, rows)

	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(frame*rows) * 10 * time.Millisecond)
	statusList := []string{"ok", "created", "pending", "retry", "refunded"}
	for i := range rows {
		n := uint64(frame*rows + i)
		ids[i] = int64(n + 1)
		ts[i] = []byte(base.Add(time.Duration(i) * 10 * time.Millisecond).Format("2006-01-02T15:04:05.000Z"))
		tenants[i] = fmt.Appendf(nil, "tenant-prod-%04d", i%16)
		statuses[i] = []byte(statusList[(i+frame)%len(statusList)])
		uids[i] = fmt.Appendf(nil, "%08x-%04x-4%03x-8%03x-%012x",
			uint32(n*2654435761), uint16(n>>16), uint16(n&0xfff), uint16((n>>4)&0xfff), n*0x9e3779b97f4a7c15&0xffffffffffff)
		ips[i] = fmt.Appendf(nil, "10.%d.%d.%d", (n>>16)&255, (n>>8)&255, n&255)
		cents := 100 + ((frame*rows + i) * 37 % 9900)
		prices[i] = fmt.Appendf(nil, "%d.%02d", cents/100, cents%100)
		lats[i] = float64(10+(i*13+frame)%490) / 10.0
	}
	return []colwire.StreamColData{
		{Ints: ids},
		{Strings: ts},
		{Strings: tenants},
		{Strings: statuses},
		{Strings: uids},
		{Strings: ips},
		{Strings: prices},
		{Floats: lats},
	}
}

func quoteCellBytes(s []byte) []byte {
	b := make([]byte, len(s)+2)
	b[0] = '"'
	copy(b[1:], s)
	b[len(s)+1] = '"'
	return b
}

func loadCSB2(re *pgwire.CellRowEncoder, cols []column, formats []int16, batch []colwire.StreamColData, nulls [][]uint64) {
	rows := len(batch[0].Ints)
	re.Reset(directCols(cols), formats)
	for c := range cols {
		cells := make([]query.Cell, rows)
		for r := range rows {
			if nulls != nil && csb2IsNull(nulls[c], r) {
				cells[r] = query.NullCell()
				continue
			}
			switch c {
			case 0:
				cells[r] = query.Int64Cell(batch[c].Ints[r])
			case 1, 2, 3, 4, 5:
				cells[r] = query.QuotedStringCell(quoteCellBytes(batch[c].Strings[r]))
			case 6:
				cells[r] = query.FloatSpellingCell(0, batch[c].Strings[r])
			case 7:
				cells[r] = query.FloatSpellingCell(batch[c].Floats[r], nil)
			}
		}
		re.SetColumn(c, cells)
	}
}

func encodeWithRowEncoder(t testing.TB, cols []column, formats []int16, batch []colwire.StreamColData, nulls [][]uint64) []byte {
	t.Helper()
	rows := len(batch[0].Ints)
	var re pgwire.CellRowEncoder
	loadCSB2(&re, cols, formats, batch, nulls)
	dst, _, _, err := re.AppendRange(nil, 0, rows, 1<<30, 0)
	if err != nil {
		t.Fatal(err)
	}
	return dst
}

func TestCSB2ToPGWireExactParity(t *testing.T) {
	spec, cols := csb2TestSpec()
	const rows = 128

	formatCases := []struct {
		name    string
		formats []int16
	}{
		{"text", []int16{formatText}},
		{"binary", []int16{formatBinary}},
		{"mixed", []int16{formatBinary, formatBinary, formatText, formatBinary, formatBinary, formatText, formatBinary, formatBinary}},
	}

	for _, fc := range formatCases {
		t.Run(fc.name, func(t *testing.T) {
			enc := colwire.NewStreamBatchEncoder(spec)
			dec := colwire.NewStreamBatchDecoder(spec)
			var cw CSB2DataRowWriter
			var got, frame []byte
			var err error

			for f := range 3 {
				batch := makeCSB2TestBatch(rows, f)
				var nulls [][]uint64
				if f == 2 {
					nulls = make([][]uint64, len(spec))
					for c := range nulls {
						nulls[c] = make([]uint64, (rows+63)/64)
						bit := (c * 13) % rows
						nulls[c][bit>>6] |= 1 << (uint(bit) & 63)
					}
				}
				frame, err = enc.EncodeBatchInto(frame[:0], batch)
				if err != nil {
					t.Fatal(err)
				}
				var n int
				got, n, err = cw.AppendCSB2Batch(got[:0], dec, frame, directCols(cols), fc.formats, nulls)
				if err != nil || n != rows {
					t.Fatalf("frame %d: n=%d err=%v", f, n, err)
				}
				want := encodeWithRowEncoder(t, cols, fc.formats, batch, nulls)
				if !bytes.Equal(got, want) {
					t.Fatalf("frame %d byte mismatch: got %d B, want %d B", f, len(got), len(want))
				}
			}
		})
	}
}

func TestCSB2ToPGWireEdgeCasesAndFailClosed(t *testing.T) {
	spec, cols := csb2TestSpec()
	batch := makeCSB2TestBatch(8, 0)
	// Edge timestamps: 1999-12-31 (pre-2000), 1970-01-01, 2000-01-01 (PG epoch).
	batch[1].Strings[0] = []byte("1999-12-31T23:59:59.500Z")
	batch[1].Strings[1] = []byte("1970-01-01T00:00:00.000Z")
	batch[1].Strings[2] = []byte("2000-01-01T00:00:00.000Z")
	// Edge decimals & floats.
	batch[6].Strings[0] = []byte("0.00")
	batch[6].Strings[1] = []byte("100.00")
	batch[6].Strings[2] = []byte("-0.42")
	batch[6].Strings[3] = []byte("12345678901234567890.1234")
	batch[6].Strings[4] = []byte("1e-5")
	batch[7].Floats[0] = math.Copysign(0, -1)
	batch[7].Floats[1] = math.NaN()
	batch[7].Floats[2] = math.Inf(1)
	batch[7].Floats[3] = math.Inf(-1)
	batch[7].Floats[4] = 1e-5
	batch[7].Floats[5] = 1e16

	for _, fmtCode := range []int16{formatText, formatBinary} {
		enc := colwire.NewStreamBatchEncoder(spec)
		dec := colwire.NewStreamBatchDecoder(spec)
		frame, err := enc.EncodeBatchInto(nil, batch)
		if err != nil {
			t.Fatal(err)
		}
		var cw CSB2DataRowWriter
		got, n, err := cw.AppendCSB2Batch(nil, dec, frame, directCols(cols), []int16{fmtCode}, nil)
		if err != nil || n != 8 {
			t.Fatalf("fmt=%d n=%d err=%v", fmtCode, n, err)
		}
		want := encodeWithRowEncoder(t, cols, []int16{fmtCode}, batch, nil)
		if !bytes.Equal(got, want) {
			t.Fatalf("edge fmt=%d mismatch:\n got=%x\nwant=%x", fmtCode, got, want)
		}
	}

	// Pre-1970 + non-UTC offset fallback (stored as StructuralRaw inside CSW1).
	batchPre := makeCSB2TestBatch(4, 0)
	batchPre[1].Strings[0] = []byte("1969-12-31T23:59:59.000Z")
	batchPre[1].Strings[1] = []byte("2026-06-01T12:34:56.789+02:00")
	for _, fmtCode := range []int16{formatText, formatBinary} {
		enc := colwire.NewStreamBatchEncoder(spec)
		dec := colwire.NewStreamBatchDecoder(spec)
		frame, err := enc.EncodeBatchInto(nil, batchPre)
		if err != nil {
			t.Fatal(err)
		}
		var cw CSB2DataRowWriter
		got, n, err := cw.AppendCSB2Batch(nil, dec, frame, directCols(cols), []int16{fmtCode}, nil)
		if err != nil || n != 4 {
			t.Fatalf("pre1970 fmt=%d n=%d err=%v", fmtCode, n, err)
		}
		want := encodeWithRowEncoder(t, cols, []int16{fmtCode}, batchPre, nil)
		if !bytes.Equal(got, want) {
			t.Fatalf("pre1970 fmt=%d mismatch", fmtCode)
		}
	}

	// Fail-closed: truncation, bit flips, wrong schema, atomic inner rollback.
	enc := colwire.NewStreamBatchEncoder(spec)
	dec := colwire.NewStreamBatchDecoder(spec)
	frame, err := enc.EncodeBatchInto(nil, batch)
	if err != nil {
		t.Fatal(err)
	}
	var cw CSB2DataRowWriter
	for i := range len(frame) {
		if _, _, err := cw.AppendCSB2Batch(nil, dec, frame[:i], directCols(cols), []int16{formatBinary}, nil); !errors.Is(err, colwire.ErrStreamBatchCorrupt) {
			t.Fatalf("trunc %d: %v", i, err)
		}
	}
	bad := bytes.Clone(frame)
	bad[len(bad)-1] ^= 1
	if _, _, err := cw.AppendCSB2Batch(nil, dec, bad, directCols(cols), []int16{formatBinary}, nil); err == nil {
		t.Fatal("accepted corrupt CRC")
	}
	if _, _, err := cw.AppendCSB2Batch(nil, dec, frame, directCols(cols[:4]), []int16{formatBinary}, nil); !errors.Is(err, colwire.ErrStreamBatchSchema) {
		t.Fatalf("bad schema err=%v", err)
	}
	if dec.FrameSeq() != 0 {
		t.Fatalf("FrameSeq mutated on failure: %d", dec.FrameSeq())
	}
	// Flip a byte inside inner col 7 payload and recompute outer CSB2 CRC32C.
	badInner := bytes.Clone(frame)
	badInner[len(badInner)-5] ^= 0x40
	binary.LittleEndian.PutUint32(badInner[len(badInner)-4:], storeio.PageChecksum(badInner[:len(badInner)-4]))
	if _, _, err := cw.AppendCSB2Batch(nil, dec, badInner, directCols(cols), []int16{formatBinary}, nil); err == nil {
		t.Fatal("accepted corrupt inner column")
	}
	if dec.FrameSeq() != 0 {
		t.Fatalf("FrameSeq mutated on corrupt inner column: %d", dec.FrameSeq())
	}
	if _, ok := dec.DictEntry(2, 0); ok {
		t.Fatal("dict col 2 leaked entry after corrupt inner col 7")
	}
	if _, ok := dec.DictEntry(3, 0); ok {
		t.Fatal("dict col 3 leaked entry after corrupt inner col 7")
	}
}

func TestCSB2RowErrorRollsBackFrame(t *testing.T) {
	spec, cols := csb2TestSpec()
	batch := makeCSB2TestBatch(8, 0)
	batch[0].Ints[7] = math.MaxInt16 + 1
	enc := colwire.NewStreamBatchEncoder(spec)
	dec := colwire.NewStreamBatchDecoder(spec)
	frame, err := enc.EncodeBatchInto(nil, batch)
	if err != nil {
		t.Fatal(err)
	}

	// All columns are prepared successfully. Only the last row fails to fit.
	var w CSB2DataRowWriter
	cols[0].typ = typeInt2
	formats := []int16{formatBinary}
	got, n, err := w.AppendCSB2Batch([]byte("prefix"), dec, frame, directCols(cols), formats, nil)
	if err == nil || n != 0 || string(got) != "prefix" || dec.FrameSeq() != 0 {
		t.Fatalf("failed frame returned %q, n=%d, err=%v, seq=%d", got, n, err, dec.FrameSeq())
	}
	if _, ok := dec.DictEntry(2, 0); ok {
		t.Fatal("row error left a dictionary entry behind")
	}

	cols[0].typ = typeInt8
	got, n, err = w.AppendCSB2Batch(got, dec, frame, directCols(cols), formats, nil)
	want := append([]byte("prefix"), encodeWithRowEncoder(t, cols, formats, batch, nil)...)
	if err != nil || n != 8 || dec.FrameSeq() != 1 || !bytes.Equal(got, want) {
		t.Fatalf("retry returned %d bytes, n=%d, err=%v, seq=%d", len(got), n, err, dec.FrameSeq())
	}
}

func TestCSB2ToPGWireZeroAllocs(t *testing.T) {
	spec, cols := csb2TestSpec()
	const rows = 4096
	batch := makeCSB2TestBatch(rows, 0)
	// Encode 125 identical frames (frame 0 primes dicts; frames 1..124 are steady-state 0-delta;
	// AllocsPerRun(100) runs 1 warmup + 100 timed iterations).
	frames := make([][]byte, 125)
	e := colwire.NewStreamBatchEncoder(spec)
	var err error
	for i := range frames {
		frames[i], err = e.EncodeBatchInto(nil, batch)
		if err != nil {
			t.Fatal(err)
		}
	}

	for _, fc := range []struct {
		name string
		code int16
	}{{"text", formatText}, {"binary", formatBinary}} {
		dec := colwire.NewStreamBatchDecoder(spec)
		var cw CSB2DataRowWriter
		dst := make([]byte, 0, rows*256)
		dcols := directCols(cols)
		fmts := []int16{fc.code}
		for i := range 20 {
			dst, _, err = cw.AppendCSB2Batch(dst[:0], dec, frames[i], dcols, fmts, nil)
			if err != nil {
				t.Fatal(fc.name, i, err)
			}
		}
		idx := 20
		allocs := testing.AllocsPerRun(100, func() {
			var err error
			dst, _, err = cw.AppendCSB2Batch(dst[:0], dec, frames[idx], dcols, fmts, nil)
			idx++
			if err != nil {
				t.Fatalf("%s frame %d: %v", fc.name, idx-1, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("CSB2ToPGWire %s: got %.2f allocs/run, want 0", fc.name, allocs)
		}
	}
}

func FuzzCSB2ToPGWire(f *testing.F) {
	spec, cols := csb2TestSpec()
	enc := colwire.NewStreamBatchEncoder(spec)
	frame, _ := enc.EncodeBatchInto(nil, makeCSB2TestBatch(8, 0))
	f.Add(frame, uint8(0))
	f.Add(frame, uint8(1))
	f.Fuzz(func(t *testing.T, data []byte, mode uint8) {
		dec := colwire.NewStreamBatchDecoder(spec)
		var cw CSB2DataRowWriter
		fmtCode := int16(formatText)
		if mode&1 != 0 {
			fmtCode = formatBinary
		}
		_, _, _ = cw.AppendCSB2Batch(nil, dec, data, directCols(cols), []int16{fmtCode}, nil)
	})
}

func BenchmarkCSB2ToPGWire(b *testing.B) {
	const rows = 4096
	spec, cols := csb2TestSpec()
	batch := makeCSB2TestBatch(rows, 0)

	// Pre-encode a ring of steady-state CSB2 frames (frame 0 warms dicts).
	const ring = 64
	enc := colwire.NewStreamBatchEncoder(spec)
	frames := make([][]byte, ring)
	var err error
	for i := range frames {
		frames[i], err = enc.EncodeBatchInto(nil, batch)
		if err != nil {
			b.Fatal(err)
		}
	}
	wireBPerRow := float64(len(frames[1])) / float64(rows)

	for _, fc := range []struct {
		name string
		code int16
	}{{"text", formatText}, {"binary", formatBinary}} {
		b.Run("CSB2Direct/"+fc.name, func(b *testing.B) {
			dec := colwire.NewStreamBatchDecoder(spec)
			var cw CSB2DataRowWriter
			dst := make([]byte, 0, rows*256)
			dst, _, err = cw.AppendCSB2Batch(dst[:0], dec, frames[0], directCols(cols), []int16{fc.code}, nil)
			if err != nil {
				b.Fatal(err)
			}
			pgBytes := len(dst)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				slot := i % ring
				if slot == 0 {
					dec.Reset()
				}
				dst, _, err = cw.AppendCSB2Batch(dst[:0], dec, frames[slot], directCols(cols), []int16{fc.code}, nil)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
			b.ReportMetric(wireBPerRow, "csb2B/row")
			b.ReportMetric(float64(pgBytes)/float64(rows), "pgB/row")
		})

		b.Run("RowEncoder/"+fc.name, func(b *testing.B) {
			var re pgwire.CellRowEncoder
			dst := make([]byte, 0, rows*256)
			loadCSB2(&re, cols, []int16{fc.code}, batch, nil)
			dst, _, _, err = re.AppendRange(dst[:0], 0, rows, 1<<30, 0)
			if err != nil {
				b.Fatal(err)
			}
			pgBytes := len(dst)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				dst, _, _, err = re.AppendRange(dst[:0], 0, rows, 1<<30, 0)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
			b.ReportMetric(float64(pgBytes)/float64(rows), "pgB/row")
		})
	}
}
