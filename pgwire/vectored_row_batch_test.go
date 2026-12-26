package pgwire

import (
	"bytes"
	"encoding/binary"
	"math"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/pginput"
)

// encodeStandardDataRowRef is a straightforward per-cell PG v3 DataRow
// reference encoder used for differential parity and throughput comparison.
func encodeStandardDataRowRef(dst []byte, cols []VectoredColumn, r int, colFormats []int16) []byte {
	numCols := len(cols)
	start := len(dst)
	dst = append(dst, msgDataRow, 0, 0, 0, 0)
	var cc [2]byte
	binary.BigEndian.PutUint16(cc[:], uint16(numCols))
	dst = append(dst, cc[:]...)
	for c := range numCols {
		col := &cols[c]
		if vectoredIsNull(col.Nulls, r) {
			dst = append(dst, 0xff, 0xff, 0xff, 0xff)
			continue
		}
		isBin := false
		if len(colFormats) == 1 {
			isBin = colFormats[0] == formatBinary
		} else if len(colFormats) == numCols {
			isBin = colFormats[c] == formatBinary
		}
		switch col.Kind {
		case VectoredInt64:
			if isBin {
				var b [12]byte
				binary.BigEndian.PutUint32(b[0:4], 8)
				binary.BigEndian.PutUint64(b[4:12], uint64(col.Ints[r]))
				dst = append(dst, b[:]...)
			} else {
				s := strconv.FormatInt(col.Ints[r], 10)
				var l [4]byte
				binary.BigEndian.PutUint32(l[:], uint32(len(s)))
				dst = append(dst, l[:]...)
				dst = append(dst, s...)
			}
		case VectoredFloat64:
			if isBin {
				var b [12]byte
				binary.BigEndian.PutUint32(b[0:4], 8)
				binary.BigEndian.PutUint64(b[4:12], math.Float64bits(col.Floats[r]))
				dst = append(dst, b[:]...)
			} else {
				val := pginput.AppendFloat8(nil, col.Floats[r])
				var l [4]byte
				binary.BigEndian.PutUint32(l[:], uint32(len(val)))
				dst = append(dst, l[:]...)
				dst = append(dst, val...)
			}
		case VectoredBool:
			if isBin {
				if col.Bools[r] {
					dst = append(dst, 0, 0, 0, 1, 1)
				} else {
					dst = append(dst, 0, 0, 0, 1, 0)
				}
			} else {
				if col.Bools[r] {
					dst = append(dst, 0, 0, 0, 1, 't')
				} else {
					dst = append(dst, 0, 0, 0, 1, 'f')
				}
			}
		case VectoredBytes:
			raw := col.Data[col.Offsets[r]:col.Offsets[r+1]]
			var l [4]byte
			binary.BigEndian.PutUint32(l[:], uint32(len(raw)))
			dst = append(dst, l[:]...)
			dst = append(dst, raw...)
		case VectoredDict:
			raw := col.Dict[col.Codes[r]]
			var l [4]byte
			binary.BigEndian.PutUint32(l[:], uint32(len(raw)))
			dst = append(dst, l[:]...)
			dst = append(dst, raw...)
		}
	}
	binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(len(dst)-start-1))
	return dst
}

func makeVectoredFixture(rows int) []VectoredColumn {
	nullWords := (rows + 63) / 64
	ints := make([]int64, rows)
	floats := make([]float64, rows)
	bools := make([]bool, rows)
	codes := make([]uint32, rows)
	dict := [][]byte{[]byte("us-east-1"), []byte("eu-west-1"), []byte("ap-south-1"), []byte(""), []byte("edge_value_0123456789")}
	var data []byte
	offsets := make([]uint32, rows+1)
	nulls := make([]uint64, nullWords)
	nullF := make([]uint64, nullWords)
	for r := range rows {
		switch r {
		case 0:
			ints[r] = math.MinInt64
			floats[r] = math.Copysign(0, -1)
		case 1:
			ints[r] = math.MaxInt64
			floats[r] = math.NaN()
		case 2:
			ints[r] = 0
			floats[r] = math.Inf(1)
		case 3:
			ints[r] = -42
			floats[r] = math.Inf(-1)
		case 4:
			ints[r] = 9
			floats[r] = 1e-6
		case 5:
			ints[r] = 99
			floats[r] = 1e16
		default:
			ints[r] = int64(r*17 - 500)
			floats[r] = float64(r%1000) * 0.25
		}
		bools[r] = r&1 == 0
		codes[r] = uint32(r % len(dict))
		if r%9 == 0 {
			nulls[r>>6] |= uint64(1) << (uint(r) & 63)
		}
		if r%13 == 0 {
			nullF[r>>6] |= uint64(1) << (uint(r) & 63)
		}
		if r%5 == 0 {
			// Empty string.
			offsets[r+1] = uint32(len(data))
		} else {
			data = append(data, "payload_"...)
			data = strconv.AppendInt(data, int64(r%100), 10)
			offsets[r+1] = uint32(len(data))
		}
	}
	return []VectoredColumn{
		{Kind: VectoredInt64, Ints: ints},
		{Kind: VectoredFloat64, Floats: floats, Nulls: nullF},
		{Kind: VectoredBool, Bools: bools},
		{Kind: VectoredDict, Codes: codes, Dict: dict, Nulls: nulls},
		{Kind: VectoredBytes, Data: data, Offsets: offsets},
		{Kind: VectoredInt64, Ints: ints, Nulls: nulls},
	}
}

func TestVectoredRowBatchParityAndFailClosed(t *testing.T) {
	// 4096 rows spans multiple 128 KiB PG v3 wire frames.
	const rows = 4096
	cols := makeVectoredFixture(rows)
	enc := NewVectoredRowBatchEncoder()

	formatSets := []struct {
		name  string
		codes []int16
	}{
		{"AllText", []int16{formatText}},
		{"AllBinary", []int16{formatBinary}},
		{"MixedPerCol", []int16{formatBinary, formatText, formatBinary, formatText, formatText, formatBinary}},
	}
	for _, tc := range formatSets {
		t.Run(tc.name, func(t *testing.T) {
			enc.Reset()
			var got bytes.Buffer
			if err := enc.EncodeBatchFormats(cols, rows, tc.codes, func(wire []byte) error {
				got.Write(wire)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if enc.RowsEmitted() != rows || enc.FramesFlushed() < 2 {
				t.Fatalf("rows=%d frames=%d, want %d and >=2 frames", enc.RowsEmitted(), enc.FramesFlushed(), rows)
			}
			var want []byte
			for r := range rows {
				want = encodeStandardDataRowRef(want, cols, r, tc.codes)
			}
			if !bytes.Equal(got.Bytes(), want) {
				t.Fatalf("%s byte mismatch: got %d B, want %d B", tc.name, got.Len(), len(want))
			}
		})
	}

	// Fail-closed validation checks.
	nop := func([]byte) error { return nil }
	if err := enc.EncodeBatch(nil, 1, false, nop); err != ErrVectoredBatchInvalid {
		t.Fatalf("nil cols: %v", err)
	}
	if err := enc.EncodeBatchFormats(cols, 1, []int16{0, 1}, nop); err != ErrVectoredBatchInvalid {
		t.Fatalf("bad format len: %v", err)
	}
	if err := enc.EncodeBatchFormats(cols, 1, []int16{2}, nop); err != ErrVectoredBatchInvalid {
		t.Fatalf("bad format code: %v", err)
	}
	badDict := []VectoredColumn{{Kind: VectoredDict, Codes: []uint32{5}, Dict: [][]byte{[]byte("a")}}}
	if err := enc.EncodeBatch(badDict, 1, false, nop); err != ErrVectoredBatchInvalid {
		t.Fatalf("bad dict code: %v", err)
	}
	badOff := []VectoredColumn{{Kind: VectoredBytes, Data: []byte("ab"), Offsets: []uint32{0, 5}}}
	if err := enc.EncodeBatch(badOff, 1, false, nop); err != ErrVectoredBatchInvalid {
		t.Fatalf("bad bytes offset: %v", err)
	}
}

func TestVectoredRowBatchWarmZeroAllocs(t *testing.T) {
	const rows = 4096
	cols := makeVectoredFixture(rows)
	enc := NewVectoredRowBatchEncoder()
	nop := func([]byte) error { return nil }
	for _, isBin := range []bool{false, true} {
		name := "Text"
		if isBin {
			name = "Binary"
		}
		allocs := testing.AllocsPerRun(50, func() {
			enc.Reset()
			if err := enc.EncodeBatch(cols, rows, isBin, nop); err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("%s warm allocs=%v, want 0", name, allocs)
		}
	}
}

func BenchmarkVectoredRowBatch65536x6(b *testing.B) {
	const rows = 65536
	cols := makeVectoredFixture(rows)
	enc := NewVectoredRowBatchEncoder()
	nop := func([]byte) error { return nil }

	var textBytes, binBytes int64
	_ = enc.EncodeBatch(cols, rows, false, func(w []byte) error { textBytes += int64(len(w)); return nil })
	enc.Reset()
	_ = enc.EncodeBatch(cols, rows, true, func(w []byte) error { binBytes += int64(len(w)); return nil })

	b.Run("RefPerCell/Text", func(b *testing.B) {
		buf := make([]byte, 0, int(textBytes)+1024)
		b.SetBytes(textBytes)
		b.ReportAllocs()
		for b.Loop() {
			buf = buf[:0]
			for r := range rows {
				buf = encodeStandardDataRowRef(buf, cols, r, []int16{formatText})
			}
		}
		b.ReportMetric(float64(rows*b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	b.Run("Vectored/Text", func(b *testing.B) {
		b.SetBytes(textBytes)
		b.ReportAllocs()
		for b.Loop() {
			enc.Reset()
			if err := enc.EncodeBatch(cols, rows, false, nop); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(rows*b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	b.Run("RefPerCell/Binary", func(b *testing.B) {
		buf := make([]byte, 0, int(binBytes)+1024)
		b.SetBytes(binBytes)
		b.ReportAllocs()
		for b.Loop() {
			buf = buf[:0]
			for r := range rows {
				buf = encodeStandardDataRowRef(buf, cols, r, []int16{formatBinary})
			}
		}
		b.ReportMetric(float64(rows*b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	b.Run("Vectored/Binary", func(b *testing.B) {
		b.SetBytes(binBytes)
		b.ReportAllocs()
		for b.Loop() {
			enc.Reset()
			if err := enc.EncodeBatch(cols, rows, true, nop); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(rows*b.N)/b.Elapsed().Seconds(), "rows/s")
	})
}
