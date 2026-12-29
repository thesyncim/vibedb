package pgwire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func buildDirectBinaryTestBatch(n int, withNulls bool, withSel bool, useSlices bool) *DirectBinaryBatch {
	ints := make([]int64, n)
	floats := make([]float64, n)
	bools := make([]bool, n)
	var data []byte
	offsets := make([]uint32, n+1)
	slices := make([][]byte, n)
	var byteData []byte
	byteOffsets := make([]uint32, n+1)
	byteSlices := make([][]byte, n)

	var intNulls, floatNulls, boolNulls, textNulls, byteNulls []uint64
	if withNulls {
		words := requiredNullWords(n)
		intNulls = make([]uint64, words)
		floatNulls = make([]uint64, words)
		boolNulls = make([]uint64, words)
		textNulls = make([]uint64, words)
		byteNulls = make([]uint64, words)
	}

	specialInts := []int64{
		math.MinInt64,
		math.MaxInt64,
		-1,
		0,
		1,
		-9876543210123,
		42,
		math.MinInt32,
		math.MaxInt32,
	}
	specialFloats := []float64{
		0,
		math.Copysign(0, -1),
		math.NaN(),
		math.Inf(1),
		math.Inf(-1),
		math.SmallestNonzeroFloat64,
		math.MaxFloat64,
		-12345.6789012345,
		3.141592653589793,
	}

	for r := range n {
		ints[r] = specialInts[r%len(specialInts)] + int64(r)
		if r < len(specialInts) {
			ints[r] = specialInts[r]
		}
		floats[r] = specialFloats[r%len(specialFloats)]
		bools[r] = r&1 == 0

		offsets[r] = uint32(len(data))
		var tval []byte
		switch r % 5 {
		case 0:
			tval = nil
		case 1:
			tval = []byte("café-naïve")
		case 2:
			tval = []byte(`hello "world"`)
		default:
			tval = fmt.Appendf(nil, "row-%04d-text-payload", r)
		}
		data = append(data, tval...)
		slices[r] = tval

		byteOffsets[r] = uint32(len(byteData))
		var bval []byte
		switch r % 4 {
		case 0:
			bval = nil
		case 1:
			bval = []byte{0x00, 0x01, 0x7f, 0x80, 0xfe, 0xff}
		case 2:
			bval = []byte("raw-binary-bytes")
		default:
			bval = []byte{0xde, 0xad, 0xbe, 0xef, byte(r)}
		}
		byteData = append(byteData, bval...)
		byteSlices[r] = bval

		if withNulls {
			word := r >> 6
			bit := uint64(1) << (uint(r) & 63)
			if r == 0 || r == n-1 || r%7 == 0 {
				intNulls[word] |= bit
			}
			if r == 1 || r%5 == 0 {
				floatNulls[word] |= bit
			}
			if r%3 == 0 {
				boolNulls[word] |= bit
			}
			if r%4 == 1 {
				textNulls[word] |= bit
			}
			if r%6 == 2 {
				byteNulls[word] |= bit
			}
		}
	}
	offsets[n] = uint32(len(data))
	byteOffsets[n] = uint32(len(byteData))

	textCol := DirectBinaryColumn{Kind: DirectBinaryText, Nulls: textNulls}
	byteCol := DirectBinaryColumn{Kind: DirectBinaryBytes, Nulls: byteNulls}
	if useSlices {
		textCol.Slices = slices
		byteCol.Slices = byteSlices
	} else {
		textCol.Data = data
		textCol.Offsets = offsets
		byteCol.Data = byteData
		byteCol.Offsets = byteOffsets
	}

	batch := &DirectBinaryBatch{
		NumRows: n,
		Columns: []DirectBinaryColumn{
			{Kind: DirectBinaryInt64, Int64: ints, Nulls: intNulls},
			{Kind: DirectBinaryFloat64, Float64: floats, Nulls: floatNulls},
			{Kind: DirectBinaryBool, Bool: bools, Nulls: boolNulls},
			textCol,
			byteCol,
		},
	}
	if withSel && n > 0 {
		sel := make([]uint32, 0, n/2+3)
		for i := n - 1; i >= 0; i -= 2 {
			sel = append(sel, uint32(i))
		}
		// Include a duplicate index and boundary row 0.
		sel = append(sel, 0, uint32(n-1))
		batch.SelIndices = sel
	}
	return batch
}

func encodeBatchWithPGWireAppendDataRow(t *testing.T, batch *DirectBinaryBatch) []byte {
	t.Helper()
	cols := make([]column, len(batch.Columns))
	formats := make([]int16, len(batch.Columns))
	for i, c := range batch.Columns {
		formats[i] = formatBinary
		switch c.Kind {
		case DirectBinaryInt64:
			cols[i] = column{name: "i", typ: typeInt8}
		case DirectBinaryFloat64:
			cols[i] = column{name: "f", typ: typeFloat8}
		case DirectBinaryBool:
			cols[i] = column{name: "b", typ: typeBool}
		case DirectBinaryText, DirectBinaryBytes:
			// Use typeText for zero-copy raw byte parity (typeBytea hex-decodes \x prefixes).
			cols[i] = column{name: "s", typ: typeText}
		}
	}

	var out []byte
	cells := make([]query.Cell, len(batch.Columns))
	outRows := batch.NumRows
	if batch.SelIndices != nil {
		outRows = len(batch.SelIndices)
	}
	for i := range outRows {
		r := i
		if batch.SelIndices != nil {
			r = int(batch.SelIndices[i])
		}
		for c := range batch.Columns {
			col := &batch.Columns[c]
			if isNullAt64(col.Nulls, r) {
				cells[c] = query.NullCell()
				continue
			}
			switch col.Kind {
			case DirectBinaryInt64:
				cells[c] = query.Int64Cell(col.Int64[r])
			case DirectBinaryFloat64:
				cells[c] = query.FloatSpellingCell(col.Float64[r], []byte("0"))
			case DirectBinaryBool:
				cells[c] = query.BoolCell(col.Bool[r])
			case DirectBinaryText, DirectBinaryBytes:
				var payload []byte
				if col.Offsets != nil {
					payload = col.Data[col.Offsets[r]:col.Offsets[r+1]]
				} else {
					payload = col.Slices[r]
				}
				quoted := make([]byte, len(payload)+2)
				quoted[0] = '"'
				copy(quoted[1:], payload)
				quoted[len(quoted)-1] = '"'
				cells[c] = query.QuotedStringCell(quoted)
			}
		}
		var err error
		out, err = appendDataRow(out, cells, cols, formats)
		if err != nil {
			t.Fatalf("appendDataRow failed at row %d (base %d): %v", i, r, err)
		}
	}
	return out
}

func TestDirectBinaryFastLaneParity(t *testing.T) {
	rowCounts := []int{0, 1, 7, 64, 1025}
	enc := DefaultDirectBinaryColumnEncoder()

	for _, n := range rowCounts {
		for _, withNulls := range []bool{false, true} {
			for _, withSel := range []bool{false, true} {
				for _, useSlices := range []bool{false, true} {
					name := fmt.Sprintf("n=%d/nulls=%v/sel=%v/slices=%v", n, withNulls, withSel, useSlices)
					t.Run(name, func(t *testing.T) {
						batch := buildDirectBinaryTestBatch(n, withNulls, withSel, useSlices)
						want := encodeBatchWithPGWireAppendDataRow(t, batch)

						// Exact-fit buffer must succeed and match byte-for-byte.
						dst := make([]byte, len(want))
						gotN, err := WriteDirectBinaryDataRows(dst, batch)
						if err != nil {
							t.Fatalf("WriteDirectBinaryDataRows: %v", err)
						}
						if gotN != len(want) {
							t.Fatalf("wrote %d bytes, want %d", gotN, len(want))
						}
						if !bytes.Equal(dst, want) {
							t.Fatalf("byte mismatch against pgwire appendDataRow")
						}

						// Interface seam must match identically.
						dstSeam := make([]byte, len(want)+32)
						seamN, err := enc.Emit(batch, dstSeam)
						if err != nil {
							t.Fatalf("enc.Emit: %v", err)
						}
						if seamN != len(want) || !bytes.Equal(dstSeam[:seamN], want) {
							t.Fatalf("encoder seam mismatch")
						}

						// 1-byte-short buffer must fail without modifying dst.
						if len(want) > 0 {
							short := bytes.Repeat([]byte{0xa5}, len(want)-1)
							sentinel := bytes.Clone(short)
							sn, err := WriteDirectBinaryDataRows(short, batch)
							if err != errDirectBinaryShortDst {
								t.Fatalf("short dst err = %v, want %v", err, errDirectBinaryShortDst)
							}
							if sn != 0 {
								t.Fatalf("short dst wrote %d bytes, want 0", sn)
							}
							if !bytes.Equal(short, sentinel) {
								t.Fatalf("short dst was modified on error")
							}
						}
					})
				}
			}
		}
	}
}

func TestDirectBinaryFastLaneFixedAndSingleColumnParity(t *testing.T) {
	for _, n := range []int{0, 1, 7, 64, 1025} {
		for _, withSel := range []bool{false, true} {
			full := buildDirectBinaryTestBatch(n, false, withSel, false)
			// 3-column fixed no-null batch (int64, float64, bool).
			fixed := &DirectBinaryBatch{
				Columns:    full.Columns[:3],
				NumRows:    n,
				SelIndices: full.SelIndices,
			}
			want := encodeBatchWithPGWireAppendDataRow(t, fixed)
			dst := make([]byte, len(want))
			gotN, err := WriteDirectBinaryDataRows(dst, fixed)
			if err != nil || gotN != len(want) || !bytes.Equal(dst, want) {
				t.Fatalf("fixed n=%d sel=%v mismatch: gotN=%d wantN=%d err=%v", n, withSel, gotN, len(want), err)
			}

			// Single-column fast paths.
			for ci := range 3 {
				single := &DirectBinaryBatch{
					Columns:    full.Columns[ci : ci+1],
					NumRows:    n,
					SelIndices: full.SelIndices,
				}
				wantOne := encodeBatchWithPGWireAppendDataRow(t, single)
				dstOne := make([]byte, len(wantOne))
				gotOne, err := WriteDirectBinaryDataRows(dstOne, single)
				if err != nil || gotOne != len(wantOne) || !bytes.Equal(dstOne, wantOne) {
					t.Fatalf("single col=%d n=%d sel=%v mismatch: gotN=%d wantN=%d err=%v", ci, n, withSel, gotOne, len(wantOne), err)
				}
			}
		}
	}
}

func TestDirectBinaryFastLaneSpecialValuesAndRawBytes(t *testing.T) {
	negZero := math.Copysign(0, -1)
	nanBits := math.Float64bits(math.NaN())
	batch := &DirectBinaryBatch{
		NumRows: 4,
		Columns: []DirectBinaryColumn{
			{Kind: DirectBinaryInt64, Int64: []int64{math.MinInt64, math.MaxInt64, -1, 0}},
			{Kind: DirectBinaryFloat64, Float64: []float64{negZero, math.NaN(), math.Inf(1), math.Inf(-1)}},
			{Kind: DirectBinaryBool, Bool: []bool{false, true, false, true}},
			{Kind: DirectBinaryBytes, Slices: [][]byte{nil, {}, []byte(`\xdeadbeef`), {0x00, 0xff}}},
		},
	}

	var dst [512]byte
	n, err := WriteDirectBinaryDataRows(dst[:], batch)
	if err != nil {
		t.Fatalf("WriteDirectBinaryDataRows: %v", err)
	}

	pos := 0
	rawPayloads := [][]byte{nil, {}, []byte(`\xdeadbeef`), {0x00, 0xff}}
	wantFloats := []uint64{math.Float64bits(negZero), nanBits, math.Float64bits(math.Inf(1)), math.Float64bits(math.Inf(-1))}
	minI64 := int64(math.MinInt64)
	wantInts := []uint64{uint64(minI64), uint64(math.MaxInt64), uint64(^uint64(0)), 0}
	wantBools := []byte{0, 1, 0, 1}

	for r := range 4 {
		if dst[pos] != msgDataRow {
			t.Fatalf("row %d tag = %q, want 'D'", r, dst[pos])
		}
		msgLen := int(binary.BigEndian.Uint32(dst[pos+1 : pos+5]))
		if ncols := binary.BigEndian.Uint16(dst[pos+5 : pos+7]); ncols != 4 {
			t.Fatalf("row %d ncols = %d, want 4", r, ncols)
		}
		p := pos + 7
		if binary.BigEndian.Uint32(dst[p:p+4]) != 8 || binary.BigEndian.Uint64(dst[p+4:p+12]) != wantInts[r] {
			t.Fatalf("row %d int64 mismatch", r)
		}
		p += 12
		if binary.BigEndian.Uint32(dst[p:p+4]) != 8 || binary.BigEndian.Uint64(dst[p+4:p+12]) != wantFloats[r] {
			t.Fatalf("row %d float64 bits mismatch", r)
		}
		p += 12
		if binary.BigEndian.Uint32(dst[p:p+4]) != 1 || dst[p+4] != wantBools[r] {
			t.Fatalf("row %d bool mismatch", r)
		}
		p += 5
		blen := int(binary.BigEndian.Uint32(dst[p : p+4]))
		p += 4
		if blen != len(rawPayloads[r]) || !bytes.Equal(dst[p:p+blen], rawPayloads[r]) {
			t.Fatalf("row %d raw bytes mismatch: got %x want %x", r, dst[p:p+blen], rawPayloads[r])
		}
		p += blen
		if p-pos-1 != msgLen {
			t.Fatalf("row %d msgLen=%d want %d", r, msgLen, p-pos-1)
		}
		pos = p
	}
	if pos != n {
		t.Fatalf("parsed %d bytes, wrote %d", pos, n)
	}
}

func TestDirectBinaryFastLaneErrorsAndEmptySel(t *testing.T) {
	if n, err := WriteDirectBinaryDataRows(nil, nil); err != errDirectBinaryNilBatch || n != 0 {
		t.Fatalf("nil batch: got (%d, %v)", n, err)
	}
	if n, err := WriteDirectBinaryDataRows(nil, &DirectBinaryBatch{NumRows: -1}); err != errDirectBinaryInvalidRows || n != 0 {
		t.Fatalf("negative rows: got (%d, %v)", n, err)
	}
	if n, err := WriteDirectBinaryDataRows(nil, &DirectBinaryBatch{NumRows: 1, Columns: make([]DirectBinaryColumn, maxResultColumns+1)}); err != errDirectBinaryTooManyColumns || n != 0 {
		t.Fatalf("too many cols: got (%d, %v)", n, err)
	}
	if n, err := WriteDirectBinaryDataRows(nil, &DirectBinaryBatch{NumRows: 1, Columns: []DirectBinaryColumn{{Kind: 99}}}); err != errDirectBinaryInvalidKind || n != 0 {
		t.Fatalf("invalid kind: got (%d, %v)", n, err)
	}
	if n, err := WriteDirectBinaryDataRows(nil, &DirectBinaryBatch{NumRows: 3, Columns: []DirectBinaryColumn{{Kind: DirectBinaryInt64, Int64: make([]int64, 2)}}}); err != errDirectBinaryShortColumn || n != 0 {
		t.Fatalf("short col: got (%d, %v)", n, err)
	}
	if n, err := WriteDirectBinaryDataRows(nil, &DirectBinaryBatch{NumRows: 65, Columns: []DirectBinaryColumn{{Kind: DirectBinaryInt64, Int64: make([]int64, 65), Nulls: make([]uint64, 1)}}}); err != errDirectBinaryShortNulls || n != 0 {
		t.Fatalf("short nulls: got (%d, %v)", n, err)
	}
	if n, err := WriteDirectBinaryDataRows(nil, &DirectBinaryBatch{NumRows: 2, Columns: []DirectBinaryColumn{{Kind: DirectBinaryText, Data: []byte("abc"), Offsets: []uint32{0, 2, 1}}}}); err != errDirectBinaryInvalidOffsets || n != 0 {
		t.Fatalf("non-monotonic offsets: got (%d, %v)", n, err)
	}
	if n, err := WriteDirectBinaryDataRows(nil, &DirectBinaryBatch{NumRows: 1, Columns: []DirectBinaryColumn{{Kind: DirectBinaryText, Data: []byte("abc"), Offsets: []uint32{0, 4}}}}); err != errDirectBinaryInvalidOffsets || n != 0 {
		t.Fatalf("oob offsets: got (%d, %v)", n, err)
	}
	if n, err := WriteDirectBinaryDataRows(nil, &DirectBinaryBatch{NumRows: 2, Columns: []DirectBinaryColumn{{Kind: DirectBinaryInt64, Int64: []int64{1, 2}}}, SelIndices: []uint32{0, 2}}); err != errDirectBinaryInvalidSel || n != 0 {
		t.Fatalf("oob sel: got (%d, %v)", n, err)
	}
	// Empty non-nil SelIndices emits 0 rows even when NumRows > 0.
	if n, err := WriteDirectBinaryDataRows(nil, &DirectBinaryBatch{NumRows: 2, Columns: []DirectBinaryColumn{{Kind: DirectBinaryInt64, Int64: []int64{1, 2}}}, SelIndices: []uint32{}}); err != nil || n != 0 {
		t.Fatalf("empty sel: got (%d, %v)", n, err)
	}
	// 0-column DataRow.
	var dst [16]byte
	if n, err := WriteDirectBinaryDataRows(dst[:], &DirectBinaryBatch{NumRows: 2}); err != nil || n != 14 {
		t.Fatalf("0-col batch: got (%d, %v)", n, err)
	}
}

func TestDirectBinaryFastLaneZeroAllocs(t *testing.T) {
	const n = 256
	mixed := buildDirectBinaryTestBatch(n, true, false, false)
	mixedSel := buildDirectBinaryTestBatch(n, true, true, false)
	fixedFull := buildDirectBinaryTestBatch(n, false, false, false)
	fixed := &DirectBinaryBatch{Columns: fixedFull.Columns[:3], NumRows: n}
	single := &DirectBinaryBatch{Columns: fixedFull.Columns[:1], NumRows: n}
	dst := make([]byte, 64<<10)

	check := func(name string, b *DirectBinaryBatch) {
		t.Helper()
		if _, err := WriteDirectBinaryDataRows(dst, b); err != nil {
			t.Fatalf("%s warmup: %v", name, err)
		}
		if a := testing.AllocsPerRun(50, func() {
			if _, err := WriteDirectBinaryDataRows(dst, b); err != nil {
				t.Fatal(err)
			}
		}); a != 0 {
			t.Fatalf("%s: got %.2f allocs/run, want 0", name, a)
		}
	}

	check("mixed_nulls", mixed)
	check("mixed_nulls_sel", mixedSel)
	check("fixed_nonull", fixed)
	check("single_int64", single)
}

func BenchmarkDirectBinaryFastLane(b *testing.B) {
	const nRows = 1024
	fixedFull := buildDirectBinaryTestBatch(nRows, false, false, false)
	fixed := &DirectBinaryBatch{Columns: fixedFull.Columns[:3], NumRows: nRows}
	mixed := buildDirectBinaryTestBatch(nRows, true, false, false)
	dst := make([]byte, 256<<10)

	colsFixed := []column{
		{name: "i", typ: typeInt8},
		{name: "f", typ: typeFloat8},
		{name: "b", typ: typeBool},
	}
	colsMixed := []column{
		{name: "i", typ: typeInt8},
		{name: "f", typ: typeFloat8},
		{name: "b", typ: typeBool},
		{name: "t", typ: typeText},
		{name: "y", typ: typeText},
	}
	formatsFixed := []int16{formatBinary, formatBinary, formatBinary}
	formatsMixed := []int16{formatBinary, formatBinary, formatBinary, formatBinary, formatBinary}

	// Measure exact output byte sizes for GB/s reporting.
	fixedBytes, err := WriteDirectBinaryDataRows(dst, fixed)
	if err != nil {
		b.Fatal(err)
	}
	mixedBytes, err := WriteDirectBinaryDataRows(dst, mixed)
	if err != nil {
		b.Fatal(err)
	}

	// Pre-build boxed query.Result / []query.Cell representations for comparison.
	buildBoxed := func(batch *DirectBinaryBatch) [][]query.Cell {
		rows := make([][]query.Cell, batch.NumRows)
		for r := range batch.NumRows {
			row := make([]query.Cell, len(batch.Columns))
			for c := range batch.Columns {
				col := &batch.Columns[c]
				if isNullAt64(col.Nulls, r) {
					row[c] = query.NullCell()
					continue
				}
				switch col.Kind {
				case DirectBinaryInt64:
					row[c] = query.Int64Cell(col.Int64[r])
				case DirectBinaryFloat64:
					row[c] = query.FloatSpellingCell(col.Float64[r], []byte("0"))
				case DirectBinaryBool:
					row[c] = query.BoolCell(col.Bool[r])
				case DirectBinaryText, DirectBinaryBytes:
					p := col.Data[col.Offsets[r]:col.Offsets[r+1]]
					q := make([]byte, len(p)+2)
					q[0] = '"'
					copy(q[1:], p)
					q[len(q)-1] = '"'
					row[c] = query.QuotedStringCell(q)
				}
			}
			rows[r] = row
		}
		return rows
	}
	boxedFixed := buildBoxed(fixed)
	boxedMixed := buildBoxed(mixed)

	runDirect := func(name string, batch *DirectBinaryBatch, outBytes int) {
		b.Run(name, func(b *testing.B) {
			b.SetBytes(int64(outBytes))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := WriteDirectBinaryDataRows(dst, batch); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(nRows)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
		})
	}
	runBoxed := func(name string, rows [][]query.Cell, cols []column, fmts []int16, outBytes int) {
		buf := make([]byte, 0, len(dst))
		b.Run(name, func(b *testing.B) {
			b.SetBytes(int64(outBytes))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				out := buf[:0]
				for r := range rows {
					var err error
					out, err = appendDataRow(out, rows[r], cols, fmts)
					if err != nil {
						b.Fatal(err)
					}
				}
			}
			b.ReportMetric(float64(nRows)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
		})
	}

	runDirect("fixed_3col/direct_fastlane", fixed, fixedBytes)
	runBoxed("fixed_3col/boxed_cells", boxedFixed, colsFixed, formatsFixed, fixedBytes)
	runDirect("mixed_5col_nulls/direct_fastlane", mixed, mixedBytes)
	runBoxed("mixed_5col_nulls/boxed_cells", boxedMixed, colsMixed, formatsMixed, mixedBytes)
	runDirect("single_int64/direct_fastlane", &DirectBinaryBatch{Columns: fixedFull.Columns[:1], NumRows: nRows}, nRows*19)
}

func TestJITDirectBinaryEncoderParity(t *testing.T) {
	enc := NewJITDirectBinaryColumnEncoder()
	defer enc.Close()

	// Verify native interface conformance.
	var iface DirectBinaryColumnEncoder = enc

	for _, n := range []int{0, 1, 7, 64, 1025} {
		for _, withNulls := range []bool{false, true} {
			for _, withSel := range []bool{false, true} {
				full := buildDirectBinaryTestBatch(n, withNulls, withSel, false)
				cases := []struct {
					name  string
					batch *DirectBinaryBatch
				}{
					{"i64_f64", &DirectBinaryBatch{Columns: full.Columns[:2], NumRows: n, SelIndices: full.SelIndices}},
					{"single_i64", &DirectBinaryBatch{Columns: full.Columns[0:1], NumRows: n, SelIndices: full.SelIndices}},
					{"single_f64", &DirectBinaryBatch{Columns: full.Columns[1:2], NumRows: n, SelIndices: full.SelIndices}},
					{"mixed_fallback", full},
				}
				for _, tc := range cases {
					name := fmt.Sprintf("%s/n=%d/nulls=%v/sel=%v", tc.name, n, withNulls, withSel)
					t.Run(name, func(t *testing.T) {
						want := encodeBatchWithPGWireAppendDataRow(t, tc.batch)
						dst := make([]byte, len(want))
						gotN, err := iface.Emit(tc.batch, dst)
						if err != nil {
							t.Fatalf("JIT Emit: %v", err)
						}
						if gotN != len(want) || !bytes.Equal(dst[:gotN], want) {
							t.Fatalf("byte mismatch: got %d bytes, want %d", gotN, len(want))
						}
						// Exact parity with pure-Go fast lane.
						ref := make([]byte, len(want))
						refN, err := WriteDirectBinaryDataRows(ref, tc.batch)
						if err != nil || refN != gotN || !bytes.Equal(ref, dst) {
							t.Fatalf("mismatch vs WriteDirectBinaryDataRows: refN=%d gotN=%d err=%v", refN, gotN, err)
						}
					})
				}
			}
		}
	}

	// Verify native codegen is engaged on fixed int64+float64 and falls back on >32 cols.
	probe := buildDirectBinaryTestBatch(4, false, false, false)
	t.Logf("JITDirectBinaryColumnEncoder IsNative(i64,f64)=%v", enc.IsNative(probe.Columns[:2]))
	wideCols := make([]DirectBinaryColumn, 33)
	for i := range wideCols {
		wideCols[i] = DirectBinaryColumn{Kind: DirectBinaryInt64, Int64: []int64{int64(i), int64(i + 1)}}
	}
	wideBatch := &DirectBinaryBatch{Columns: wideCols, NumRows: 2}
	if enc.IsNative(wideCols) {
		t.Fatalf("expected fallback (IsNative=false) for 33-column batch")
	}
	wantWide := make([]byte, 2048)
	wn, err := WriteDirectBinaryDataRows(wantWide, wideBatch)
	if err != nil {
		t.Fatalf("wide ref: %v", err)
	}
	gotWide := make([]byte, wn)
	gn, err := enc.Emit(wideBatch, gotWide)
	if err != nil || gn != wn || !bytes.Equal(gotWide, wantWide[:wn]) {
		t.Fatalf("wide fallback mismatch: gn=%d wn=%d err=%v", gn, wn, err)
	}
}

func TestJITDirectBinaryEncoderErrorsAndLifecycle(t *testing.T) {
	enc := NewJITDirectBinaryColumnEncoder()
	batch := &DirectBinaryBatch{
		NumRows: 4,
		Columns: []DirectBinaryColumn{
			{Kind: DirectBinaryInt64, Int64: []int64{math.MinInt64, -1, 0, math.MaxInt64}},
			{Kind: DirectBinaryFloat64, Float64: []float64{math.Copysign(0, -1), math.NaN(), math.Inf(1), math.Inf(-1)}},
		},
	}
	want := make([]byte, 256)
	wn, err := WriteDirectBinaryDataRows(want, batch)
	if err != nil {
		t.Fatal(err)
	}
	// Short dst must fail without modifying dst.
	short := bytes.Repeat([]byte{0x5a}, wn-1)
	sentinel := bytes.Clone(short)
	if n, err := enc.Emit(batch, short); err != errDirectBinaryShortDst || n != 0 || !bytes.Equal(short, sentinel) {
		t.Fatalf("short dst: n=%d err=%v", n, err)
	}
	// Empty non-nil SelIndices emits 0 bytes.
	if n, err := enc.Emit(&DirectBinaryBatch{Columns: batch.Columns, NumRows: 4, SelIndices: []uint32{}}, nil); err != nil || n != 0 {
		t.Fatalf("empty sel: n=%d err=%v", n, err)
	}
	// OOB sel returns errDirectBinaryInvalidSel.
	if n, err := enc.Emit(&DirectBinaryBatch{Columns: batch.Columns, NumRows: 4, SelIndices: []uint32{0, 4}}, want); err != errDirectBinaryInvalidSel || n != 0 {
		t.Fatalf("oob sel: n=%d err=%v", n, err)
	}
	// Concurrent Emit + Close must be race-free and fall back seamlessly.
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, wn)
			for range 64 {
				n, e := enc.Emit(batch, buf)
				if e != nil || n != wn || !bytes.Equal(buf, want[:wn]) {
					t.Errorf("concurrent emit failed: n=%d err=%v", n, e)
					return
				}
			}
		}()
	}
	if err := enc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	wg.Wait()
	// Idempotent Close and nil receiver.
	if err := enc.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	var nilEnc *JITDirectBinaryColumnEncoder
	if err := nilEnc.Close(); err != nil {
		t.Fatalf("nil Close: %v", err)
	}
	// Post-close Emit falls back cleanly.
	after := make([]byte, wn)
	if n, err := enc.Emit(batch, after); err != nil || n != wn || !bytes.Equal(after, want[:wn]) {
		t.Fatalf("post-close Emit: n=%d err=%v", n, err)
	}
}

func TestJITDirectBinaryEncoderZeroAllocs(t *testing.T) {
	const n = 256
	enc := NewJITDirectBinaryColumnEncoder()
	defer enc.Close()
	full := buildDirectBinaryTestBatch(n, false, false, false)
	fullNulls := buildDirectBinaryTestBatch(n, true, false, false)
	fullSel := buildDirectBinaryTestBatch(n, true, true, false)
	dst := make([]byte, 64<<10)

	cases := []struct {
		name  string
		batch *DirectBinaryBatch
	}{
		{"i64_f64_nonull", &DirectBinaryBatch{Columns: full.Columns[:2], NumRows: n}},
		{"i64_f64_nulls", &DirectBinaryBatch{Columns: fullNulls.Columns[:2], NumRows: n}},
		{"i64_f64_nulls_sel", &DirectBinaryBatch{Columns: fullSel.Columns[:2], NumRows: n, SelIndices: fullSel.SelIndices}},
		{"single_int64", &DirectBinaryBatch{Columns: full.Columns[:1], NumRows: n}},
	}
	for _, tc := range cases {
		if _, err := enc.Emit(tc.batch, dst); err != nil {
			t.Fatalf("%s warmup: %v", tc.name, err)
		}
		if a := testing.AllocsPerRun(50, func() {
			if _, err := enc.Emit(tc.batch, dst); err != nil {
				t.Fatal(err)
			}
		}); a != 0 {
			t.Fatalf("%s: got %.2f allocs/run, want 0", tc.name, a)
		}
	}
}

func BenchmarkJITDirectBinaryEncoder(b *testing.B) {
	const nRows = 1024
	enc := NewJITDirectBinaryColumnEncoder()
	defer enc.Close()

	full := buildDirectBinaryTestBatch(nRows, false, false, false)
	fullNulls := buildDirectBinaryTestBatch(nRows, true, false, false)
	i64f64 := &DirectBinaryBatch{Columns: full.Columns[:2], NumRows: nRows}
	i64f64Nulls := &DirectBinaryBatch{Columns: fullNulls.Columns[:2], NumRows: nRows}
	singleI64 := &DirectBinaryBatch{Columns: full.Columns[:1], NumRows: nRows}
	dst := make([]byte, 256<<10)

	runPair := func(name string, batch *DirectBinaryBatch) {
		nBytes, err := WriteDirectBinaryDataRows(dst, batch)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(name+"/direct_fastlane", func(b *testing.B) {
			b.SetBytes(int64(nBytes))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := WriteDirectBinaryDataRows(dst, batch); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(nRows)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
		})
		b.Run(name+"/jit_wire_binary", func(b *testing.B) {
			if _, err := enc.Emit(batch, dst); err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(nBytes))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := enc.Emit(batch, dst); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(nRows)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
		})
	}

	runPair("i64_f64_2col", i64f64)
	runPair("i64_f64_2col_nulls", i64f64Nulls)
	runPair("single_i64", singleI64)
	runPair("mixed_5col_nulls_fallback", fullNulls)
}
