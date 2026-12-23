package replication

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/rand/v2"
	"strings"
	"testing"
)

func assertVCRBatchEqual(t *testing.T, got, want *VCRBatchView) {
	t.Helper()
	if got.Rows != want.Rows || got.Cols != want.Cols {
		t.Fatalf("shape got=(%d,%d) want=(%d,%d)", got.Rows, got.Cols, want.Rows, want.Cols)
	}
	n := int(want.Rows)
	for r := range n {
		if got.Ops[r] != want.Ops[r] {
			t.Fatalf("row %d op got=%d want=%d", r, got.Ops[r], want.Ops[r])
		}
		if got.PKs[r] != want.PKs[r] {
			t.Fatalf("row %d pk got=%d want=%d", r, got.PKs[r], want.PKs[r])
		}
		if got.LSNs[r] != want.LSNs[r] {
			t.Fatalf("row %d lsn got=%d want=%d", r, got.LSNs[r], want.LSNs[r])
		}
	}
	for c := range int(want.Cols) {
		gc, wc := &got.Columns[c], &want.Columns[c]
		if gc.Kind != wc.Kind {
			t.Fatalf("col %d kind got=%d want=%d", c, gc.Kind, wc.Kind)
		}
		for r := range n {
			gn, wn := gc.IsNull(r), wc.IsNull(r)
			if gn != wn {
				t.Fatalf("col %d row %d null got=%v want=%v", c, r, gn, wn)
			}
			if wn {
				continue
			}
			if wc.Kind == VCRColInt64 {
				if gc.Ints[r] != wc.Ints[r] {
					t.Fatalf("col %d row %d int got=%d want=%d", c, r, gc.Ints[r], wc.Ints[r])
				}
			} else {
				if !bytes.Equal(gc.Strs[r], wc.Strs[r]) {
					t.Fatalf("col %d row %d str got=%q want=%q", c, r, gc.Strs[r], wc.Strs[r])
				}
			}
		}
	}
}

func TestVCR1RoundTripEdgeCases(t *testing.T) {
	schema := []VCRColumnSchema{
		{Kind: VCRColInt64},  // 0: extreme/negative/mixed ints
		{Kind: VCRColInt64},  // 1: constant int
		{Kind: VCRColInt64},  // 2: all null
		{Kind: VCRColString}, // 3: dict strings + empty + null
		{Kind: VCRColString}, // 4: long raw strings + binary bytes
		{Kind: VCRColString}, // 5: all null
		{Kind: VCRColString}, // 6: RLE strings
		{Kind: VCRColString}, // 7: const string
	}
	longA := []byte(strings.Repeat("A", 4096))
	longB := []byte{0x00, 0xff, 0x7f, 0x80, '\n', '"', '\\'}

	cases := []struct {
		name string
		rows []VCRRow
	}{
		{name: "empty_batch", rows: nil},
		{
			name: "single_row_insert",
			rows: []VCRRow{{
				Op: VCROpInsert, PK: math.MaxUint64, LSN: 1,
				Cells: []VCRCell{
					{Int: math.MinInt64}, {Int: 42}, {Null: true},
					{Str: []byte{}}, {Str: longA}, {Null: true},
					{Str: []byte("eu-west-1")}, {Str: []byte("const")},
				},
			}},
		},
		{
			name: "single_row_delete_all_null",
			rows: []VCRRow{{
				Op: VCROpDelete, PK: 0, LSN: math.MaxUint64,
				Cells: []VCRCell{
					{Null: true}, {Null: true}, {Null: true},
					{Null: true}, {Null: true}, {Null: true},
					{Null: true}, {Null: true},
				},
			}},
		},
		{
			name: "mixed_extremes_unsorted_pks",
			rows: []VCRRow{
				{Op: VCROpUpdate, PK: math.MaxUint64, LSN: 500, Cells: []VCRCell{{Int: math.MinInt64}, {Int: -7}, {Null: true}, {Str: []byte("us")}, {Str: longA}, {Null: true}, {Str: []byte("r1")}, {Str: []byte("same")}}},
				{Op: VCROpInsert, PK: 0, LSN: 499, Cells: []VCRCell{{Int: math.MaxInt64}, {Int: -7}, {Null: true}, {Str: []byte("")}, {Str: longB}, {Null: true}, {Str: []byte("r1")}, {Str: []byte("same")}}},
				{Op: VCROpDelete, PK: 1 << 63, LSN: 501, Cells: []VCRCell{{Null: true}, {Int: -7}, {Null: true}, {Null: true}, {Str: []byte("x")}, {Null: true}, {Str: []byte("r2")}, {Str: []byte("same")}}},
				{Op: VCROpInsert, PK: (1 << 63) - 1, LSN: 502, Cells: []VCRCell{{Int: 0}, {Int: -7}, {Null: true}, {Str: []byte("us")}, {Null: true}, {Null: true}, {Str: []byte("r2")}, {Str: []byte("same")}}},
			},
		},
	}

	var encSc, decSc VCRScratch
	var inBatch, outBatch VCRBatchView
	var frameBuf []byte
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := VCRRowsToBatch(&inBatch, schema, tc.rows); err != nil {
				t.Fatalf("VCRRowsToBatch: %v", err)
			}
			var err error
			frameBuf, err = EncodeVCR1Into(frameBuf, &inBatch, &encSc)
			if err != nil {
				t.Fatalf("EncodeVCR1Into: %v", err)
			}
			if err := DecodeVCR1ViewInto(&outBatch, frameBuf, &decSc); err != nil {
				t.Fatalf("DecodeVCR1ViewInto: %v", err)
			}
			assertVCRBatchEqual(t, &outBatch, &inBatch)
		})
	}
}

func TestVCR1Property100kRows(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261223, 0x9e3779b97f4a7c15))
	dictPool := [][]byte{
		[]byte(""),
		[]byte("active"),
		[]byte("pending"),
		[]byte("completed"),
		[]byte("us-east-1"),
		[]byte("eu-central-1"),
		[]byte("ap-northeast-1"),
	}
	schema := []VCRColumnSchema{
		{Kind: VCRColInt64},
		{Kind: VCRColInt64},
		{Kind: VCRColInt64},
		{Kind: VCRColString},
		{Kind: VCRColString},
	}

	var encSc, decSc VCRScratch
	var inBatch, outBatch VCRBatchView
	var frameBuf []byte

	totalRows := 0
	batchSizes := []int{1, 2, 3, 7, 8, 9, 15, 16, 17, 63, 64, 65, 255, 256, 1024, 4096}
	for iter := 0; totalRows < 120_000; iter++ {
		n := batchSizes[iter%len(batchSizes)]
		inBatch.Reset(n, schema)
		mode := iter % 5
		basePK := rng.Uint64()
		baseLSN := rng.Uint64()
		for r := range n {
			inBatch.Ops[r] = VCROp(rng.IntN(3))
			switch mode {
			case 0: // sequential PK, monotonic LSN
				inBatch.PKs[r] = basePK + uint64(r)
				inBatch.LSNs[r] = baseLSN + uint64(r*rng.IntN(16)+r)
			case 1: // unsorted PKs in tight window (FOR)
				inBatch.PKs[r] = basePK + uint64(rng.IntN(128))
				inBatch.LSNs[r] = baseLSN + uint64(rng.IntN(1024))
			case 2: // random full-width 64-bit PKs/LSNs (raw / 64-bit)
				inBatch.PKs[r] = rng.Uint64()
				inBatch.LSNs[r] = rng.Uint64()
			case 3: // constant PK/LSN + RLE strings
				inBatch.PKs[r] = basePK
				inBatch.LSNs[r] = baseLSN
			default: // extreme jumps
				if r%2 == 0 {
					inBatch.PKs[r] = math.MaxUint64 - uint64(r)
					inBatch.LSNs[r] = uint64(r)
				} else {
					inBatch.PKs[r] = uint64(r)
					inBatch.LSNs[r] = math.MaxUint64 - uint64(r)
				}
			}

			// Col 0: signed delta/FOR int64 with nulls
			if rng.IntN(9) == 0 {
				inBatch.Columns[0].HasNulls = true
				inBatch.Columns[0].SetNull(r, true)
			} else if mode == 4 && r%3 == 0 {
				inBatch.Columns[0].Ints[r] = math.MinInt64 + int64(r)
			} else if mode == 4 && r%3 == 1 {
				inBatch.Columns[0].Ints[r] = math.MaxInt64 - int64(r)
			} else {
				inBatch.Columns[0].Ints[r] = int64(r*3) - 100 + int64(rng.IntN(17)-8)
			}
			// Col 1: constant or RLE int64
			inBatch.Columns[1].Ints[r] = int64(r / max(1, n/4))
			// Col 2: full-range signed int64 (tests high bitwidths 33..64!)
			inBatch.Columns[2].Ints[r] = int64(rng.Uint64())
			// Col 3: dictionary / RLE strings with empty & nulls
			if rng.IntN(11) == 0 {
				inBatch.Columns[3].HasNulls = true
				inBatch.Columns[3].SetNull(r, true)
			} else if mode == 3 {
				inBatch.Columns[3].Strs[r] = dictPool[(r/max(1, n/5))%len(dictPool)]
			} else {
				inBatch.Columns[3].Strs[r] = dictPool[rng.IntN(len(dictPool))]
			}
			// Col 4: variable-length raw/random strings
			if rng.IntN(7) == 0 {
				inBatch.Columns[4].HasNulls = true
				inBatch.Columns[4].SetNull(r, true)
			} else if mode == 2 {
				inBatch.Columns[4].Strs[r] = []byte(fmt.Sprintf("unique-val-%d-%d-%08x", iter, r, rng.Uint32()))
			} else {
				inBatch.Columns[4].Strs[r] = dictPool[rng.IntN(len(dictPool))]
			}
		}

		var err error
		frameBuf, err = EncodeVCR1Into(frameBuf, &inBatch, &encSc)
		if err != nil {
			t.Fatalf("iter=%d n=%d EncodeVCR1Into: %v", iter, n, err)
		}
		if err := DecodeVCR1ViewInto(&outBatch, frameBuf, &decSc); err != nil {
			t.Fatalf("iter=%d n=%d mode=%d DecodeVCR1ViewInto: %v", iter, n, mode, err)
		}
		assertVCRBatchEqual(t, &outBatch, &inBatch)
		totalRows += n
	}
	t.Logf("verified %d randomized rows across all encodings and edge cases", totalRows)
}

func TestVCR1BitpackAllWidths(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 99))
	for width := 1; width <= 64; width++ {
		mask := ^uint64(0)
		if width < 64 {
			mask = (uint64(1) << uint(width)) - 1
		}
		for _, n := range []int{1, 2, 7, 8, 9, 13, 64, 65} {
			vals := make([]uint64, n)
			for i := range n {
				vals[i] = rng.Uint64() & mask
			}
			// Force max value to test high bit boundary at every width.
			vals[0] = mask
			vals[n-1] = mask
			packed := appendBitpacked(nil, vals, width)
			got := make([]uint64, n)
			if err := unpackBitpacked(got, packed, width); err != nil {
				t.Fatalf("width=%d n=%d unpackBitpacked: %v", width, n, err)
			}
			for i := range n {
				if got[i] != vals[i] {
					t.Fatalf("width=%d n=%d i=%d got=%#x want=%#x", width, n, i, got[i], vals[i])
				}
			}
		}
	}
}

func TestVCR1FailClosedCorruptionAndOverflow(t *testing.T) {
	schema := []VCRColumnSchema{{Kind: VCRColInt64}, {Kind: VCRColString}}
	rows := []VCRRow{
		{Op: VCROpInsert, PK: 100, LSN: 10, Cells: []VCRCell{{Int: 1}, {Str: []byte("alpha")}}},
		{Op: VCROpUpdate, PK: 101, LSN: 11, Cells: []VCRCell{{Null: true}, {Str: []byte("beta")}}},
		{Op: VCROpDelete, PK: 102, LSN: 12, Cells: []VCRCell{{Int: 3}, {Null: true}}},
	}
	var in, out VCRBatchView
	var sc VCRScratch
	if err := VCRRowsToBatch(&in, schema, rows); err != nil {
		t.Fatal(err)
	}
	valid, err := EncodeVCR1Into(nil, &in, &sc)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Every truncation must fail closed.
	for cut := range len(valid) {
		if err := DecodeVCR1ViewInto(&out, valid[:cut], &sc); err == nil || out.Rows != 0 {
			t.Fatalf("truncation cut=%d/%d accepted (rows=%d err=%v)", cut, len(valid), out.Rows, err)
		}
	}

	// 2. Every single bit flip must fail closed.
	corrupt := make([]byte, len(valid))
	for i := range valid {
		copy(corrupt, valid)
		corrupt[i] ^= 0x01
		if err := DecodeVCR1ViewInto(&out, corrupt, &sc); err == nil || out.Rows != 0 {
			t.Fatalf("bit flip at byte %d accepted", i)
		}
	}

	// Helper to re-sign a mutated frame with valid CRC to test structural checks directly.
	resign := func(b []byte) []byte {
		c := append([]byte(nil), b...)
		end := len(c) - vcrTrailerLen
		binary.LittleEndian.PutUint32(c[end:], crc32.Checksum(c[:end], vcrCRCTable))
		return c
	}

	// 3. Oversized row/col counts with valid CRC.
	badRows := append([]byte(nil), valid...)
	binary.LittleEndian.PutUint32(badRows[8:12], vcrMaxRows+1)
	if err := DecodeVCR1ViewInto(&out, resign(badRows), &sc); !errors.Is(err, ErrVCR1Limit) {
		t.Fatalf("oversized rows err=%v want ErrVCR1Limit", err)
	}
	badCols := append([]byte(nil), valid...)
	binary.LittleEndian.PutUint16(badCols[6:8], vcrMaxCols+1)
	if err := DecodeVCR1ViewInto(&out, resign(badCols), &sc); !errors.Is(err, ErrVCR1Limit) {
		t.Fatalf("oversized cols err=%v want ErrVCR1Limit", err)
	}

	// 4. Overlapping / inverted section offsets with valid CRC.
	badOff := append([]byte(nil), valid...)
	binary.LittleEndian.PutUint32(badOff[16:20], vcrHeaderLen) // pkOff == opOff (too small for op section)
	if err := DecodeVCR1ViewInto(&out, resign(badOff), &sc); !errors.Is(err, ErrVCR1Corrupt) {
		t.Fatalf("overlapping op/pk err=%v want ErrVCR1Corrupt", err)
	}

	// 5. Invalid op code 3 with valid CRC.
	badOp := append([]byte(nil), valid...)
	badOp[vcrHeaderLen] |= 0x03 // row 0 op = 3 (invalid)
	if err := DecodeVCR1ViewInto(&out, resign(badOp), &sc); !errors.Is(err, ErrVCR1Corrupt) {
		t.Fatalf("invalid op=3 err=%v want ErrVCR1Corrupt", err)
	}

	// 6. Non-zero unused tail bit in op section with valid CRC.
	badOpPad := append([]byte(nil), valid...)
	badOpPad[vcrHeaderLen] |= 0x80 // bit 7 unused for 3 rows (6 bits used)
	if err := DecodeVCR1ViewInto(&out, resign(badOpPad), &sc); !errors.Is(err, ErrVCR1Corrupt) {
		t.Fatalf("dirty op pad bit err=%v want ErrVCR1Corrupt", err)
	}

	// 7. Reserved header byte non-zero with valid CRC.
	badRes := append([]byte(nil), valid...)
	badRes[40] = 1
	if err := DecodeVCR1ViewInto(&out, resign(badRes), &sc); !errors.Is(err, ErrVCR1Corrupt) {
		t.Fatalf("non-zero reserved err=%v want ErrVCR1Corrupt", err)
	}

	// 8. Wrong magic / version.
	badMagic := append([]byte(nil), valid...)
	badMagic[0] = 'X'
	if err := DecodeVCR1ViewInto(&out, resign(badMagic), &sc); !errors.Is(err, ErrVCR1Corrupt) {
		t.Fatalf("bad magic err=%v want ErrVCR1Corrupt", err)
	}
	badVer := append([]byte(nil), valid...)
	badVer[4] = 99
	if err := DecodeVCR1ViewInto(&out, resign(badVer), &sc); !errors.Is(err, ErrVCR1Corrupt) {
		t.Fatalf("bad version err=%v want ErrVCR1Corrupt", err)
	}
}

func makeVCRBenchBatch(n int) (*VCRBatchView, []VCRRow, []byte) {
	rng := rand.New(rand.NewPCG(999, 12345))
	statuses := [][]byte{[]byte("active"), []byte("pending"), []byte("completed"), []byte("cancelled")}
	regions := [][]byte{[]byte("us-east-1"), []byte("us-west-2"), []byte("eu-west-1"), []byte("ap-south-1")}
	schema := []VCRColumnSchema{
		{Kind: VCRColInt64},  // tenant_id
		{Kind: VCRColInt64},  // amount_cents
		{Kind: VCRColString}, // status
		{Kind: VCRColString}, // region
	}
	rows := make([]VCRRow, n)
	var batch VCRBatchView
	batch.Reset(n, schema)
	type jsonRow struct {
		Op     uint8  `json:"op"`
		PK     uint64 `json:"pk"`
		LSN    uint64 `json:"lsn"`
		Tenant int64  `json:"tenant_id"`
		Amount int64  `json:"amount_cents"`
		Status string `json:"status"`
		Region string `json:"region"`
	}
	jRows := make([]jsonRow, n)
	for r := range n {
		op := VCROp(r % 3)
		pk := uint64(1_000_000 + r)
		lsn := uint64(5_000_000 + r*2)
		tenant := int64(rng.IntN(16))
		amount := int64(100 + rng.IntN(5000))
		status := statuses[rng.IntN(len(statuses))]
		region := regions[rng.IntN(len(regions))]
		batch.Ops[r] = op
		batch.PKs[r] = pk
		batch.LSNs[r] = lsn
		batch.Columns[0].Ints[r] = tenant
		batch.Columns[1].Ints[r] = amount
		batch.Columns[2].Strs[r] = status
		batch.Columns[3].Strs[r] = region
		rows[r] = VCRRow{
			Op: op, PK: pk, LSN: lsn,
			Cells: []VCRCell{
				{Int: tenant}, {Int: amount}, {Str: status}, {Str: region},
			},
		}
		jRows[r] = jsonRow{
			Op: uint8(op), PK: pk, LSN: lsn,
			Tenant: tenant, Amount: amount,
			Status: string(status), Region: string(region),
		}
	}
	jsonBytes, _ := json.Marshal(jRows)
	return &batch, rows, jsonBytes
}

func TestVCR1WarmZeroAllocs(t *testing.T) {
	batch, _, jsonBytes := makeVCRBenchBatch(1024)
	var encSc, decSc VCRScratch
	var out VCRBatchView
	frame, err := EncodeVCR1Into(nil, batch, &encSc)
	if err != nil {
		t.Fatal(err)
	}
	if err := DecodeVCR1ViewInto(&out, frame, &decSc); err != nil {
		t.Fatal(err)
	}
	assertVCRBatchEqual(t, &out, batch)
	t.Logf("1024 rows: VCR1=%d B (%.2f B/row) vs JSON=%d B (%.2f B/row) => %.2fx smaller",
		len(frame), float64(len(frame))/1024, len(jsonBytes), float64(len(jsonBytes))/1024,
		float64(len(jsonBytes))/float64(len(frame)))

	encAllocs := testing.AllocsPerRun(100, func() {
		var err error
		frame, err = EncodeVCR1Into(frame, batch, &encSc)
		if err != nil {
			t.Fatal(err)
		}
	})
	if encAllocs != 0 {
		t.Fatalf("EncodeVCR1Into warm allocs=%v, want 0", encAllocs)
	}
	decAllocs := testing.AllocsPerRun(100, func() {
		if err := DecodeVCR1ViewInto(&out, frame, &decSc); err != nil {
			t.Fatal(err)
		}
	})
	if decAllocs != 0 {
		t.Fatalf("DecodeVCR1ViewInto warm allocs=%v, want 0", decAllocs)
	}
}

func BenchmarkVCR1VsJSON(b *testing.B) {
	const n = 4096
	batch, _, jsonBytes := makeVCRBenchBatch(n)
	var encSc, decSc VCRScratch
	var out VCRBatchView
	frame, err := EncodeVCR1Into(nil, batch, &encSc)
	if err != nil {
		b.Fatal(err)
	}
	// Approximate flat uncompressed mutation size: op(1)+pk(8)+lsn(8)+2*int64(16)+2*lenStr(avg~18) = ~51 B/row
	flatBytes := int64(n * (1 + 8 + 8 + 16))
	for r := range n {
		flatBytes += int64(4 + len(batch.Columns[2].Strs[r]) + 4 + len(batch.Columns[3].Strs[r]))
	}

	b.Run("json_marshal_4096", func(b *testing.B) {
		type jsonRow struct {
			Op     uint8  `json:"op"`
			PK     uint64 `json:"pk"`
			LSN    uint64 `json:"lsn"`
			Tenant int64  `json:"tenant_id"`
			Amount int64  `json:"amount_cents"`
			Status string `json:"status"`
			Region string `json:"region"`
		}
		jRows := make([]jsonRow, n)
		for r := range n {
			jRows[r] = jsonRow{
				Op: uint8(batch.Ops[r]), PK: batch.PKs[r], LSN: batch.LSNs[r],
				Tenant: batch.Columns[0].Ints[r], Amount: batch.Columns[1].Ints[r],
				Status: string(batch.Columns[2].Strs[r]), Region: string(batch.Columns[3].Strs[r]),
			}
		}
		b.SetBytes(int64(len(jsonBytes)))
		b.ReportAllocs()
		for b.Loop() {
			buf, err := json.Marshal(jRows)
			if err != nil || len(buf) != len(jsonBytes) {
				b.Fatalf("marshal: len=%d err=%v", len(buf), err)
			}
		}
		b.ReportMetric(float64(len(jsonBytes))/n, "B/row")
	})

	b.Run("flat_encode_4096", func(b *testing.B) {
		flatBuf := make([]byte, 0, flatBytes)
		b.SetBytes(flatBytes)
		b.ReportAllocs()
		for b.Loop() {
			flatBuf = flatBuf[:0]
			for r := range n {
				flatBuf = append(flatBuf, byte(batch.Ops[r]))
				flatBuf = binary.LittleEndian.AppendUint64(flatBuf, batch.PKs[r])
				flatBuf = binary.LittleEndian.AppendUint64(flatBuf, batch.LSNs[r])
				flatBuf = binary.LittleEndian.AppendUint64(flatBuf, uint64(batch.Columns[0].Ints[r]))
				flatBuf = binary.LittleEndian.AppendUint64(flatBuf, uint64(batch.Columns[1].Ints[r]))
				s2 := batch.Columns[2].Strs[r]
				flatBuf = binary.LittleEndian.AppendUint32(flatBuf, uint32(len(s2)))
				flatBuf = append(flatBuf, s2...)
				s3 := batch.Columns[3].Strs[r]
				flatBuf = binary.LittleEndian.AppendUint32(flatBuf, uint32(len(s3)))
				flatBuf = append(flatBuf, s3...)
			}
		}
		b.ReportMetric(float64(flatBytes)/n, "B/row")
	})

	b.Run("vcr1_encode_4096", func(b *testing.B) {
		b.SetBytes(flatBytes)
		b.ReportAllocs()
		for b.Loop() {
			var err error
			frame, err = EncodeVCR1Into(frame, batch, &encSc)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(len(frame))/n, "B/row")
		b.ReportMetric(float64(len(jsonBytes))/float64(len(frame)), "vs_json_x")
		b.ReportMetric(float64(flatBytes)/float64(len(frame)), "vs_flat_x")
	})

	b.Run("vcr1_decode_4096", func(b *testing.B) {
		b.SetBytes(flatBytes)
		b.ReportAllocs()
		for b.Loop() {
			if err := DecodeVCR1ViewInto(&out, frame, &decSc); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(len(frame))/n, "B/row")
	})
}
