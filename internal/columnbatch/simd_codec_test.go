package columnbatch

import (
	"encoding/binary"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestSIMDVsScalarParity(t *testing.T) {
	lengths := []int{0, 1, 2, 3, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 257, MaxBatchRows}
	ops := []CompareOp{OpEQ, OpNE, OpLT, OpLE, OpGT, OpGE}

	// 1. filterInt64Dense
	for _, n := range lengths {
		for _, withNulls := range []bool{false, true} {
			col := &Column{}
			col.Init(ColSpec{Name: "x", Type: TypeInt64})
			rng := rand.New(rand.NewPCG(uint64(n+1), 42))
			for i := 0; i < n; i++ {
				if withNulls && i%7 == 0 {
					col.AppendNull()
					continue
				}
				switch i % 11 {
				case 0:
					col.AppendInt64(math.MinInt64)
				case 1:
					col.AppendInt64(math.MaxInt64)
				case 2:
					col.AppendInt64(50)
				default:
					col.AppendInt64(rng.Int64N(100) - 50)
				}
			}
			for _, op := range ops {
				for _, target := range []int64{math.MinInt64, -10, 0, 50, math.MaxInt64} {
					got := filterInt64Dense(op, col, target, nil)
					want := filterInt64DenseScalar(op, col, target, nil)
					if !slices.Equal(got, want) {
						t.Fatalf("filterInt64Dense(n=%d, nulls=%v, op=%v, target=%d) = %v, want %v", n, withNulls, op, target, got, want)
					}
				}
			}
		}
	}

	// 2. filterFloat64Dense (including NaN, -0.0, +/-Inf)
	for _, n := range lengths {
		for _, withNulls := range []bool{false, true} {
			col := &Column{}
			col.Init(ColSpec{Name: "f", Type: TypeFloat64})
			for i := 0; i < n; i++ {
				if withNulls && i%5 == 0 {
					col.AppendNull()
					continue
				}
				switch i % 9 {
				case 0:
					col.AppendFloat64(math.NaN())
				case 1:
					col.AppendFloat64(math.Copysign(0, -1))
				case 2:
					col.AppendFloat64(0)
				case 3:
					col.AppendFloat64(math.Inf(1))
				case 4:
					col.AppendFloat64(math.Inf(-1))
				default:
					col.AppendFloat64(float64(i%13) - 6.5)
				}
			}
			for _, op := range ops {
				for _, target := range []float64{math.NaN(), 0, -2.5, math.Inf(1)} {
					got := filterFloat64Dense(op, col, target, nil)
					want := filterFloat64DenseScalar(op, col, target, nil)
					if !slices.Equal(got, want) {
						t.Fatalf("filterFloat64Dense(n=%d, nulls=%v, op=%v, target=%v) = %v, want %v", n, withNulls, op, target, got, want)
					}
				}
			}
		}
	}

	// 3. filterDictCodeSingleDense & filterDictCodeDualDense
	for _, n := range lengths {
		for _, withNulls := range []bool{false, true} {
			col := &Column{}
			col.Init(ColSpec{Name: "s", Type: TypeBytes})
			col.Rows = n
			col.DictCodes = make([]uint32, n)
			col.Nulls = make([]uint64, NullWords(n))
			for i := 0; i < n; i++ {
				col.DictCodes[i] = uint32(i % 7)
				if withNulls && i%11 == 0 {
					col.Nulls[i>>6] |= 1 << (uint(i) & 63)
					col.hasNulls = true
				}
			}
			got1 := filterDictCodeSingleDense(col, 3, nil)
			want1 := filterDictCodeSingleDenseScalar(col, 3, nil)
			if !slices.Equal(got1, want1) {
				t.Fatalf("filterDictCodeSingleDense(n=%d, nulls=%v) mismatch", n, withNulls)
			}
			got2 := filterDictCodeDualDense(col, 2, 5, nil)
			want2 := filterDictCodeDualDenseScalar(col, 2, 5, nil)
			if !slices.Equal(got2, want2) {
				t.Fatalf("filterDictCodeDualDense(n=%d, nulls=%v) mismatch", n, withNulls)
			}
			gotR := filterDictCodeRangeDense(col, 2, 4, nil)
			wantR := filterDictCodeRangeDenseScalar(col, 2, 4, nil)
			if !slices.Equal(gotR, wantR) {
				t.Fatalf("filterDictCodeRangeDense(n=%d, nulls=%v) mismatch", n, withNulls)
			}
			got4 := filterDictCodeIn4Dense(col, 0, 2, 4, 6, nil)
			want4 := filterDictCodeIn4DenseScalar(col, 0, 2, 4, 6, nil)
			if !slices.Equal(got4, want4) {
				t.Fatalf("filterDictCodeIn4Dense(n=%d, nulls=%v) mismatch", n, withNulls)
			}
		}
	}

	// 4. filterBitsetDense & fillSeqUint16
	for _, n := range lengths {
		gotSeq := fillSeqUint16(n, nil)
		wantSeq := fillSeqUint16Scalar(n, nil)
		if !slices.Equal(gotSeq, wantSeq) {
			t.Fatalf("fillSeqUint16(%d) mismatch", n)
		}
		nw := NullWords(n)
		words := make([]uint64, nw)
		for w := range words {
			switch w % 4 {
			case 0:
				words[w] = 0
			case 1:
				words[w] = ^uint64(0)
			case 2:
				words[w] = 0x5555555555555555
			case 3:
				words[w] = 0x8001004020100804
			}
		}
		for _, inv := range []bool{false, true} {
			got := filterBitsetDense(words, n, inv, nil)
			want := filterBitsetDenseScalar(words, n, inv, nil)
			if !slices.Equal(got, want) {
				t.Fatalf("filterBitsetDense(n=%d, inv=%v) mismatch", n, inv)
			}
		}
	}

	// 5. analyzeInt64StatsDense
	for _, n := range lengths {
		if n == 0 {
			continue
		}
		rng := rand.New(rand.NewPCG(uint64(n+17), 99))
		vals := make([]int64, n)
		for i := range vals {
			switch i % 13 {
			case 0:
				vals[i] = math.MinInt64
			case 1:
				vals[i] = math.MaxInt64
			case 2, 3:
				vals[i] = 42
			default:
				vals[i] = rng.Int64N(1000) - 500
			}
		}
		gMin, gMax, gDMin, gDMax, gRuns := analyzeInt64StatsDense(vals)
		wMin, wMax, wDMin, wDMax, wRuns := analyzeInt64StatsDenseScalar(vals)
		if gMin != wMin || gMax != wMax || gDMin != wDMin || gDMax != wDMax || gRuns != wRuns {
			t.Fatalf("analyzeInt64StatsDense(n=%d) = (%d,%d,%d,%d,%d), want (%d,%d,%d,%d,%d)",
				n, gMin, gMax, gDMin, gDMax, gRuns, wMin, wMax, wDMin, wDMax, wRuns)
		}
	}

	// 6. unpackFORInt64BW8/16/32, unpackUint32BW4/8/16, maxUint32Slice
	for _, n := range lengths {
		for _, baseU := range []uint64{0, 1000, ^uint64(0) - 50} {
			p8 := make([]byte, n)
			p16 := make([]byte, n*2)
			p32 := make([]byte, n*4)
			for i := 0; i < n; i++ {
				p8[i] = byte(i*37 + 11)
				binary.LittleEndian.PutUint16(p16[i*2:], uint16(i*521+7))
				binary.LittleEndian.PutUint32(p32[i*4:], uint32(i*100003+19))
			}
			g8, w8 := make([]int64, n), make([]int64, n)
			unpackFORInt64BW8(g8, p8, baseU)
			unpackFORInt64BW8Scalar(w8, p8, baseU)
			if !slices.Equal(g8, w8) {
				t.Fatalf("unpackFORInt64BW8(n=%d, base=%x) mismatch", n, baseU)
			}
			g16, w16 := make([]int64, n), make([]int64, n)
			unpackFORInt64BW16(g16, p16, baseU)
			unpackFORInt64BW16Scalar(w16, p16, baseU)
			if !slices.Equal(g16, w16) {
				t.Fatalf("unpackFORInt64BW16(n=%d, base=%x) mismatch", n, baseU)
			}
			g32, w32 := make([]int64, n), make([]int64, n)
			unpackFORInt64BW32(g32, p32, baseU)
			unpackFORInt64BW32Scalar(w32, p32, baseU)
			if !slices.Equal(g32, w32) {
				t.Fatalf("unpackFORInt64BW32(n=%d, base=%x) mismatch", n, baseU)
			}
		}

		p4 := make([]byte, (n+1)>>1)
		p8 := make([]byte, n)
		p16 := make([]byte, n*2)
		for i := range p4 {
			p4[i] = byte(((i*7 + 3) & 0x0f) | (((i*11 + 5) & 0x0f) << 4))
		}
		for i := 0; i < n; i++ {
			p8[i] = byte(i*29 + 3)
			binary.LittleEndian.PutUint16(p16[i*2:], uint16(i*257+13))
		}
		gu4, wu4 := make([]uint32, n), make([]uint32, n)
		unpackUint32BW4(gu4, p4)
		unpackUint32BW4Scalar(wu4, p4)
		if !slices.Equal(gu4, wu4) {
			t.Fatalf("unpackUint32BW4(n=%d) mismatch", n)
		}
		gu8, wu8 := make([]uint32, n), make([]uint32, n)
		unpackUint32BW8(gu8, p8)
		unpackUint32BW8Scalar(wu8, p8)
		if !slices.Equal(gu8, wu8) {
			t.Fatalf("unpackUint32BW8(n=%d) mismatch", n)
		}
		gu16, wu16 := make([]uint32, n), make([]uint32, n)
		unpackUint32BW16(gu16, p16)
		unpackUint32BW16Scalar(wu16, p16)
		if !slices.Equal(gu16, wu16) {
			t.Fatalf("unpackUint32BW16(n=%d) mismatch", n)
		}
		if gMax, wMax := maxUint32Slice(gu16), maxUint32SliceScalar(gu16); gMax != wMax {
			t.Fatalf("maxUint32Slice(n=%d) = %d, want %d", n, gMax, wMax)
		}
	}

	// 7. sumInt64Dense, minMaxInt64Dense, sumFloat64Dense, hashInt64DenseSIMD
	for _, n := range lengths {
		col := &Column{}
		col.Init(ColSpec{Name: "i", Type: TypeInt64})
		fcol := &Column{}
		fcol.Init(ColSpec{Name: "f", Type: TypeFloat64})
		for i := 0; i < n; i++ {
			col.AppendInt64(int64(i*17-500) * 1000)
			fcol.AppendFloat64(float64(i) * 0.25)
		}
		gs, gc, gov := sumInt64Dense(col)
		ws, wc, wov := sumInt64DenseScalar(col)
		if gs != ws || gc != wc || gov != wov {
			t.Fatalf("sumInt64Dense(n=%d) mismatch", n)
		}
		gmn, gmx, gmc := minMaxInt64Dense(col)
		wmn, wmx, wmc := minMaxInt64DenseScalar(col)
		if gmn != wmn || gmx != wmx || gmc != wmc {
			t.Fatalf("minMaxInt64Dense(n=%d) mismatch", n)
		}
		gfs, gfc := sumFloat64Dense(fcol)
		wfs, wfc := sumFloat64DenseScalar(fcol)
		if gfs != wfs || gfc != wfc {
			t.Fatalf("sumFloat64Dense(n=%d) = (%v,%d), want (%v,%d)", n, gfs, gfc, wfs, wfc)
		}
		gh := make([]uint64, n)
		wh := make([]uint64, n)
		for i := range gh {
			gh[i] = uint64(i) * 0x9e3779b97f4a7c15
			wh[i] = gh[i]
		}
		hashInt64DenseSIMD(col.I64[:n], gh)
		hashInt64DenseScalar(col.I64[:n], wh)
		if !slices.Equal(gh, wh) {
			t.Fatalf("hashInt64DenseSIMD(n=%d) mismatch", n)
		}
	}
}

func makeAdaptiveCodecsBatch() *Batch {
	b := GetBatch()
	b.ResetSchema(
		ColSpec{Name: "wide_dict_i64", Type: TypeInt64},
		ColSpec{Name: "wide_dict_dec", Type: TypeDecimal, Scale: 2},
		ColSpec{Name: "dict_f64", Type: TypeFloat64},
		ColSpec{Name: "tz_f64", Type: TypeFloat64},
		ColSpec{Name: "rle_f64", Type: TypeFloat64},
		ColSpec{Name: "rle_bool", Type: TypeBool},
		ColSpec{Name: "rle_bytes", Type: TypeBytes},
	)
	b.Rows = MaxBatchRows
	wideIDs := []int64{-9_000_000_000_000_000, 17, 1 << 40, 1 << 55, math.MaxInt64 - 7, 42, -123456789012345, 999_999_999_999}
	decTiers := []int64{0, 999, 4999, 19999, 999_999_999, 5_000_000_000}
	dictFloats := []float64{math.Copysign(0, -1), 0, 1.23456789012345, -987654.3210987, math.Inf(1), math.NaN()}
	regions := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-southeast-1"}

	for i := 0; i < MaxBatchRows; i++ {
		if i%37 == 0 {
			b.Cols[0].AppendNull()
			b.Cols[1].AppendNull()
			b.Cols[2].AppendNull()
			b.Cols[4].AppendNull()
		} else {
			b.Cols[0].AppendInt64(wideIDs[(i*7)%len(wideIDs)])
			b.Cols[1].AppendDecimal(decTiers[(i*5)%len(decTiers)])
			b.Cols[2].AppendFloat64(dictFloats[(i*3)%len(dictFloats)])
			b.Cols[4].AppendFloat64(float64(i/512) * 3.141592653589793)
		}
		// Trailing-zero byte-stripped floats (exact binary multiples of 1/16, 4096 distinct values).
		b.Cols[3].AppendFloat64(float64(i) + float64(i%16)/16.0)
		// Clustered booleans -> Bool EncRLE.
		b.Cols[5].AppendBool((i/256)%2 == 0)
		// Clustered strings -> Bytes EncRLE (preserving HasDict() == true).
		b.Cols[6].AppendString(regions[(i/256)%len(regions)])
	}
	return b
}

func TestAdaptiveCodecsRoundTripAndCompression(t *testing.T) {
	src := makeAdaptiveCodecsBatch()
	defer PutBatch(src)

	encoded, err := EncodeBatch(nil, src)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}

	// Inspect stripe column headers to verify each adaptive codec triggered.
	pos := stripeHeaderSize
	numCols := int(binary.LittleEndian.Uint16(encoded[6:8]))
	wantEncs := []Encoding{EncDict, EncDict, EncDict, EncALP, EncRLE, EncRLE, EncRLE}
	if numCols != len(wantEncs) {
		t.Fatalf("numCols = %d, want %d", numCols, len(wantEncs))
	}
	for i, want := range wantEncs {
		nameLen := int(binary.LittleEndian.Uint16(encoded[pos : pos+2]))
		name := string(encoded[pos+2 : pos+2+nameLen])
		pos += 2 + nameLen
		enc := Encoding(encoded[pos+1])
		payloadLen := int(binary.LittleEndian.Uint32(encoded[pos+4 : pos+8]))
		pos += 8 + payloadLen
		if enc != want {
			t.Fatalf("col %d (%s) encoding = %v, want %v (payloadLen=%d)", i, name, enc, want, payloadLen)
		}
	}

	// Verify strong space savings vs uncompressed raw (~204 KiB raw -> ~18 KiB encoded, >10x!).
	rawSize := MaxBatchRows*(8*5+4) + MaxBatchRows/8 + len(src.Cols[6].Arena)
	t.Logf("adaptive stripe: encoded=%d B, raw=%d B, ratio=%.2fx", len(encoded), rawSize, float64(rawSize)/float64(len(encoded)))
	if len(encoded) > 25_000 {
		t.Fatalf("encoded adaptive stripe unexpectedly large: %d bytes", len(encoded))
	}

	// Full round-trip + bitwise float equality (including -0.0 and NaN).
	dst := GetBatch()
	defer PutBatch(dst)
	if err := DecodeBatchInto(dst, encoded); err != nil {
		t.Fatalf("DecodeBatchInto: %v", err)
	}
	assertBatchesEqual(t, src, dst)

	// Verify Bytes EncRLE retains dictionary representation & exact hash/filter parity.
	rleBytesCol := &dst.Cols[6]
	if !rleBytesCol.HasDict() {
		t.Fatalf("Bytes EncRLE column lost HasDict()")
	}
	gotSel := FilterBytesEQ(rleBytesCol, []byte("eu-central-1"), nil, nil)
	wantSel := FilterBytesEQ(&src.Cols[6], []byte("eu-central-1"), nil, nil)
	if !slices.Equal(gotSel, wantSel) {
		t.Fatalf("FilterBytesEQ on Bytes EncRLE mismatch: got %d want %d", len(gotSel), len(wantSel))
	}
	gotHash := HashColumn64(rleBytesCol, nil, nil)
	wantHash := HashColumn64(&src.Cols[6], nil, nil)
	if !slices.Equal(gotHash, wantHash) {
		t.Fatalf("HashColumn64 on Bytes EncRLE mismatch")
	}

	// Projected decode of a single new-codec column (verifies unknown/valid enc validation on skipped spans).
	proj := GetBatch()
	defer PutBatch(proj)
	if err := DecodeBatchProjectedInto(proj, encoded, []int{0, 3, 5, 6}); err != nil {
		t.Fatalf("DecodeBatchProjectedInto: %v", err)
	}
	if proj.Rows != src.Rows || len(proj.Cols) != 4 {
		t.Fatalf("projected shape mismatch: rows=%d cols=%d", proj.Rows, len(proj.Cols))
	}
	if proj.Cols[0].Int64(1) != src.Cols[0].Int64(1) || proj.Cols[1].Float64(17) != src.Cols[3].Float64(17) ||
		proj.Cols[2].Bool(300) != src.Cols[5].Bool(300) || string(proj.Cols[3].Bytes(300)) != string(src.Cols[6].Bytes(300)) {
		t.Fatalf("projected values mismatch")
	}
}

func craftSingleColStripe(t *testing.T, typ ColType, rows int, enc Encoding, payload []byte) []byte {
	t.Helper()
	var buf []byte
	buf = append(buf, StripeMagic[:]...)
	buf = append(buf, StripeVersion, 0) // version, flags
	buf = binary.LittleEndian.AppendUint16(buf, 1)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(rows))
	buf = binary.LittleEndian.AppendUint32(buf, 0) // CRC placeholder
	// Col header: nameLen=1, "c", type, enc, flags=colFlagAllValid, scale=0, payloadLen
	buf = binary.LittleEndian.AppendUint16(buf, 1)
	buf = append(buf, 'c', uint8(typ), uint8(enc), colFlagAllValid, 0)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(payload)))
	buf = append(buf, payload...)
	crc := computeStripeCRC(buf)
	binary.LittleEndian.PutUint32(buf[12:16], crc)
	return buf
}

func TestCorruptNewCodecsFailClosed(t *testing.T) {
	cases := []struct {
		name    string
		typ     ColType
		rows    int
		enc     Encoding
		payload []byte
	}{
		{"i64_dict_trunc", TypeInt64, 8, EncDict, []byte{1, 0}},
		{"i64_dict_zero_entries", TypeInt64, 8, EncDict, []byte{0, 0, 0}},
		{"i64_dict_bad_bw", TypeInt64, 8, EncDict, func() []byte {
			p := binary.LittleEndian.AppendUint32(nil, 1)
			p = binary.LittleEndian.AppendUint64(p, CanonicalHash64Int64(10))
			p = binary.LittleEndian.AppendUint64(p, 10)
			p = append(p, 33)
			return p
		}()},
		{"i64_dict_oob_code", TypeInt64, 4, EncDict, func() []byte {
			// dictCount=2, bw=2, entries=[10,20], packed code=3 (>= 2)
			p := binary.LittleEndian.AppendUint32(nil, 2)
			p = binary.LittleEndian.AppendUint64(p, CanonicalHash64Int64(10))
			p = binary.LittleEndian.AppendUint64(p, CanonicalHash64Int64(20))
			p = binary.LittleEndian.AppendUint64(p, 10)
			p = binary.LittleEndian.AppendUint64(p, 20)
			p = append(p, 2, 0xff) // codes = 3,3,3,3
			return p
		}()},
		{"f64_dict_oob_code", TypeFloat64, 4, EncDict, func() []byte {
			p := []byte{1, 0, 1}
			p = binary.LittleEndian.AppendUint64(p, math.Float64bits(1.5))
			p = append(p, 0xff) // code=1 >= 1
			return p
		}()},
		{"f64_tz_empty", TypeFloat64, 4, EncDeltaFOR, nil},
		{"f64_tz_zero", TypeFloat64, 4, EncDeltaFOR, []byte{0, 1, 2, 3}},
		{"f64_tz_eight", TypeFloat64, 4, EncDeltaFOR, []byte{8}},
		{"f64_tz_short", TypeFloat64, 4, EncDeltaFOR, []byte{4, 1, 2, 3}},
		{"bool_rle_short", TypeBool, 8, EncRLE, []byte{0, 1, 0}},
		{"bool_rle_bad_first_bit", TypeBool, 8, EncRLE, []byte{2, 1, 0, 0, 0, 8, 0}},
		{"bool_rle_zero_run", TypeBool, 8, EncRLE, []byte{0, 1, 0, 0, 0, 0, 0}},
		{"bool_rle_sum_mismatch", TypeBool, 8, EncRLE, []byte{0, 1, 0, 0, 0, 7, 0}},
		{"bool_rle_overflow_runs", TypeBool, 8, EncRLE, []byte{0, 9, 0, 0, 0}},
		{"bytes_rle_trunc", TypeBytes, 4, EncRLE, []byte{1, 0, 0, 0}},
		{"bytes_rle_oob_code", TypeBytes, 4, EncRLE, func() []byte {
			// dictCount=1, dictArenaLen=1, len[0]=1, data='a', numRuns=1, runLen=4, runCode=1 (>=1)
			p := binary.LittleEndian.AppendUint32(nil, 1)
			p = binary.LittleEndian.AppendUint32(p, 1)
			p = binary.LittleEndian.AppendUint32(p, 1)
			p = append(p, 'a')
			p = binary.LittleEndian.AppendUint32(p, 1)
			p = binary.LittleEndian.AppendUint16(p, 4)
			p = binary.LittleEndian.AppendUint16(p, 1)
			return p
		}()},
		{"bytes_rle_zero_run", TypeBytes, 4, EncRLE, func() []byte {
			p := binary.LittleEndian.AppendUint32(nil, 1)
			p = binary.LittleEndian.AppendUint32(p, 1)
			p = binary.LittleEndian.AppendUint32(p, 1)
			p = append(p, 'a')
			p = binary.LittleEndian.AppendUint32(p, 1)
			p = binary.LittleEndian.AppendUint16(p, 0)
			p = binary.LittleEndian.AppendUint16(p, 0)
			return p
		}()},
		{"unknown_enc", TypeInt64, 4, Encoding(99), make([]byte, 32)},
	}

	dst := GetBatch()
	defer PutBatch(dst)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stripe := craftSingleColStripe(t, tc.typ, tc.rows, tc.enc, tc.payload)
			if err := DecodeBatchInto(dst, stripe); err == nil {
				t.Fatalf("DecodeBatchInto(%s) succeeded, want error", tc.name)
			}
			if err := DecodeRowProjectedInto(dst, stripe, 0, nil); err == nil {
				t.Fatalf("DecodeRowProjectedInto(%s) succeeded, want error", tc.name)
			}
			// Projected decode selecting empty column list must also reject invalid encodings.
			if tc.enc == Encoding(99) {
				if err := DecodeBatchProjectedInto(dst, stripe, nil); err == nil {
					t.Fatalf("DecodeBatchProjectedInto(%s) succeeded, want error", tc.name)
				}
				if err := DecodeRowProjectedInto(dst, stripe, 0, []int{}); err == nil {
					t.Fatalf("DecodeRowProjectedInto(%s, empty) succeeded, want error", tc.name)
				}
			}
		})
	}
}
