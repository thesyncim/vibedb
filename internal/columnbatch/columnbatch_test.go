package columnbatch

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibejson"
)

func TestBatchPoolAndResetZeroAlloc(t *testing.T) {
	specs := []ColSpec{
		{Name: "id", Type: TypeInt64},
		{Name: "score", Type: TypeFloat64},
		{Name: "active", Type: TypeBool},
		{Name: "tag", Type: TypeBytes},
		{Name: "price", Type: TypeDecimal, Scale: 2},
		{Name: "meta", Type: TypeDynamic},
	}

	b := GetBatch()
	b.ResetSchema(specs...)
	fillMixedBatch := func(dst *Batch, n int) {
		dst.ResetSchema(specs...)
		dst.Rows = n
		for i := 0; i < n; i++ {
			dst.Cols[0].AppendInt64(int64(i))
			dst.Cols[1].AppendFloat64(float64(i) * 0.5)
			dst.Cols[2].AppendBool(i%2 == 0)
			dst.Cols[3].AppendString("region-us-east")
			dst.Cols[4].AppendDecimal(int64(i * 100))
			dst.Cols[5].AppendDynamicInt64(int64(i))
		}
	}

	// Warm up capacities.
	fillMixedBatch(b, 128)

	allocs := testing.AllocsPerRun(50, func() {
		fillMixedBatch(b, 128)
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/op on warm Batch reuse, got %.2f", allocs)
	}
	PutBatch(b)
}

func TestFilterInt64ParityAndEdgeCases(t *testing.T) {
	sizes := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 63, 64, 65, 127, 128, 129, 4095, 4096}
	ops := []CompareOp{OpEQ, OpNE, OpLT, OpLE, OpGT, OpGE}
	targets := []int64{math.MinInt64, -100, -1, 0, 1, 42, math.MaxInt64}

	rng := rand.New(rand.NewPCG(1, 2))
	selBufSIMD := make([]uint16, 0, MaxBatchRows)
	selBufScalar := make([]uint16, 0, MaxBatchRows)

	for _, n := range sizes {
		for _, withNulls := range []bool{false, true} {
			var col Column
			col.Init(ColSpec{Name: "v", Type: TypeInt64})
			for i := 0; i < n; i++ {
				if withNulls && rng.IntN(5) == 0 {
					col.AppendNull()
					continue
				}
				switch i % 9 {
				case 0:
					col.AppendInt64(math.MinInt64)
				case 1:
					col.AppendInt64(math.MaxInt64)
				case 2:
					col.AppendInt64(0)
				case 3:
					col.AppendInt64(42)
				default:
					col.AppendInt64(rng.Int64N(250) - 125)
				}
			}

			for _, op := range ops {
				for _, tgt := range targets {
					got := FilterInt64(op, &col, tgt, nil, selBufSIMD)
					want := filterInt64DenseScalar(op, &col, tgt, selBufScalar)
					if !slices.Equal(got, want) {
						t.Fatalf("n=%d nulls=%v op=%d tgt=%d: got %v, want %v", n, withNulls, op, tgt, got, want)
					}
					// Verify no NULL row matched.
					for _, r := range got {
						if col.IsNull(int(r)) {
							t.Fatalf("NULL row %d matched op=%d", r, op)
						}
					}
				}
			}

			// Test in-place selection vector filtering (selIn == selOut).
			if n > 0 {
				sel := make([]uint16, 0, n)
				for i := 0; i < n; i += 2 {
					sel = append(sel, uint16(i))
				}
				want := FilterInt64(OpGE, &col, 0, sel, nil)
				got := FilterInt64(OpGE, &col, 0, sel, sel)
				if !slices.Equal(got, want) {
					t.Fatalf("in-place FilterInt64 mismatch: got %v, want %v", got, want)
				}
			}
		}
	}
}

func TestFilterFloat64ParityAndNaN(t *testing.T) {
	ops := []CompareOp{OpEQ, OpNE, OpLT, OpLE, OpGT, OpGE}
	targets := []float64{math.Inf(-1), -10.5, math.Copysign(0, -1), 0.0, 3.14, math.Inf(1), math.NaN()}

	var col Column
	col.Init(ColSpec{Name: "f", Type: TypeFloat64})
	specials := []float64{
		math.Inf(-1), -100.0, -10.5, math.Copysign(0, -1), 0.0, 3.14, 42.0, math.Inf(1), math.NaN(),
	}
	for i := 0; i < 131; i++ {
		if i%7 == 0 {
			col.AppendNull()
		} else {
			col.AppendFloat64(specials[i%len(specials)])
		}
	}

	bufA := make([]uint16, 0, 256)
	bufB := make([]uint16, 0, 256)
	for _, op := range ops {
		for _, tgt := range targets {
			got := FilterFloat64(op, &col, tgt, nil, bufA)
			want := filterFloat64DenseScalar(op, &col, tgt, bufB)
			if !slices.Equal(got, want) {
				t.Fatalf("FilterFloat64 op=%d tgt=%v: got %v, want %v", op, tgt, got, want)
			}
		}
	}
}

func TestFilterBytesAndNulls(t *testing.T) {
	var col Column
	col.Init(ColSpec{Name: "s", Type: TypeBytes})
	vals := []string{"apple", "apricot", "banana", "", "apple", "avocado"}
	for i := 0; i < 200; i++ {
		if i%11 == 0 {
			col.AppendNull()
		} else {
			col.AppendString(vals[i%len(vals)])
		}
	}

	eq := FilterBytesEQ(&col, []byte("apple"), nil, nil)
	for _, r := range eq {
		if col.IsNull(int(r)) || string(col.Bytes(int(r))) != "apple" {
			t.Fatalf("bad FilterBytesEQ row %d", r)
		}
	}

	pref := FilterBytesPrefix(&col, []byte("ap"), nil, nil)
	if len(pref) <= len(eq) {
		t.Fatalf("expected prefix 'ap' to match more than 'apple'")
	}
	for _, r := range pref {
		if col.IsNull(int(r)) || !bytes.HasPrefix(col.Bytes(int(r)), []byte("ap")) {
			t.Fatalf("bad FilterBytesPrefix row %d", r)
		}
	}

	// FilterIsNull + FilterNotNull partition [0, Rows) completely.
	isNull := FilterIsNull(&col, nil, nil)
	notNull := FilterNotNull(&col, nil, nil)
	if len(isNull)+len(notNull) != col.Rows {
		t.Fatalf("null partition mismatch: %d + %d != %d", len(isNull), len(notNull), col.Rows)
	}
	if got := CountNonNull(&col, nil); got != int64(len(notNull)) {
		t.Fatalf("CountNonNull=%d want %d", got, len(notNull))
	}
	if got := CountNonNull(&col, pref); got != int64(len(pref)) {
		t.Fatalf("CountNonNull(pref)=%d want %d", got, len(pref))
	}
}

func TestAggregatesOverflowAndMinMax(t *testing.T) {
	// 1. Standard dense sum + minmax parity with scalar.
	var col Column
	col.Init(ColSpec{Name: "x", Type: TypeInt64})
	for i := 0; i < 1031; i++ {
		col.AppendInt64(int64(i*7 - 3000))
	}
	gotSum, gotCnt, gotOv := SumInt64(&col, nil)
	wantSum, wantCnt, wantOv := sumInt64DenseScalar(&col)
	if gotSum != wantSum || gotCnt != wantCnt || gotOv != wantOv {
		t.Fatalf("SumInt64: got (%d,%d,%v) want (%d,%d,%v)", gotSum, gotCnt, gotOv, wantSum, wantCnt, wantOv)
	}
	gMin, gMax, gCnt := MinMaxInt64(&col, nil)
	wMin, wMax, wCnt := minMaxInt64DenseScalar(&col)
	if gMin != wMin || gMax != wMax || gCnt != wCnt {
		t.Fatalf("MinMaxInt64: got (%d,%d,%d) want (%d,%d,%d)", gMin, gMax, gCnt, wMin, wMax, wCnt)
	}

	// 2. Positive overflow detection.
	col.Reset()
	for i := 0; i < 16; i++ {
		col.AppendInt64(math.MaxInt64 / 4)
	}
	_, _, ov := SumInt64(&col, nil)
	if !ov {
		t.Fatal("expected positive overflow in SumInt64")
	}

	// 3. Negative overflow detection.
	col.Reset()
	for i := 0; i < 16; i++ {
		col.AppendInt64(math.MinInt64 / 4)
	}
	_, _, ov = SumInt64(&col, nil)
	if !ov {
		t.Fatal("expected negative overflow in SumInt64")
	}

	// 4. Huge values that cancel out (must NOT report overflow!).
	col.Reset()
	for i := 0; i < 16; i++ {
		if i%2 == 0 {
			col.AppendInt64(math.MaxInt64)
		} else {
			col.AppendInt64(math.MinInt64)
		}
	}
	sum, cnt, ov := SumInt64(&col, nil)
	if ov || cnt != 16 || sum != -8 {
		t.Fatalf("canceling extremes: got (%d,%d,%v) want (-8,16,false)", sum, cnt, ov)
	}

	// 5. All-null MinMax returns (0, 0, 0).
	col.Reset()
	for i := 0; i < 10; i++ {
		col.AppendNull()
	}
	mn, mx, c := MinMaxInt64(&col, nil)
	if mn != 0 || mx != 0 || c != 0 {
		t.Fatalf("all-null MinMax: got (%d,%d,%d) want (0,0,0)", mn, mx, c)
	}

	// 6. SumFloat64 parity.
	var fcol Column
	fcol.Init(ColSpec{Name: "f", Type: TypeFloat64})
	for i := 0; i < 515; i++ {
		fcol.AppendFloat64(float64(i) * 0.25)
	}
	fSum, fCnt := SumFloat64(&fcol, nil)
	wFSum, wFCnt := sumFloat64DenseScalar(&fcol)
	if fCnt != wFCnt || math.Abs(fSum-wFSum) > 1e-9 {
		t.Fatalf("SumFloat64: got (%v,%d) want (%v,%d)", fSum, fCnt, wFSum, wFCnt)
	}

	// 7. Manually constructed column with Rows > MaxBatchRows must still detect overflow.
	large := Column{
		Name: "big",
		Type: TypeInt64,
		Rows: 16384,
		I64:  make([]int64, 16384),
	}
	for i := range large.I64 {
		large.I64[i] = int64(1) << 49 // < 2^50 per element, but 16384 * 2^49 == 2^63 -> overflow!
	}
	_, _, ov = SumInt64(&large, nil)
	if !ov {
		t.Fatal("expected overflow in SumInt64 for manually constructed 16384-row column")
	}
}

func TestHashColumn64DeterministicAndComposite(t *testing.T) {
	var c1, c2 Column
	c1.Init(ColSpec{Name: "a", Type: TypeInt64})
	c2.Init(ColSpec{Name: "b", Type: TypeFloat64})
	for i := 0; i < 131; i++ {
		c1.AppendInt64(int64(i*17 - 50))
		c2.AppendFloat64(float64(i))
	}

	hSIMD := HashColumn64(&c1, nil, nil)
	hScalar := make([]uint64, c1.Rows)
	hashInt64DenseScalar(c1.I64[:c1.Rows], hScalar)
	if !slices.Equal(hSIMD, hScalar) {
		t.Fatalf("HashColumn64 SIMD vs scalar mismatch")
	}

	// Canonical float64: -0.0 and +0.0 must hash identically.
	var fz Column
	fz.Init(ColSpec{Name: "z", Type: TypeFloat64})
	negZero := math.Copysign(0, -1)
	fz.AppendFloat64(0.0)
	fz.AppendFloat64(negZero)
	fz.AppendFloat64(math.NaN())
	fz.AppendFloat64(math.Float64frombits(0x7ff8000000000099))
	hf := HashColumn64(&fz, nil, nil)
	if hf[0] != hf[1] {
		t.Fatalf("-0.0 and +0.0 hashed differently: %x vs %x", hf[0], hf[1])
	}
	if hf[2] != hf[3] {
		t.Fatalf("NaNs hashed differently: %x vs %x", hf[2], hf[3])
	}

	// Composite multi-column hash changes when second column is mixed.
	before := slices.Clone(hSIMD)
	after := HashColumn64(&c2, nil, hSIMD)
	if slices.Equal(before, after) {
		t.Fatal("mixing second column did not change hashes")
	}
}

func TestStripeRoundTripAllEncodingsAndZeroAllocWarmDecode(t *testing.T) {
	const rows = 517 // non-multiple of 64 to exercise tail bits!
	specs := []ColSpec{
		{Name: "seq_id", Type: TypeInt64},            // DeltaFOR (delta mode)
		{Name: "clustered_fk", Type: TypeInt64},      // DeltaFOR (FOR mode)
		{Name: "const_i64", Type: TypeInt64},         // Const
		{Name: "rle_i64", Type: TypeInt64},           // RLE
		{Name: "extreme_i64", Type: TypeInt64},       // MinInt64/MaxInt64 wrap deltas
		{Name: "all_null_i64", Type: TypeInt64},      // AllNull
		{Name: "price", Type: TypeDecimal, Scale: 4}, // Decimal + nulls
		{Name: "metric", Type: TypeFloat64},          // Float64 + NaN + -0.0 + nulls
		{Name: "flag", Type: TypeBool},               // Bool + nulls
		{Name: "const_bool", Type: TypeBool},         // Const bool
		{Name: "region", Type: TypeBytes},            // Dict encoded
		{Name: "const_str", Type: TypeBytes},         // Const bytes
		{Name: "payload_json", Type: TypeBytes},      // LZ4 encoded JSON
		{Name: "dyn", Type: TypeDynamic},             // Dynamic heterogeneous
	}

	src := GetBatch()
	defer PutBatch(src)
	src.ResetSchema(specs...)
	src.Rows = rows

	regions := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-northeast-1"}
	rng := rand.New(rand.NewPCG(42, 99))

	for i := 0; i < rows; i++ {
		src.Cols[0].AppendInt64(1_000_000 + int64(i)*10 + rng.Int64N(5))
		src.Cols[1].AppendInt64(50_000 + rng.Int64N(500))
		src.Cols[2].AppendInt64(777)
		src.Cols[3].AppendInt64(int64(i / 64))
		switch i % 4 {
		case 0:
			src.Cols[4].AppendInt64(math.MinInt64)
		case 1:
			src.Cols[4].AppendInt64(math.MaxInt64)
		case 2:
			src.Cols[4].AppendInt64(0)
		default:
			src.Cols[4].AppendInt64(-1)
		}
		src.Cols[5].AppendNull()
		if i%13 == 0 {
			src.Cols[6].AppendNull()
		} else {
			src.Cols[6].AppendDecimal(int64(1999 + i*3))
		}
		switch {
		case i%17 == 0:
			src.Cols[7].AppendNull()
		case i%29 == 0:
			src.Cols[7].AppendFloat64(math.NaN())
		case i%31 == 0:
			src.Cols[7].AppendFloat64(math.Copysign(0, -1))
		default:
			src.Cols[7].AppendFloat64(float64(i) * 1.125)
		}
		if i%19 == 0 {
			src.Cols[8].AppendNull()
		} else {
			src.Cols[8].AppendBool(i%3 == 0)
		}
		src.Cols[9].AppendBool(true)
		if i%23 == 0 {
			src.Cols[10].AppendNull()
		} else {
			src.Cols[10].AppendString(regions[i%len(regions)])
		}
		src.Cols[11].AppendString("constant-tenant")
		src.Cols[12].AppendString(fmt.Sprintf(`{"event":"purchase","region":%q,"seq":%d,"ok":true}`, regions[i%len(regions)], i))

		switch i % 6 {
		case 0:
			src.Cols[13].AppendDynamicNull()
		case 1:
			src.Cols[13].AppendDynamicBool(i%2 == 0)
		case 2:
			src.Cols[13].AppendDynamicInt64(int64(i) * -11)
		case 3:
			src.Cols[13].AppendDynamicFloat64(float64(i) * 0.75)
		case 4:
			src.Cols[13].AppendDynamicBytes([]byte("dyn-bytes"))
		case 5:
			src.Cols[13].AppendDynamicJSON([]byte(`{"k":1}`))
		}
	}

	encoded, err := EncodeBatch(nil, src)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}

	dst := GetBatch()
	defer PutBatch(dst)
	if err := DecodeBatchInto(dst, encoded); err != nil {
		t.Fatalf("DecodeBatchInto: %v", err)
	}

	assertBatchesEqual(t, src, dst)

	// Warm decode MUST be 0 B/op, 0 allocs/op!
	allocs := testing.AllocsPerRun(50, func() {
		if err := DecodeBatchInto(dst, encoded); err != nil {
			t.Fatalf("warm DecodeBatchInto: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm DecodeBatchInto allocated %.2f allocs/op, want 0", allocs)
	}
}

func TestStripeEmptyBatchRoundTrip(t *testing.T) {
	src := GetBatch()
	defer PutBatch(src)
	src.ResetSchema(ColSpec{Name: "id", Type: TypeInt64}, ColSpec{Name: "s", Type: TypeBytes})
	src.Rows = 0

	enc, err := EncodeBatch(nil, src)
	if err != nil {
		t.Fatalf("EncodeBatch empty: %v", err)
	}
	dst := GetBatch()
	defer PutBatch(dst)
	if err := DecodeBatchInto(dst, enc); err != nil {
		t.Fatalf("DecodeBatchInto empty: %v", err)
	}
	assertBatchesEqual(t, src, dst)
}

func TestStripeFailClosedCorruption(t *testing.T) {
	src := GetBatch()
	defer PutBatch(src)
	src.ResetSchema(
		ColSpec{Name: "id", Type: TypeInt64},
		ColSpec{Name: "tag", Type: TypeBytes},
	)
	src.Rows = 16
	for i := 0; i < 16; i++ {
		src.Cols[0].AppendInt64(int64(i * 100))
		src.Cols[1].AppendString("alpha")
	}
	encoded, err := EncodeBatch(nil, src)
	if err != nil {
		t.Fatal(err)
	}

	dst := GetBatch()
	defer PutBatch(dst)

	// 1. Every truncation fails closed.
	for cut := 0; cut < len(encoded); cut++ {
		if err := DecodeBatchInto(dst, encoded[:cut]); err == nil {
			t.Fatalf("truncated at %d/%d unexpectedly succeeded", cut, len(encoded))
		}
	}

	// 2. Trailing garbage fails closed (CRC mismatch).
	withGarbage := append(slices.Clone(encoded), 0x00)
	if err := DecodeBatchInto(dst, withGarbage); err == nil {
		t.Fatal("trailing garbage unexpectedly succeeded")
	}

	// 3. Single-bit flip anywhere fails closed.
	for pos := 0; pos < len(encoded); pos++ {
		corrupt := slices.Clone(encoded)
		corrupt[pos] ^= 0x01
		if err := DecodeBatchInto(dst, corrupt); err == nil {
			t.Fatalf("bit flip at byte %d unexpectedly succeeded", pos)
		}
	}

	// 4. Bad magic, bad version, bad flags, rows > MaxBatchRows.
	badMagic := slices.Clone(encoded)
	badMagic[0] = 'X'
	if err := DecodeBatchInto(dst, badMagic); !errors.Is(err, ErrBadMagic) {
		t.Fatalf("expected ErrBadMagic, got %v", err)
	}

	for _, unsupportedVer := range []uint8{0, StripeVersion + 1, 99} {
		badVer := slices.Clone(encoded)
		badVer[4] = unsupportedVer
		binary.LittleEndian.PutUint32(badVer[12:16], computeStripeCRC(badVer))
		if err := DecodeBatchInto(dst, badVer); !errors.Is(err, ErrBadVersion) {
			t.Fatalf("version %d: expected ErrBadVersion, got %v", unsupportedVer, err)
		}
	}

	badFlags := slices.Clone(encoded)
	badFlags[5] = 1
	if err := DecodeBatchInto(dst, badFlags); !errors.Is(err, ErrBadFlags) {
		t.Fatalf("expected ErrBadFlags, got %v", err)
	}

	tooManyRows := slices.Clone(encoded)
	binary.LittleEndian.PutUint32(tooManyRows[8:12], MaxBatchRows+1)
	binary.LittleEndian.PutUint32(tooManyRows[12:16], computeStripeCRC(tooManyRows))
	if err := DecodeBatchInto(dst, tooManyRows); !errors.Is(err, ErrBoundsExceeded) {
		t.Fatalf("expected ErrBoundsExceeded, got %v", err)
	}
}

func buildCraftedStripe(rows uint32, cols ...struct {
	name    string
	colType ColType
	enc     Encoding
	flags   uint8
	scale   int8
	payload []byte
}) []byte {
	var buf []byte
	buf = append(buf, StripeMagic[0], StripeMagic[1], StripeMagic[2], StripeMagic[3], StripeVersion, 0)
	buf = binary.LittleEndian.AppendUint16(buf, uint16(len(cols)))
	buf = binary.LittleEndian.AppendUint32(buf, rows)
	buf = binary.LittleEndian.AppendUint32(buf, 0) // CRC placeholder
	for _, c := range cols {
		buf = binary.LittleEndian.AppendUint16(buf, uint16(len(c.name)))
		buf = append(buf, c.name...)
		buf = append(buf, uint8(c.colType), uint8(c.enc), c.flags, byte(c.scale))
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(c.payload)))
		buf = append(buf, c.payload...)
	}
	binary.LittleEndian.PutUint32(buf[12:16], computeStripeCRC(buf))
	return buf
}

func TestStripeCraftedValidCRCEdgeCases(t *testing.T) {
	type craftedCol = struct {
		name    string
		colType ColType
		enc     Encoding
		flags   uint8
		scale   int8
		payload []byte
	}
	dst := GetBatch()
	defer PutBatch(dst)

	// 1. EncDict with dictCountU32 = 0xFFFFFFFF (-1 on 32-bit int32) must fail closed, never panic.
	{
		var p []byte
		p = binary.LittleEndian.AppendUint32(p, 0xFFFFFFFF) // dictCountU32
		p = binary.LittleEndian.AppendUint32(p, 0)          // dictArenaLenU32
		p = append(p, 0)                                    // bw
		stream := buildCraftedStripe(1, craftedCol{
			name: "s", colType: TypeBytes, enc: EncDict, flags: colFlagAllValid, payload: p,
		})
		if err := DecodeBatchInto(dst, stream); !errors.Is(err, ErrCorruptStream) {
			t.Fatalf("EncDict 0xFFFFFFFF: got %v, want ErrCorruptStream", err)
		}
		if dst.Rows != 0 {
			t.Fatalf("dst.Rows=%d after failed decode, want 0", dst.Rows)
		}
	}

	// 2. EncRLE int64 & float64 with runsU32 = 0x80000001 (negative on 32-bit) must fail closed.
	for _, ct := range []ColType{TypeInt64, TypeFloat64} {
		var p []byte
		p = binary.LittleEndian.AppendUint32(p, 0x80000001)
		p = append(p, make([]byte, 10)...)
		stream := buildCraftedStripe(4, craftedCol{
			name: "x", colType: ct, enc: EncRLE, flags: colFlagAllValid, payload: p,
		})
		if err := DecodeBatchInto(dst, stream); !errors.Is(err, ErrCorruptStream) {
			t.Fatalf("EncRLE %v 0x80000001: got %v, want ErrCorruptStream", ct, err)
		}
	}

	// 3. EncDeltaFOR bit-width 63 round-trip (both FOR and DeltaFOR).
	{
		b := GetBatch()
		defer PutBatch(b)
		b.ResetSchema(ColSpec{Name: "bw63_for", Type: TypeInt64}, ColSpec{Name: "bw63_delta", Type: TypeInt64})
		b.Rows = 17
		const vHi = int64((uint64(1) << 62) + 12345) // span = 2^62 + 12345 -> bits.Len64 = 63
		for i := 0; i < 17; i++ {
			if i%2 == 0 {
				b.Cols[0].AppendInt64(0)
			} else {
				b.Cols[0].AppendInt64(vHi)
			}
			b.Cols[1].AppendInt64(int64(i) * (int64(1) << 58))
		}
		enc, err := EncodeBatch(nil, b)
		if err != nil {
			t.Fatalf("EncodeBatch bw63: %v", err)
		}
		if err := DecodeBatchInto(dst, enc); err != nil {
			t.Fatalf("DecodeBatchInto bw63: %v", err)
		}
		assertBatchesEqual(t, b, dst)
	}

	// 4. EncDict with dictCount = MaxBatchRows (4096) and out-of-range index.
	{
		const rows = MaxBatchRows
		var p []byte
		p = binary.LittleEndian.AppendUint32(p, rows)
		p = binary.LittleEndian.AppendUint32(p, rows*2)
		for i := 0; i < rows; i++ {
			var entry [2]byte
			entry[0] = byte('a' + (i / 256))
			entry[1] = byte(i)
			p = binary.LittleEndian.AppendUint64(p, CanonicalHash64(entry[:]))
		}
		for i := 0; i < rows; i++ {
			p = binary.LittleEndian.AppendUint32(p, 2)
		}
		for i := 0; i < rows; i++ {
			p = append(p, byte('a'+(i/256)), byte(i))
		}
		p = append(p, 13) // 13 bits allows values up to 8191 >= 4096
		indices := make([]uint32, rows)
		indices[rows-1] = rows // out of bounds!
		p = packUint32(p, indices, 13)
		stream := buildCraftedStripe(rows, craftedCol{
			name: "d", colType: TypeBytes, enc: EncDict, flags: colFlagAllValid, payload: p,
		})
		if err := DecodeBatchInto(dst, stream); !errors.Is(err, ErrCorruptStream) {
			t.Fatalf("EncDict OOB index: got %v, want ErrCorruptStream", err)
		}
	}

	// 5. EncLZ4 wrapping TypeDynamic with out-of-bounds Words ref must fail closed.
	{
		var raw []byte
		raw = binary.LittleEndian.AppendUint32(raw, 4)             // arenaLen = 4
		raw = append(raw, uint8(DynBytes))                         // kind = DynBytes
		raw = binary.LittleEndian.AppendUint64(raw, PackRef(2, 5)) // off=2, len=5 > arenaLen(4)!
		raw = append(raw, 'a', 'b', 'c', 'd')
		comp := make([]byte, lz4.CompressBlockBound(len(raw)))
		n, err := lz4.CompressBlock(raw, comp, nil)
		if err != nil || n == 0 {
			// Ensure compressible enough by repeating
			raw = raw[:0]
			raw = binary.LittleEndian.AppendUint32(raw, 64)
			raw = append(raw, uint8(DynBytes))
			raw = binary.LittleEndian.AppendUint64(raw, PackRef(60, 10)) // OOB!
			raw = append(raw, bytes.Repeat([]byte{'z'}, 64)...)
			comp = make([]byte, lz4.CompressBlockBound(len(raw)))
			n, err = lz4.CompressBlock(raw, comp, nil)
			if err != nil || n == 0 {
				t.Fatalf("lz4 compress failed: n=%d err=%v", n, err)
			}
		}
		var lz4Payload []byte
		lz4Payload = binary.LittleEndian.AppendUint32(lz4Payload, uint32(len(raw)))
		lz4Payload = append(lz4Payload, comp[:n]...)
		stream := buildCraftedStripe(1, craftedCol{
			name: "dyn", colType: TypeDynamic, enc: EncLZ4, flags: colFlagAllValid, payload: lz4Payload,
		})
		if err := DecodeBatchInto(dst, stream); !errors.Is(err, ErrCorruptStream) {
			t.Fatalf("EncLZ4 TypeDynamic OOB ref: got %v, want ErrCorruptStream", err)
		}
	}

	// 6. TypeDynamic with colFlagAllValid + Kinds[0] = DynNull must fail closed.
	{
		var raw []byte
		raw = binary.LittleEndian.AppendUint32(raw, 0)
		raw = append(raw, uint8(DynNull))
		raw = binary.LittleEndian.AppendUint64(raw, 0)
		stream := buildCraftedStripe(1, craftedCol{
			name: "dyn", colType: TypeDynamic, enc: EncRaw, flags: colFlagAllValid, payload: raw,
		})
		if err := DecodeBatchInto(dst, stream); !errors.Is(err, ErrCorruptStream) {
			t.Fatalf("TypeDynamic non-null DynNull: got %v, want ErrCorruptStream", err)
		}
	}

	// 7. Partial decode failure on col 1 must reset dst (no torn state from col 0).
	{
		var p0 []byte
		p0 = binary.LittleEndian.AppendUint64(p0, 42)
		stream := buildCraftedStripe(4,
			craftedCol{name: "ok", colType: TypeInt64, enc: EncConst, flags: colFlagAllValid, payload: p0},
			craftedCol{name: "bad", colType: TypeInt64, enc: EncConst, flags: colFlagAllValid, payload: []byte{1, 2}}, // truncated!
		)
		if err := DecodeBatchInto(dst, stream); !errors.Is(err, ErrCorruptStream) {
			t.Fatalf("partial failure: got %v, want ErrCorruptStream", err)
		}
		if dst.Rows != 0 {
			t.Fatalf("dst.Rows=%d after partial failure, want 0", dst.Rows)
		}
	}
}

func TestStripeDeltaFORWithNullsAndDynamicSetNull(t *testing.T) {
	b := GetBatch()
	defer PutBatch(b)
	b.ResetSchema(
		ColSpec{Name: "ts", Type: TypeInt64},
		ColSpec{Name: "dyn", Type: TypeDynamic},
	)
	const rows = MaxBatchRows
	b.Rows = rows
	ts := int64(1730000000000)
	for i := 0; i < rows; i++ {
		if i == 0 || i%257 == 0 {
			b.Cols[0].AppendNull()
		} else {
			ts += int64(10 + (i % 7))
			b.Cols[0].AppendInt64(ts)
		}
		b.Cols[1].AppendDynamicInt64(int64(i))
	}
	// Mark a previously populated dynamic cell as NULL via SetNull.
	b.Cols[1].SetNull(5)

	enc, err := EncodeBatch(nil, b)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}
	// Verify nullable monotonic int64 still compresses tightly via DeltaFOR
	// (raw int64 alone is 32,768 B + 512 B nulls; DeltaFOR should be < 5 KB for col 0).
	dst := GetBatch()
	defer PutBatch(dst)
	if err := DecodeBatchInto(dst, enc); err != nil {
		t.Fatalf("DecodeBatchInto: %v", err)
	}
	assertBatchesEqual(t, b, dst)
	if !dst.Cols[1].IsNull(5) || dst.Cols[1].DynamicKindAt(5) != DynNull {
		t.Fatalf("SetNull on TypeDynamic row 5 did not round-trip as DynNull")
	}
	// Also test just the nullable ts column size directly.
	tsOnly := GetBatch()
	defer PutBatch(tsOnly)
	tsOnly.ResetSchema(ColSpec{Name: "ts", Type: TypeInt64})
	tsOnly.Rows = rows
	ts = 1730000000000
	for i := 0; i < rows; i++ {
		if i == 0 || i%257 == 0 {
			tsOnly.Cols[0].AppendNull()
		} else {
			ts += int64(10 + (i % 7))
			tsOnly.Cols[0].AppendInt64(ts)
		}
	}
	tsEnc, err := EncodeBatch(nil, tsOnly)
	if err != nil {
		t.Fatal(err)
	}
	if len(tsEnc) > 5000 {
		t.Fatalf("nullable monotonic int64 encoded to %d B (expected < 5000 B with DeltaFOR)", len(tsEnc))
	}
}

func TestStripeCompressionRatioVsJSON(t *testing.T) {
	type eventRow struct {
		ID        int64  `json:"id"`
		Timestamp int64  `json:"ts"`
		AccountID int64  `json:"account_id"`
		Region    string `json:"region"`
		Status    string `json:"status"`
		Amount    int64  `json:"amount_cents"`
		Active    bool   `json:"active"`
	}

	const rows = MaxBatchRows
	regions := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-southeast-1"}
	statuses := []string{"completed", "pending", "settled", "refunded"}
	rng := rand.New(rand.NewPCG(7, 13))

	b := GetBatch()
	defer PutBatch(b)
	b.ResetSchema(
		ColSpec{Name: "id", Type: TypeInt64},
		ColSpec{Name: "ts", Type: TypeInt64},
		ColSpec{Name: "account_id", Type: TypeInt64},
		ColSpec{Name: "region", Type: TypeBytes},
		ColSpec{Name: "status", Type: TypeBytes},
		ColSpec{Name: "amount_cents", Type: TypeDecimal, Scale: 2},
		ColSpec{Name: "active", Type: TypeBool},
	)
	b.Rows = rows

	var jsonTotal int
	ts := int64(1730000000000)
	for i := 0; i < rows; i++ {
		id := int64(10_000_000 + i)
		ts += rng.Int64N(250) + 1
		acct := int64(100_000 + rng.Int64N(1000))
		reg := regions[i%len(regions)]
		st := statuses[rng.IntN(len(statuses))]
		amt := int64(100 + rng.Int64N(50_000))
		act := i%5 != 0

		b.Cols[0].AppendInt64(id)
		b.Cols[1].AppendInt64(ts)
		b.Cols[2].AppendInt64(acct)
		b.Cols[3].AppendString(reg)
		b.Cols[4].AppendString(st)
		b.Cols[5].AppendDecimal(amt)
		b.Cols[6].AppendBool(act)

		rawJSON, err := vibejson.Marshal(&eventRow{
			ID:        id,
			Timestamp: ts,
			AccountID: acct,
			Region:    reg,
			Status:    st,
			Amount:    amt,
			Active:    act,
		})
		if err != nil {
			t.Fatal(err)
		}
		jsonTotal += len(rawJSON) + 1 // NDJSON newline
	}

	stripeBytes, err := EncodeBatch(nil, b)
	if err != nil {
		t.Fatal(err)
	}

	rawInt64Bytes := rows * 8 * 4 // 4 int64/decimal columns
	ratioVsJSON := float64(jsonTotal) / float64(len(stripeBytes))
	t.Logf("4096-row analytical batch: JSON=%d B, VCSB=%d B (%.2fx smaller than JSON; 4x raw int64 alone=%d B)",
		jsonTotal, len(stripeBytes), ratioVsJSON, rawInt64Bytes)
	if ratioVsJSON < 5.0 {
		t.Fatalf("expected >=5x compression vs JSON, got %.2fx", ratioVsJSON)
	}
}

func FuzzStripeBatchCodec(f *testing.F) {
	// Seed with valid encoded batches.
	b := GetBatch()
	b.ResetSchema(
		ColSpec{Name: "id", Type: TypeInt64},
		ColSpec{Name: "f", Type: TypeFloat64},
		ColSpec{Name: "ok", Type: TypeBool},
		ColSpec{Name: "s", Type: TypeBytes},
		ColSpec{Name: "d", Type: TypeDynamic},
	)
	b.Rows = 8
	for i := 0; i < 8; i++ {
		b.Cols[0].AppendInt64(int64(i * 10))
		b.Cols[1].AppendFloat64(float64(i) * 1.5)
		b.Cols[2].AppendBool(i%2 == 0)
		b.Cols[3].AppendString("seed")
		b.Cols[4].AppendDynamicInt64(int64(i))
	}
	if seed, err := EncodeBatch(nil, b); err == nil {
		f.Add(seed)
	}
	PutBatch(b)
	f.Add([]byte("VCSB"))
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, data []byte) {
		dst := GetBatch()
		defer PutBatch(dst)

		// Must never panic on arbitrary input.
		if err := DecodeBatchInto(dst, data); err != nil {
			return
		}
		// If decode succeeded, re-encoding and decoding must round-trip cleanly.
		reEncoded, err := EncodeBatch(nil, dst)
		if err != nil {
			t.Fatalf("re-encode failed after valid decode: %v", err)
		}
		dst2 := GetBatch()
		defer PutBatch(dst2)
		if err := DecodeBatchInto(dst2, reEncoded); err != nil {
			t.Fatalf("re-decode failed: %v", err)
		}
		assertBatchesEqual(t, dst, dst2)
	})
}

func TestDictBytesMetadataAndHashParity(t *testing.T) {
	regions := []string{"us-east", "us-west", "eu-west", "eu-central", "ap-south", "ap-east", "sa-east", "ca-central"}
	const n = 256

	// 1. EncDict with NULLs: verify HasDict, DictBytes, and exact HashColumn64 parity.
	src := GetBatch()
	defer PutBatch(src)
	src.ResetSchema(ColSpec{Name: "region", Type: TypeBytes})
	for i := 0; i < n; i++ {
		if i%17 == 0 {
			src.Cols[0].AppendNull()
		} else {
			src.Cols[0].AppendString(regions[i%len(regions)])
		}
	}
	src.Rows = n

	encoded, err := EncodeBatch(nil, src)
	if err != nil {
		t.Fatalf("EncodeBatch(dict): %v", err)
	}
	dst := GetBatch()
	defer PutBatch(dst)
	if err := DecodeBatchInto(dst, encoded); err != nil {
		t.Fatalf("DecodeBatchInto(dict): %v", err)
	}
	col := &dst.Cols[0]
	if !col.HasDict() {
		t.Fatalf("expected EncDict decoded column to have HasDict() == true")
	}
	for i := 0; i < n; i++ {
		if col.IsNull(i) != src.Cols[0].IsNull(i) {
			t.Fatalf("row %d null mismatch", i)
		}
		if !col.IsNull(i) && string(col.DictBytes(col.DictCodes[i])) != string(src.Cols[0].Bytes(i)) {
			t.Fatalf("row %d DictBytes = %q, want %q", i, col.DictBytes(col.DictCodes[i]), src.Cols[0].Bytes(i))
		}
	}

	// Compare HashColumn64 (dense and filtered) against non-dict src.
	wantAll := HashColumn64(&src.Cols[0], nil, nil)
	gotAll := HashColumn64(col, nil, nil)
	for i := range wantAll {
		if gotAll[i] != wantAll[i] {
			t.Fatalf("HashColumn64 dense row %d = %#x, want %#x", i, gotAll[i], wantAll[i])
		}
	}
	sel := []uint16{0, 1, 5, 17, 34, 99, 128, 255}
	wantSel := HashColumn64(&src.Cols[0], sel, nil)
	gotSel := HashColumn64(col, sel, nil)
	for i := range wantSel {
		if gotSel[i] != wantSel[i] {
			t.Fatalf("HashColumn64 sel[%d] = %#x, want %#x", i, gotSel[i], wantSel[i])
		}
	}

	// 2. EncConst: verify HasDict() == true with 1 dict entry and hash parity.
	constSrc := GetBatch()
	defer PutBatch(constSrc)
	constSrc.ResetSchema(ColSpec{Name: "region", Type: TypeBytes})
	for i := 0; i < 64; i++ {
		constSrc.Cols[0].AppendString("constant-tag")
	}
	constSrc.Rows = 64
	constEnc, err := EncodeBatch(nil, constSrc)
	if err != nil {
		t.Fatalf("EncodeBatch(const): %v", err)
	}
	if err := DecodeBatchInto(dst, constEnc); err != nil {
		t.Fatalf("DecodeBatchInto(const): %v", err)
	}
	if !dst.Cols[0].HasDict() || len(dst.Cols[0].DictRefs) != 1 {
		t.Fatalf("expected EncConst HasDict=true len(DictRefs)=1, got HasDict=%v len=%d", dst.Cols[0].HasDict(), len(dst.Cols[0].DictRefs))
	}
	wantConst := HashColumn64(&constSrc.Cols[0], nil, nil)
	gotConst := HashColumn64(&dst.Cols[0], nil, nil)
	for i := range wantConst {
		if gotConst[i] != wantConst[i] {
			t.Fatalf("HashColumn64 const row %d = %#x, want %#x", i, gotConst[i], wantConst[i])
		}
	}

	// 3. EncRaw reusing dst: verify stale DictRefs/DictCodes are cleared.
	rawSrc := GetBatch()
	defer PutBatch(rawSrc)
	rawSrc.ResetSchema(ColSpec{Name: "region", Type: TypeBytes})
	for i := 0; i < 64; i++ {
		rawSrc.Cols[0].AppendString(fmt.Sprintf("unique-value-%04d", i))
	}
	rawSrc.Rows = 64
	rawEnc, err := EncodeBatch(nil, rawSrc)
	if err != nil {
		t.Fatalf("EncodeBatch(raw): %v", err)
	}
	if err := DecodeBatchInto(dst, rawEnc); err != nil {
		t.Fatalf("DecodeBatchInto(raw): %v", err)
	}
	if dst.Cols[0].HasDict() {
		t.Fatalf("expected EncRaw decoded column to clear HasDict()")
	}
}

func assertBatchesEqual(t *testing.T, want, got *Batch) {
	t.Helper()
	if got.Rows != want.Rows {
		t.Fatalf("Rows=%d want %d", got.Rows, want.Rows)
	}
	if len(got.Cols) != len(want.Cols) {
		t.Fatalf("Cols=%d want %d", len(got.Cols), len(want.Cols))
	}
	for c := range want.Cols {
		wc := &want.Cols[c]
		gc := &got.Cols[c]
		if gc.Name != wc.Name || gc.Type != wc.Type || gc.Scale != wc.Scale || gc.Rows != wc.Rows {
			t.Fatalf("col %d meta mismatch: got (%q,%v,%d,%d) want (%q,%v,%d,%d)",
				c, gc.Name, gc.Type, gc.Scale, gc.Rows, wc.Name, wc.Type, wc.Scale, wc.Rows)
		}
		for r := 0; r < wc.Rows; r++ {
			if gc.IsNull(r) != wc.IsNull(r) {
				t.Fatalf("col %d (%s) row %d null=%v want %v", c, wc.Name, r, gc.IsNull(r), wc.IsNull(r))
			}
			if wc.IsNull(r) {
				continue
			}
			switch wc.Type {
			case TypeInt64, TypeDecimal:
				if gc.Int64(r) != wc.Int64(r) {
					t.Fatalf("col %d (%s) row %d = %d want %d", c, wc.Name, r, gc.Int64(r), wc.Int64(r))
				}
			case TypeFloat64:
				if math.Float64bits(gc.Float64(r)) != math.Float64bits(wc.Float64(r)) {
					t.Fatalf("col %d (%s) row %d bits = %x want %x", c, wc.Name, r, math.Float64bits(gc.Float64(r)), math.Float64bits(wc.Float64(r)))
				}
			case TypeBool:
				if gc.Bool(r) != wc.Bool(r) {
					t.Fatalf("col %d (%s) row %d = %v want %v", c, wc.Name, r, gc.Bool(r), wc.Bool(r))
				}
			case TypeBytes:
				if !bytes.Equal(gc.Bytes(r), wc.Bytes(r)) {
					t.Fatalf("col %d (%s) row %d = %q want %q", c, wc.Name, r, gc.Bytes(r), wc.Bytes(r))
				}
			case TypeDynamic:
				wk := wc.DynamicKindAt(r)
				gk := gc.DynamicKindAt(r)
				if gk != wk {
					t.Fatalf("col %d (%s) row %d kind=%v want %v", c, wc.Name, r, gk, wk)
				}
				switch wk {
				case DynBool:
					if gc.DynamicBool(r) != wc.DynamicBool(r) {
						t.Fatalf("col %d row %d dyn bool mismatch", c, r)
					}
				case DynInt64:
					if gc.DynamicInt64(r) != wc.DynamicInt64(r) {
						t.Fatalf("col %d row %d dyn int64 mismatch", c, r)
					}
				case DynFloat64:
					if math.Float64bits(gc.DynamicFloat64(r)) != math.Float64bits(wc.DynamicFloat64(r)) {
						t.Fatalf("col %d row %d dyn float64 mismatch", c, r)
					}
				case DynBytes, DynJSON:
					if !bytes.Equal(gc.DynamicBytes(r), wc.DynamicBytes(r)) {
						t.Fatalf("col %d row %d dyn bytes mismatch", c, r)
					}
				}
			}
		}
	}
}

func TestAppendRowForEncodingRepeatedValues(t *testing.T) {
	var src, dst, decoded, ordinary Batch
	src.ResetSchema(ColSpec{Name: "v", Type: TypeBytes})
	for i := 0; i < 256; i++ {
		if i%29 == 0 {
			src.Cols[0].AppendNull()
		} else {
			src.Cols[0].AppendBytes(bytes.Repeat([]byte{byte(i/32 + 1)}, 128))
		}
		src.Rows++
	}
	dst.ResetSchemaFrom(&src)
	ordinary.ResetSchemaFrom(&src)
	for i := 0; i < src.Rows; i++ {
		if err := dst.AppendRowForEncoding(&src, i); err != nil {
			t.Fatal(err)
		}
		if err := ordinary.AppendRowFrom(&src, i); err != nil {
			t.Fatal(err)
		}
	}
	if len(dst.Cols[0].Arena) >= len(src.Cols[0].Arena) || len(ordinary.Cols[0].Arena) != len(src.Cols[0].Arena) {
		t.Fatal("unexpected arena sharing")
	}
	clear(src.Cols[0].Arena)
	raw, err := EncodeBatch(nil, &dst)
	if err != nil {
		t.Fatal(err)
	}
	if err := DecodeBatchInto(&decoded, raw); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < src.Rows; i++ {
		got, want := &decoded.Cols[0], &ordinary.Cols[0]
		if got.IsNull(i) != want.IsNull(i) || !got.IsNull(i) && !bytes.Equal(got.Bytes(i), want.Bytes(i)) {
			t.Fatalf("row %d changed", i)
		}
	}
}
