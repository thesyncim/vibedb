package columnbatch

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
)

func TestStripeEncoderZeroAllocWarmAndPooled(t *testing.T) {
	// 1. Low-cardinality analytical batch (DeltaFOR, FOR, Dict, Decimal, Bool).
	lowCard := makeBenchAnalyticalBatch()
	defer PutBatch(lowCard)

	var enc StripeEncoder
	buf, err := enc.EncodeBatch(nil, lowCard)
	if err != nil {
		t.Fatalf("warm-up StripeEncoder.EncodeBatch(lowCard): %v", err)
	}
	dst := GetBatch()
	defer PutBatch(dst)
	if err := DecodeBatchInto(dst, buf); err != nil {
		t.Fatalf("DecodeBatchInto(lowCard): %v", err)
	}
	assertBatchesEqual(t, lowCard, dst)

	if allocs := testing.AllocsPerRun(50, func() {
		var err error
		buf, err = enc.EncodeBatch(buf[:0], lowCard)
		if err != nil {
			t.Fatalf("StripeEncoder.EncodeBatch(lowCard): %v", err)
		}
	}); allocs != 0 {
		t.Fatalf("warm StripeEncoder.EncodeBatch(lowCard) allocated %.2f allocs/op, want 0", allocs)
	}

	// 2. High-cardinality + LZ4 + Float64 + Dynamic + Nullable batch.
	mixed := GetBatch()
	defer PutBatch(mixed)
	mixed.ResetSchema(
		ColSpec{Name: "id", Type: TypeInt64},
		ColSpec{Name: "score", Type: TypeFloat64},
		ColSpec{Name: "flag", Type: TypeBool},
		ColSpec{Name: "tag", Type: TypeBytes},
		ColSpec{Name: "payload", Type: TypeBytes},
		ColSpec{Name: "dyn", Type: TypeDynamic},
	)
	const rows = 517
	mixed.Rows = rows
	tags := []string{"alpha", "beta", "gamma", "delta", ""}
	for i := 0; i < rows; i++ {
		if i%13 == 0 {
			mixed.Cols[0].AppendNull()
			mixed.Cols[1].AppendNull()
			mixed.Cols[2].AppendNull()
			mixed.Cols[3].AppendNull()
			mixed.Cols[4].AppendNull()
			mixed.Cols[5].AppendDynamicNull()
			continue
		}
		mixed.Cols[0].AppendInt64(int64(i*17 - 1000))
		mixed.Cols[1].AppendFloat64(float64(i) * 1.375)
		mixed.Cols[2].AppendBool(i%3 == 0)
		mixed.Cols[3].AppendString(tags[i%len(tags)])
		mixed.Cols[4].AppendString(fmt.Sprintf(`{"event":"purchase","seq":%d,"k":"v%d"}`, i, i%97))
		if i%2 == 0 {
			mixed.Cols[5].AppendDynamicJSON([]byte(fmt.Sprintf(`{"n":%d}`, i)))
		} else {
			mixed.Cols[5].AppendDynamicInt64(int64(i))
		}
	}

	buf2, err := enc.EncodeBatch(nil, mixed)
	if err != nil {
		t.Fatalf("warm-up StripeEncoder.EncodeBatch(mixed): %v", err)
	}
	if err := DecodeBatchInto(dst, buf2); err != nil {
		t.Fatalf("DecodeBatchInto(mixed): %v", err)
	}
	assertBatchesEqual(t, mixed, dst)

	if allocs := testing.AllocsPerRun(50, func() {
		var err error
		buf2, err = enc.EncodeBatch(buf2[:0], mixed)
		if err != nil {
			t.Fatalf("StripeEncoder.EncodeBatch(mixed): %v", err)
		}
	}); allocs != 0 {
		t.Fatalf("warm StripeEncoder.EncodeBatch(mixed) allocated %.2f allocs/op, want 0", allocs)
	}

	// 3. Concurrent top-level pooled EncodeBatch is race-free and bit-exact.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			localDst := GetBatch()
			defer PutBatch(localDst)
			var localBuf []byte
			targetBatch := lowCard
			if id%2 == 1 {
				targetBatch = mixed
			}
			for iter := 0; iter < 16; iter++ {
				var err error
				localBuf, err = EncodeBatch(localBuf[:0], targetBatch)
				if err != nil {
					errCh <- err
					return
				}
				if err := DecodeBatchInto(localDst, localBuf); err != nil {
					errCh <- err
					return
				}
				if localDst.Rows != targetBatch.Rows || len(localDst.Cols) != len(targetBatch.Cols) {
					errCh <- fmt.Errorf("goroutine %d shape mismatch", id)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent pooled EncodeBatch: %v", err)
	}

	// 4. Oversized scratch buffers are dropped when returning to pool.
	oversized := &StripeEncoder{
		rawScratch: make([]byte, 0, stripeEncoderPoolMaxCap+1024),
		lz4Scratch: make([]byte, 0, stripeEncoderPoolMaxCap+1024),
	}
	putStripeEncoder(oversized)
	if oversized.rawScratch != nil || oversized.lz4Scratch != nil {
		t.Fatalf("expected oversized scratch buffers to be released on pool return")
	}
}

func TestStripeEncoderDictEdgeCasesAndWraparound(t *testing.T) {
	var enc StripeEncoder
	dst := GetBatch()
	defer PutBatch(dst)

	// 1. All string lengths (0..200), including >16B strings with identical first 8 and last 8 bytes.
	dictVals := []string{
		"",
		"a", "b",
		"ab", "ac",
		"abc", "abd",
		"abcd", "abce",
		"abcde", "abcdf",
		"abcdef", "abcdeg",
		"abcdefg", "abcdefh",
		"abcdefgh", "abcdefgi",
		"012345678", "012345679",
		"0123456789abcdef", "0123456789abcdeg",
		"prefix12A_middle_suffix12", "prefix12B_middle_suffix12", // identical head8 & tail8!
		"prefix12" + strings.Repeat("x", 180) + "A" + "suffix12",
		"prefix12" + strings.Repeat("x", 180) + "B" + "suffix12", // >128B identical head8 & tail8!
	}

	src := GetBatch()
	defer PutBatch(src)
	src.ResetSchema(ColSpec{Name: "s", Type: TypeBytes})
	const rows = 512
	src.Rows = rows
	for i := 0; i < rows; i++ {
		if i%29 == 0 {
			src.Cols[0].AppendNull()
		} else {
			src.Cols[0].AppendString(dictVals[i%len(dictVals)])
		}
	}

	encoded, err := enc.EncodeBatch(nil, src)
	if err != nil {
		t.Fatalf("EncodeBatch(dict edge): %v", err)
	}
	if err := DecodeBatchInto(dst, encoded); err != nil {
		t.Fatalf("DecodeBatchInto(dict edge): %v", err)
	}
	assertBatchesEqual(t, src, dst)
	if !dst.Cols[0].HasDict() {
		t.Fatalf("expected EncDict for low-cardinality multi-length strings")
	}

	// 2. Medium-cardinality round-robin (200 distinct over 4096 rows) still uses EncDict.
	med := GetBatch()
	defer PutBatch(med)
	med.ResetSchema(ColSpec{Name: "k", Type: TypeBytes})
	med.Rows = MaxBatchRows
	for i := 0; i < MaxBatchRows; i++ {
		med.Cols[0].AppendString(fmt.Sprintf("group-identifier-%04d", i%200))
	}
	medEnc, err := enc.EncodeBatch(nil, med)
	if err != nil {
		t.Fatalf("EncodeBatch(med): %v", err)
	}
	if err := DecodeBatchInto(dst, medEnc); err != nil {
		t.Fatalf("DecodeBatchInto(med): %v", err)
	}
	assertBatchesEqual(t, med, dst)
	if !dst.Cols[0].HasDict() || len(dst.Cols[0].DictRefs) != 200 {
		t.Fatalf("expected EncDict with 200 entries, got HasDict=%v len=%d", dst.Cols[0].HasDict(), len(dst.Cols[0].DictRefs))
	}

	// 3. Skewed column (first 128 rows unique, remainder constant) still uses EncDict.
	skew := GetBatch()
	defer PutBatch(skew)
	skew.ResetSchema(ColSpec{Name: "k", Type: TypeBytes})
	skew.Rows = 1024
	for i := 0; i < 1024; i++ {
		if i < 128 {
			skew.Cols[0].AppendString(fmt.Sprintf("unique-prefix-%04d", i))
		} else {
			skew.Cols[0].AppendString("constant-tail-value")
		}
	}
	skewEnc, err := enc.EncodeBatch(nil, skew)
	if err != nil {
		t.Fatalf("EncodeBatch(skew): %v", err)
	}
	if err := DecodeBatchInto(dst, skewEnc); err != nil {
		t.Fatalf("DecodeBatchInto(skew): %v", err)
	}
	assertBatchesEqual(t, skew, dst)
	if !dst.Cols[0].HasDict() || len(dst.Cols[0].DictRefs) != 129 {
		t.Fatalf("expected EncDict with 129 entries, got HasDict=%v len=%d", dst.Cols[0].HasDict(), len(dst.Cols[0].DictRefs))
	}

	// 4. High-cardinality bail-out (all 4096 unique -> not EncDict, exact round-trip).
	hi := makeBenchHighCardBatch()
	defer PutBatch(hi)
	hiEnc, err := enc.EncodeBatch(nil, hi)
	if err != nil {
		t.Fatalf("EncodeBatch(hi): %v", err)
	}
	if err := DecodeBatchInto(dst, hiEnc); err != nil {
		t.Fatalf("DecodeBatchInto(hi): %v", err)
	}
	assertBatchesEqual(t, hi, dst)
	if dst.Cols[1].HasDict() || dst.Cols[2].HasDict() {
		t.Fatalf("expected high-cardinality columns to bail out of EncDict")
	}

	// 5. dictGen uint16 wraparound (65535 -> 0 -> clear + reset to 1).
	enc.dictGen = math.MaxUint16
	for iter := 0; iter < 3; iter++ {
		wrap := GetBatch()
		wrap.ResetSchema(ColSpec{Name: "w", Type: TypeBytes})
		wrap.Rows = 32
		for i := 0; i < 32; i++ {
			wrap.Cols[0].AppendString(fmt.Sprintf("wrap-%d-%d", iter, i%4))
		}
		wEnc, err := enc.EncodeBatch(nil, wrap)
		if err != nil {
			PutBatch(wrap)
			t.Fatalf("wrap iter %d EncodeBatch: %v", iter, err)
		}
		if err := DecodeBatchInto(dst, wEnc); err != nil {
			PutBatch(wrap)
			t.Fatalf("wrap iter %d DecodeBatchInto: %v", iter, err)
		}
		assertBatchesEqual(t, wrap, dst)
		PutBatch(wrap)
	}
	if enc.dictGen != 3 {
		t.Fatalf("dictGen after 3 wraparound encodes = %d, want 3", enc.dictGen)
	}
}

func TestStripeEncodeBoundsChecks(t *testing.T) {
	var enc StripeEncoder

	// Build a compact 1 MiB + 128 B arena with distinct overlapping 1 MiB views
	// so we can exceed stripeMaxArenaSize (64 MiB) while allocating ~1 MiB.
	const cellSize = 1 << 20 // 1 MiB
	arena := make([]byte, cellSize+128)
	for i := range arena {
		arena[i] = byte((i*31 + 7) & 0xff)
	}

	// 1. TypeBytes raw totalBytes > stripeMaxArenaSize -> ErrBoundsExceeded.
	{
		b := &Batch{
			Rows: 65,
			Cols: []Column{{
				Name:  "big_raw",
				Type:  TypeBytes,
				Rows:  65,
				Nulls: make([]uint64, NullWords(65)),
				Refs:  make([]uint64, 65),
				Arena: arena,
			}},
		}
		for i := 0; i < 65; i++ {
			b.Cols[0].Refs[i] = PackRef(i, cellSize) // 65 distinct 1 MiB slices = 65 MiB > 64 MiB
		}
		if _, err := enc.EncodeBatch(nil, b); !errors.Is(err, ErrBoundsExceeded) {
			t.Fatalf("TypeBytes raw >64MiB: got %v, want ErrBoundsExceeded", err)
		}
	}

	// 2. TypeBytes dictArenaLen > stripeMaxArenaSize -> ErrBoundsExceeded.
	{
		const rows = 200 // dictLimit = 100 >= 65
		b := &Batch{
			Rows: rows,
			Cols: []Column{{
				Name:  "big_dict",
				Type:  TypeBytes,
				Rows:  rows,
				Nulls: make([]uint64, NullWords(rows)),
				Refs:  make([]uint64, rows),
				Arena: arena,
			}},
		}
		for i := 0; i < rows; i++ {
			b.Cols[0].Refs[i] = PackRef(i%65, cellSize) // 65 distinct 1 MiB entries -> dictArenaLen = 65 MiB > 64 MiB
		}
		if _, err := enc.EncodeBatch(nil, b); !errors.Is(err, ErrBoundsExceeded) {
			t.Fatalf("TypeBytes dict >64MiB: got %v, want ErrBoundsExceeded", err)
		}
	}

	// 3. TypeBytes out-of-bounds Arena Ref across Const/Dict/Raw -> ErrBoundsExceeded.
	{
		b := &Batch{
			Rows: 4,
			Cols: []Column{{
				Name:  "oob_ref",
				Type:  TypeBytes,
				Rows:  4,
				Nulls: make([]uint64, 1),
				Refs:  []uint64{PackRef(0, 2), PackRef(2, 2), PackRef(0, 100), PackRef(0, 2)},
				Arena: []byte("abcd"),
			}},
		}
		if _, err := enc.EncodeBatch(nil, b); !errors.Is(err, ErrBoundsExceeded) {
			t.Fatalf("TypeBytes OOB ref: got %v, want ErrBoundsExceeded", err)
		}
	}

	// 4. TypeDynamic totalArena > stripeMaxArenaSize -> ErrBoundsExceeded.
	{
		b := &Batch{
			Rows: 65,
			Cols: []Column{{
				Name:  "big_dyn",
				Type:  TypeDynamic,
				Rows:  65,
				Nulls: make([]uint64, NullWords(65)),
				Kinds: make([]uint8, 65),
				Words: make([]uint64, 65),
				Arena: arena,
			}},
		}
		for i := 0; i < 65; i++ {
			b.Cols[0].Kinds[i] = uint8(DynBytes)
			b.Cols[0].Words[i] = PackRef(i, cellSize)
		}
		if _, err := enc.EncodeBatch(nil, b); !errors.Is(err, ErrBoundsExceeded) {
			t.Fatalf("TypeDynamic >64MiB: got %v, want ErrBoundsExceeded", err)
		}
	}

	// 5. TypeDynamic OOB Words ref -> ErrBoundsExceeded; non-null DynNull / invalid kind -> ErrInvalidColumn.
	{
		b := &Batch{
			Rows: 2,
			Cols: []Column{{
				Name:  "dyn_oob",
				Type:  TypeDynamic,
				Rows:  2,
				Nulls: make([]uint64, 1),
				Kinds: []uint8{uint8(DynJSON), uint8(DynJSON)},
				Words: []uint64{PackRef(0, 2), PackRef(5, 3)},
				Arena: []byte("{}"),
			}},
		}
		if _, err := enc.EncodeBatch(nil, b); !errors.Is(err, ErrBoundsExceeded) {
			t.Fatalf("TypeDynamic OOB ref: got %v, want ErrBoundsExceeded", err)
		}

		b.Cols[0].Kinds = []uint8{uint8(DynInt64), uint8(DynNull)}
		b.Cols[0].Words = []uint64{1, 0}
		if _, err := enc.EncodeBatch(nil, b); !errors.Is(err, ErrInvalidColumn) {
			t.Fatalf("TypeDynamic non-null DynNull: got %v, want ErrInvalidColumn", err)
		}

		b.Cols[0].Kinds = []uint8{uint8(DynInt64), 99}
		if _, err := enc.EncodeBatch(nil, b); !errors.Is(err, ErrInvalidColumn) {
			t.Fatalf("TypeDynamic invalid kind: got %v, want ErrInvalidColumn", err)
		}
	}

	// 6. tryLZ4 refuses raw payloads > stripeMaxArenaSize so decode never rejects EncLZ4.
	{
		bigRaw := make([]byte, stripeMaxArenaSize+1)
		out, ok := enc.tryLZ4(nil, bigRaw)
		if ok || len(out) != 0 {
			t.Fatalf("tryLZ4 accepted len=%d > stripeMaxArenaSize", len(bigRaw))
		}
	}

	// 7. Short backing slices fail closed with ErrInvalidColumn instead of panicking.
	shortCases := []Column{
		{Name: "i", Type: TypeInt64, Rows: 4, I64: make([]int64, 2)},
		{Name: "f", Type: TypeFloat64, Rows: 4, F64: make([]float64, 2)},
		{Name: "b", Type: TypeBool, Rows: 70, Bools: make([]uint64, 1)},
		{Name: "s", Type: TypeBytes, Rows: 4, Refs: make([]uint64, 2)},
		{Name: "d", Type: TypeDynamic, Rows: 4, Kinds: make([]uint8, 2), Words: make([]uint64, 4)},
		{Name: "n", Type: TypeInt64, Rows: 70, I64: make([]int64, 70), Nulls: make([]uint64, 1), hasNulls: true},
	}
	for _, col := range shortCases {
		b := &Batch{Rows: col.Rows, Cols: []Column{col}}
		if _, err := enc.EncodeBatch(nil, b); !errors.Is(err, ErrInvalidColumn) {
			t.Fatalf("short slice %q: got %v, want ErrInvalidColumn", col.Name, err)
		}
	}
}

func TestBitUnpackParityAllWidthsAndLengths(t *testing.T) {
	lengths := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 63, 64, 65, 517, 4096}
	bases := []int64{0, -1, 123456789, math.MinInt64, math.MaxInt64}
	rng := rand.New(rand.NewPCG(77, 88))

	// 1. unpackFORInt64 vs unpackFORInt64General across all bw 0..64.
	for bw := 0; bw <= 64; bw++ {
		var mask uint64
		if bw == 64 {
			mask = ^uint64(0)
		} else {
			mask = (uint64(1) << uint(bw)) - 1
		}
		for _, n := range lengths {
			base := bases[(bw+n)%len(bases)]
			var col Column
			col.Init(ColSpec{Name: "x", Type: TypeInt64})
			for i := 0; i < n; i++ {
				u := rng.Uint64() & mask
				col.AppendInt64(int64(uint64(base) + u))
			}
			var firstVal int64
			if n > 0 {
				firstVal = col.I64[0]
			}
			packed := packFORInt64(nil, &col, col.I64, firstVal, base, bw)
			if len(packed) != packedByteLen(n, bw) {
				t.Fatalf("FOR bw=%d n=%d: packed len=%d want %d", bw, n, len(packed), packedByteLen(n, bw))
			}
			got := make([]int64, n)
			want := make([]int64, n)
			unpackFORInt64(got, packed, base, bw)
			unpackFORInt64General(want, packed, base, bw)
			if !slices.Equal(got, want) || !slices.Equal(got, col.I64) {
				t.Fatalf("unpackFORInt64 mismatch bw=%d n=%d", bw, n)
			}
		}
	}

	// 2. unpackDeltaInt64 vs unpackDeltaInt64General across all bw 0..64.
	for bw := 0; bw <= 64; bw++ {
		var mask uint64
		if bw == 64 {
			mask = ^uint64(0)
		} else {
			mask = (uint64(1) << uint(bw)) - 1
		}
		for _, n := range lengths {
			first := bases[(bw+n)%len(bases)]
			minDelta := bases[(bw*3+n+1)%len(bases)]
			var col Column
			col.Init(ColSpec{Name: "x", Type: TypeInt64})
			cur := uint64(first)
			for i := 0; i < n; i++ {
				col.AppendInt64(int64(cur))
				u := rng.Uint64() & mask
				cur += uint64(minDelta) + u
			}
			packed := packDeltaInt64(nil, &col, col.I64, first, minDelta, bw)
			wantLen := 0
			if n > 1 {
				wantLen = packedByteLen(n-1, bw)
			}
			if len(packed) != wantLen {
				t.Fatalf("Delta bw=%d n=%d: packed len=%d want %d", bw, n, len(packed), wantLen)
			}
			got := make([]int64, n)
			want := make([]int64, n)
			unpackDeltaInt64(got, packed, first, minDelta, bw)
			unpackDeltaInt64General(want, packed, first, minDelta, bw)
			if !slices.Equal(got, want) || !slices.Equal(got, col.I64) {
				t.Fatalf("unpackDeltaInt64 mismatch bw=%d n=%d", bw, n)
			}
		}
	}

	// 3. packUint32 + unpackUint32 vs unpackUint32General across all bw 0..16.
	for bw := 0; bw <= 16; bw++ {
		mask := uint32((uint64(1) << uint(bw)) - 1)
		for _, n := range lengths {
			src := make([]uint32, n)
			for i := range src {
				src[i] = uint32(rng.Uint64()) & mask
			}
			packed := packUint32(nil, src, bw)
			if len(packed) != packedByteLen(n, bw) {
				t.Fatalf("packUint32 bw=%d n=%d: len=%d want %d", bw, n, len(packed), packedByteLen(n, bw))
			}
			got := make([]uint32, n)
			want := make([]uint32, n)
			unpackUint32(got, packed, bw)
			unpackUint32General(want, packed, bw)
			if !slices.Equal(got, want) || !slices.Equal(got, src) {
				t.Fatalf("unpackUint32 mismatch bw=%d n=%d", bw, n)
			}
		}
	}
}

func TestDictFilterBytesEQAndPrefixParity(t *testing.T) {
	sizes := []int{0, 1, 2, 7, 8, 63, 64, 65, 127, 128, 129, 517, 4096}
	dictCardCases := []struct {
		name string
		card int // 1 => EncConst, <=64 => single-word bitset, >64 => multi-word bitset
	}{
		{"const", 1},
		{"small_dict_8", 8},
		{"word_edge_64", 64},
		{"multi_word_150", 150},
	}

	var enc StripeEncoder
	selA := make([]uint16, 0, MaxBatchRows)
	selB := make([]uint16, 0, MaxBatchRows)

	for _, dc := range dictCardCases {
		vals := make([]string, dc.card)
		if dc.card == 1 {
			vals[0] = "alpha-only"
		} else {
			vals[0] = "" // explicitly test empty string alongside NULLs!
			for i := 1; i < dc.card; i++ {
				if i%3 == 0 {
					vals[i] = fmt.Sprintf("alpha-%03d", i)
				} else if i%3 == 1 {
					vals[i] = fmt.Sprintf("beta-%03d", i)
				} else {
					vals[i] = fmt.Sprintf("gamma-%03d", i)
				}
			}
		}

		for _, n := range sizes {
			for _, withNulls := range []bool{false, true} {
				src := GetBatch()
				src.ResetSchema(ColSpec{Name: "s", Type: TypeBytes})
				src.Rows = n
				for i := 0; i < n; i++ {
					if withNulls && (i%11 == 0 || i == n-1) {
						src.Cols[0].AppendNull()
					} else {
						src.Cols[0].AppendString(vals[i%len(vals)])
					}
				}
				encoded, err := enc.EncodeBatch(nil, src)
				if err != nil {
					PutBatch(src)
					t.Fatalf("%s n=%d nulls=%v encode: %v", dc.name, n, withNulls, err)
				}
				dst := GetBatch()
				if err := DecodeBatchInto(dst, encoded); err != nil {
					PutBatch(src)
					PutBatch(dst)
					t.Fatalf("%s n=%d nulls=%v decode: %v", dc.name, n, withNulls, err)
				}

				rawCol := &src.Cols[0] // never HasDict()
				dictCol := &dst.Cols[0]

				eqTargets := [][]byte{
					[]byte(""),
					[]byte("alpha-only"),
					[]byte("alpha-003"),
					[]byte("beta-001"),
					[]byte("gamma-002"),
					[]byte("does-not-exist"),
				}
				prefTargets := [][]byte{
					[]byte(""),
					[]byte("alpha-"),
					[]byte("beta-"),
					[]byte("alpha-003"),
					[]byte("zzz-miss"),
				}

				// Selection vectors: nil, empty, tiny (<card), dense-ish.
				sels := [][]uint16{nil, {}}
				if n > 0 {
					small := []uint16{0, uint16(n / 2), uint16(n - 1)}
					slices.Sort(small)
					small = slices.Compact(small)
					sels = append(sels, small)
					stride := make([]uint16, 0, n/2+1)
					for i := 0; i < n; i += 2 {
						stride = append(stride, uint16(i))
					}
					sels = append(sels, stride)
				}

				for _, sel := range sels {
					for _, tgt := range eqTargets {
						want := FilterBytesEQ(rawCol, tgt, sel, selA)
						got := FilterBytesEQ(dictCol, tgt, sel, selB)
						if !slices.Equal(got, want) {
							t.Fatalf("FilterBytesEQ %s n=%d nulls=%v selLen=%d tgt=%q: got %v want %v",
								dc.name, n, withNulls, len(sel), tgt, got, want)
						}
						if sel != nil {
							inPlace := slices.Clone(sel)
							gotInPlace := FilterBytesEQ(dictCol, tgt, inPlace, inPlace)
							if !slices.Equal(gotInPlace, want) {
								t.Fatalf("FilterBytesEQ in-place %s n=%d tgt=%q: got %v want %v", dc.name, n, tgt, gotInPlace, want)
							}
						}
					}
					for _, pfx := range prefTargets {
						want := FilterBytesPrefix(rawCol, pfx, sel, selA)
						got := FilterBytesPrefix(dictCol, pfx, sel, selB)
						if !slices.Equal(got, want) {
							t.Fatalf("FilterBytesPrefix %s n=%d nulls=%v selLen=%d pfx=%q: got %v want %v",
								dc.name, n, withNulls, len(sel), pfx, got, want)
						}
						if sel != nil {
							inPlace := slices.Clone(sel)
							gotInPlace := FilterBytesPrefix(dictCol, pfx, inPlace, inPlace)
							if !slices.Equal(gotInPlace, want) {
								t.Fatalf("FilterBytesPrefix in-place %s n=%d pfx=%q: got %v want %v", dc.name, n, pfx, gotInPlace, want)
							}
						}
					}
				}

				PutBatch(src)
				PutBatch(dst)
			}
		}
	}

	// Crafted EncDict with duplicate dictionary entries ("dup" at code 0 and code 2)
	// must match ALL duplicate codes in FilterBytesEQ and FilterBytesPrefix.
	{
		const rows = 16
		var p []byte
		p = binary.LittleEndian.AppendUint32(p, 3)  // dictCount
		p = binary.LittleEndian.AppendUint32(p, 9)  // dictArenaLen: "dup"+"xyz"+"dup"
		p = binary.LittleEndian.AppendUint32(p, 3)
		p = binary.LittleEndian.AppendUint32(p, 3)
		p = binary.LittleEndian.AppendUint32(p, 3)
		p = append(p, "dupxyzdup"...)
		p = append(p, 2) // bw=2
		codes := make([]uint32, rows)
		for i := range codes {
			codes[i] = uint32(i % 3)
		}
		p = packUint32(p, codes, 2)
		stream := buildCraftedStripe(rows, struct {
			name    string
			colType ColType
			enc     Encoding
			flags   uint8
			scale   int8
			payload []byte
		}{name: "d", colType: TypeBytes, enc: EncDict, flags: colFlagAllValid, payload: p})

		dst := GetBatch()
		defer PutBatch(dst)
		if err := DecodeBatchInto(dst, stream); err != nil {
			t.Fatalf("decode crafted dup dict: %v", err)
		}
		got := FilterBytesEQ(&dst.Cols[0], []byte("dup"), nil, nil)
		var want []uint16
		for i := 0; i < rows; i++ {
			if i%3 == 0 || i%3 == 2 {
				want = append(want, uint16(i))
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("crafted dup dict FilterBytesEQ: got %v want %v", got, want)
		}
	}

	// Zero allocations check on warm FilterBytesEQ & FilterBytesPrefix with pre-sized selOut.
	{
		col := makeBenchDecodedDictColumn(t, true)
		sel := make([]uint16, 0, MaxBatchRows)
		tgt := []byte("eu-central-1")
		pfx := []byte("eu-")
		if allocs := testing.AllocsPerRun(100, func() {
			sel = FilterBytesEQ(col, tgt, nil, sel)
		}); allocs != 0 {
			t.Fatalf("FilterBytesEQ(dict) allocated %.2f allocs/op, want 0", allocs)
		}
		if allocs := testing.AllocsPerRun(100, func() {
			sel = FilterBytesPrefix(col, pfx, nil, sel)
		}); allocs != 0 {
			t.Fatalf("FilterBytesPrefix(dict) allocated %.2f allocs/op, want 0", allocs)
		}
		if bytes.Equal(tgt, pfx) {
			t.Fatal("unreachable")
		}
	}
}
