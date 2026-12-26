package columnbatch

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestSWARFilterPackedBitsetParityAndFailClosed(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 99))
	for _, bw := range []int{0, 1, 2, 4, 8} {
		fullMax := (1 << uint(bw)) - 1
		cards := []int{fullMax + 1}
		if fullMax >= 2 {
			cards = append(cards, fullMax-1, (fullMax+1)/2)
		}
		if bw == 8 {
			cards = append(cards, 16, 48, 64, 65, 200)
		}
		for _, card := range cards {
			if card < 1 {
				continue
			}
			for _, rows := range []int{0, 1, 7, 15, 16, 31, 32, 63, 64, 65, 130} {
				vals := make([]uint32, rows)
				for i := range vals {
					vals[i] = uint32(rng.IntN(card))
				}
				packed := packUint32(nil, vals, bw)
				var ci stripeColInfo
				ci.rows = rows
				if rows > 0 && rng.IntN(2) == 0 {
					ci.hasNulls = true
					nullBytes := make([]byte, NullWords(rows)*8)
					for i := 0; i < rows; i++ {
						if rng.IntN(5) == 0 {
							nullBytes[i>>3] |= 1 << uint(i&7)
						}
					}
					ci.nullData = nullBytes
				}

				words := NullWords(card)
				mb := make([]uint64, words)
				// Test empty, single, non-contiguous sparse, dense, and all-set masks.
				masks := [][]uint64{make([]uint64, words)}
				if card >= 1 {
					m := make([]uint64, words)
					m[0] = 1
					masks = append(masks, m)
				}
				if card >= 4 {
					m := make([]uint64, words)
					m[0] = (1 << 0) | (1 << 2) // non-contiguous for bw=2
					masks = append(masks, m)
					m2 := make([]uint64, words)
					m2[0] = (1 << 1) | (1 << 3)
					masks = append(masks, m2)
					m3 := make([]uint64, words)
					m3[0] = (1 << 0) | (1 << 1) | (1 << 3)
					masks = append(masks, m3)
				}
				randMask := make([]uint64, words)
				for d := 0; d < card; d++ {
					if rng.IntN(3) == 0 {
						randMask[d>>6] |= uint64(1) << uint(d&63)
					}
				}
				masks = append(masks, randMask)
				allMask := make([]uint64, words)
				for d := 0; d < card; d++ {
					allMask[d>>6] |= uint64(1) << uint(d&63)
				}
				masks = append(masks, allMask)

				for mi, mask := range masks {
					copy(mb, mask)
					var want []uint32
					for i := 0; i < rows; i++ {
						if ci.hasNulls && ci.isNull(i) {
							continue
						}
						c := vals[i]
						if (mb[c>>6]>>(c&63))&1 != 0 {
							want = append(want, uint32(i))
						}
					}
					got, handled, err := swarFilterPackedBitset(&ci, packed, rows, bw, mb, uint32(card-1), nil)
					if err != nil {
						t.Fatalf("bw=%d card=%d rows=%d mi=%d unexpected err: %v", bw, card, rows, mi, err)
					}
					if !handled {
						t.Fatalf("bw=%d expected handled=true", bw)
					}
					if !slices.Equal(got, want) {
						t.Fatalf("bw=%d card=%d rows=%d mi=%d mismatch: got=%v want=%v", bw, card, rows, mi, got, want)
					}
				}

				// Fail-closed check when an out-of-range code is injected.
				if rows > 0 && card-1 < fullMax {
					badVals := append([]uint32(nil), vals...)
					badVals[rows/2] = uint32(card)
					badPacked := packUint32(nil, badVals, bw)
					_, handled, err := swarFilterPackedBitset(&ci, badPacked, rows, bw, allMask, uint32(card-1), nil)
					if !handled || err != ErrCorruptStream {
						t.Fatalf("bw=%d card=%d rows=%d expected ErrCorruptStream, got handled=%v err=%v",
							bw, card, rows, handled, err)
					}
					// Also verify OOB check triggers even with an empty mask.
					emptyMask := make([]uint64, words)
					_, handled, err = swarFilterPackedBitset(&ci, badPacked, rows, bw, emptyMask, uint32(card-1), nil)
					if !handled || err != ErrCorruptStream {
						t.Fatalf("bw=%d card=%d rows=%d empty mask expected ErrCorruptStream, got handled=%v err=%v",
							bw, card, rows, handled, err)
					}
				}
			}
		}
	}
}

func TestFilterCodesBitsetU32AndSumInt64ByDictBitset(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 11))
	for _, card := range []int{8, 50, 64, 130, 512} {
		const rows = 517
		codes := make([]uint32, rows)
		vals := make([]int64, rows)
		for i := range rows {
			codes[i] = uint32(rng.IntN(card))
			vals[i] = int64(rng.IntN(10000) - 5000)
		}
		words := NullWords(card)
		mask := make([]uint64, words)
		for d := 0; d < card; d++ {
			if d%3 == 0 {
				mask[d>>6] |= uint64(1) << uint(d&63)
			}
		}
		var wantIdx []uint32
		var wantSum, wantCnt int64
		for i, c := range codes {
			if (mask[c>>6]>>(c&63))&1 != 0 {
				wantIdx = append(wantIdx, uint32(i))
				wantSum += vals[i]
				wantCnt++
			}
		}
		gotIdx, err := filterCodesBitsetU32(nil, codes, 0, rows, card, mask, nil)
		if err != nil {
			t.Fatalf("card=%d err=%v", card, err)
		}
		if !slices.Equal(gotIdx, wantIdx) {
			t.Fatalf("card=%d filter mismatch", card)
		}
		gotSum, gotCnt, ov := sumInt64ByDictBitsetDense(codes, vals, mask)
		if ov || gotSum != wantSum || gotCnt != wantCnt {
			t.Fatalf("card=%d sum mismatch: got=(%d,%d,%v) want=(%d,%d,false)", card, gotSum, gotCnt, ov, wantSum, wantCnt)
		}

		// Overflow check with MaxInt64.
		ovVals := make([]int64, rows)
		ovVals[wantIdx[0]] = math.MaxInt64
		ovVals[wantIdx[1]] = 1
		if _, _, ov := sumInt64ByDictBitsetDense(codes, ovVals, mask); !ov {
			t.Fatalf("card=%d expected overflow=true", card)
		}
		// MinInt64 negative value check.
		minVals := make([]int64, rows)
		minVals[wantIdx[0]] = math.MinInt64
		if s, c, ov := sumInt64ByDictBitsetDense(codes, minVals, mask); ov || s != math.MinInt64 || c != wantCnt {
			t.Fatalf("card=%d MinInt64 mismatch: got=(%d,%d,%v)", card, s, c, ov)
		}

		// Fail-closed OOB check.
		badCodes := append([]uint32(nil), codes...)
		badCodes[rows-1] = uint32(card)
		if _, err := filterCodesBitsetU32(nil, badCodes, 0, rows, card, mask, nil); err != ErrCorruptStream {
			t.Fatalf("card=%d expected ErrCorruptStream, got %v", card, err)
		}
	}
}

func TestFilterDictCodesMultiAndRangeParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(19, 23))
	for _, card := range []int{8, 32, 128} {
		var col Column
		col.Init(ColSpec{Name: "svc", Type: TypeBytes})
		col.Rows = MaxBatchRows
		col.DictRefs = make([]uint64, card)
		col.DictCodes = make([]uint32, MaxBatchRows)
		for i := 0; i < card; i++ {
			s := fmt.Sprintf("svc-%03d", i)
			off := len(col.Arena)
			col.Arena = append(col.Arena, s...)
			col.DictRefs[i] = (uint64(off) << refOffBits) | uint64(len(s))
		}
		col.Nulls = make([]uint64, NullWords(MaxBatchRows))
		col.hasNulls = true
		for i := 0; i < MaxBatchRows; i++ {
			if i%17 == 0 {
				col.Nulls[i>>6] |= uint64(1) << uint(i&63)
			}
			col.DictCodes[i] = uint32(rng.IntN(card))
		}
		cases := [][]int{
			{0},
			{1, 3},
			{0, 2, 5},
			{1, 2, 4, 7},
			{2, 3, 4, 5, 6, 7}, // contiguous range of 6
			{0, 2, 4, 6, 7},    // non-contiguous 5
		}
		for _, codes := range cases {
			var mb [32]uint64
			for _, c := range codes {
				mb[c>>6] |= uint64(1) << uint(c&63)
			}
			var want []uint16
			for i := 0; i < MaxBatchRows; i++ {
				if (col.Nulls[i>>6]>>(uint(i)&63))&1 != 0 {
					continue
				}
				c := col.DictCodes[i]
				if (mb[c>>6]>>(c&63))&1 != 0 {
					want = append(want, uint16(i))
				}
			}
			got := FilterDictCodes(&col, &mb, len(codes), uint32(codes[0]), nil, nil)
			if !slices.Equal(got, want) {
				t.Fatalf("card=%d codes=%v mismatch: len(got)=%d len(want)=%d", card, codes, len(got), len(want))
			}
		}
	}
}

func TestFilterEncodedDictLikeNonContiguousParity(t *testing.T) {
	vocab := make([]string, 48)
	for i := range vocab {
		if i%5 == 0 {
			vocab[i] = fmt.Sprintf("svc-%02d-upstream_timeout-err", i)
		} else {
			vocab[i] = fmt.Sprintf("svc-%02d-ok-request", i)
		}
	}
	b := GetBatch()
	defer PutBatch(b)
	b.ResetSchema(ColSpec{Name: "msg", Type: TypeBytes})
	b.Rows = MaxBatchRows
	for i := 0; i < MaxBatchRows; i++ {
		if i%29 == 0 {
			b.Cols[0].AppendNull()
		} else {
			b.Cols[0].AppendString(vocab[(i*7)%len(vocab)])
		}
	}
	stripe, err := EncodeBatch(nil, b)
	if err != nil {
		t.Fatal(err)
	}
	var sc CompressedOpScratch
	for _, pat := range []string{"%upstream_timeout%", "%UPSTREAM_TIMEOUT%", "svc-0%-err", "%ok-request"} {
		ci := stringsContainsUpper(pat)
		got, handled, err := FilterEncodedDictLike(stripe, 0, pat, ci, nil, &sc)
		if err != nil || !handled {
			t.Fatalf("pat=%q handled=%v err=%v", pat, handled, err)
		}
		got2, handled2, err2 := MatchEncodedTextLike(stripe, 0, pat, ci, nil, &sc)
		if err2 != nil || !handled2 {
			t.Fatalf("MatchEncodedTextLike pat=%q handled=%v err=%v", pat, handled2, err2)
		}
		if !slices.Equal(got, got2) {
			t.Fatalf("pat=%q mismatch between FilterEncodedDictLike (%d) and MatchEncodedTextLike (%d)", pat, len(got), len(got2))
		}
		var want []uint32
		for i := 0; i < MaxBatchRows; i++ {
			if i%29 == 0 {
				continue
			}
			if matchLikeBytes([]byte(vocab[(i*7)%len(vocab)]), pat, ci) {
				want = append(want, uint32(i))
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("pat=%q mismatch vs ground truth: len(got)=%d len(want)=%d", pat, len(got), len(want))
		}
	}
}

func stringsContainsUpper(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 'A' && s[i] <= 'Z' {
			return true
		}
	}
	return false
}

func BenchmarkSWARFilterPackedBitset_4096(b *testing.B) {
	for _, bw := range []int{2, 4, 8} {
		b.Run(fmt.Sprintf("bw%d", bw), func(b *testing.B) {
			card := 1 << uint(bw)
			if card > 48 {
				card = 48
			}
			vals := make([]uint32, MaxBatchRows)
			for i := range vals {
				vals[i] = uint32((i * 7) % card)
			}
			packed := packUint32(nil, vals, bw)
			words := NullWords(card)
			mb := make([]uint64, words)
			for d := 0; d < card; d += 3 {
				mb[d>>6] |= uint64(1) << uint(d&63)
			}
			dst := make([]uint32, 0, MaxBatchRows)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var err error
				dst, _, err = swarFilterPackedBitset(nil, packed, MaxBatchRows, bw, mb, uint32(card-1), dst[:0])
				if err != nil {
					b.Fatal(err)
				}
			}
			benchSinkI64 = int64(len(dst))
		})
	}
}
