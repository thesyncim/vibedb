package query

import (
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestCDEDictBitsetEdgeCases(t *testing.T) {
	for _, card := range []int{8, 50, 64, 130} {
		rows := 1024
		raw := make([][]byte, rows)
		vals := make([]int64, rows)
		nulls := make([]uint8, rows)
		for i := range rows {
			if i%31 == 0 {
				nulls[i] = 1
				continue
			}
			id := (i * 13) % card
			if id%4 == 0 {
				raw[i] = []byte(fmt.Sprintf("svc-%03d-err-timeout", id))
			} else {
				raw[i] = []byte(fmt.Sprintf("svc-%03d-ok", id))
			}
			vals[i] = int64((i%200)-100) * 17
		}
		var dc CDEDictColumn
		if err := EncodeCDEDictColumnInto(&dc, raw, nulls); err != nil {
			t.Fatal(err)
		}
		var sc CDEDictFilterScratch
		if err := dc.PrepareLike([]byte("%err-timeout"), &sc); err != nil {
			t.Fatal(err)
		}
		var wantCnt uint64
		var wantSum CDEInt128
		var wantIdx []uint32
		for i := range rows {
			if nulls[i] != 0 {
				continue
			}
			if cdeMatchLikeGeneric(raw[i], []byte("%err-timeout")) {
				wantCnt++
				wantSum = wantSum.AddInt64(vals[i])
				wantIdx = append(wantIdx, uint32(i))
			}
		}
		if got := dc.CountMatching(&sc); got != wantCnt {
			t.Fatalf("card=%d count=%d want=%d", card, got, wantCnt)
		}
		gotSum, gotCnt, err := dc.SumMatchingI64(vals, &sc)
		if err != nil || gotCnt != wantCnt || !gotSum.Equal(wantSum) {
			t.Fatalf("card=%d sum=(%v,%d,%v) want=(%v,%d)", card, gotSum, gotCnt, err, wantSum, wantCnt)
		}
		dst := make([]uint32, 0, rows)
		if gotIdx := dc.FilterRowIndicesInto(dst, &sc); !slices.Equal(gotIdx, wantIdx) {
			t.Fatalf("card=%d indices mismatch: got=%d want=%d", card, len(gotIdx), len(wantIdx))
		}
	}
}

func TestEvalLocalColumnBlockDictFilterSumEdgeCases(t *testing.T) {
	// Non-power-of-2 cardinality (50) exercises orCodes >= cardU exact fallback.
	entries := make([][]byte, 50)
	for i := range entries {
		entries[i] = []byte(fmt.Sprintf(`"svc-%02d"`, i))
	}
	const rows = 20000 // > 16384 exercises chunked branchless loop
	codes := make([]int64, rows)
	vals := make([]int64, rows)
	var wantCount, wantSum int64
	for r := 0; r < rows; r++ {
		c := r % 50
		codes[r] = int64(c)
		vals[r] = int64((r%1000)-500) * 3
		if c >= 10 && c < 20 {
			wantCount++
			wantSum += vals[r]
		}
	}
	fb := storeio.ColumnBlock{Kind: storeio.ColumnBlockDict, Count: rows, Entries: entries, Codes: codes}
	vb := storeio.ColumnBlock{Kind: storeio.ColumnBlockInts, Count: rows, Ints: vals}
	var sums [1]int64
	cnt, ok := EvalLocalColumnBlockDictFilterSum(&fb, rows, "svc-1", true, []*storeio.ColumnBlock{&vb}, sums[:])
	if !ok || cnt != wantCount || sums[0] != wantSum {
		t.Fatalf("got=(%d,%d,%v) want=(%d,%d,true)", cnt, sums[0], ok, wantCount, wantSum)
	}
	// COUNT(*) path with non-pow2 card.
	cntOnly, ok := EvalLocalColumnBlockDictFilterSum(&fb, rows, "svc-1", true, nil, nil)
	if !ok || cntOnly != wantCount {
		t.Fatalf("count-only got=(%d,%v) want=(%d,true)", cntOnly, ok, wantCount)
	}
	// Adversarial mid-chunk overflow across chunk boundary: chunk 0 sums to MaxInt64,
	// chunk 1 starts with +20 followed by -20 (must fail closed ok=false).
	const ovRows = 16384 + 8
	ovCodes := make([]int64, ovRows)
	ovVals := make([]int64, ovRows)
	for r := 0; r < ovRows; r++ {
		ovCodes[r] = 10
	}
	ovVals[0] = math.MaxInt64
	ovVals[16384] = 20
	ovVals[16385] = -20
	ovFB := storeio.ColumnBlock{Kind: storeio.ColumnBlockDict, Count: ovRows, Entries: entries, Codes: ovCodes}
	ovVB := storeio.ColumnBlock{Kind: storeio.ColumnBlockInts, Count: ovRows, Ints: ovVals}
	if _, ok := EvalLocalColumnBlockDictFilterSum(&ovFB, ovRows, "svc-1", true, []*storeio.ColumnBlock{&ovVB}, sums[:]); ok {
		t.Fatal("expected ok=false on adversarial mid-chunk overflow")
	}
}

func TestCompiledFSSTLikeSymHasPatBytePartialOverlap(t *testing.T) {
	rows := [][]byte{
		[]byte("aaaxaaab"),
		[]byte("aabaaab"),
		[]byte("aaab"),
		[]byte("zzzaaazzzab"),
		[]byte("aaacccaaab"),
		[]byte("ababaababab"),
		[]byte("aaaaaaaaab"),
	}
	var col CDEFSSTColumn
	if err := EncodeCDEFSSTColumnInto(&col, rows, nil); err != nil {
		t.Fatal(err)
	}
	var sc CompressedLikeScratch
	for _, pat := range []string{"%aaab%", "%abab%", "%zzzab%", "%aaac%", "%AAAAAB%"} {
		for _, ins := range []bool{false, true} {
			comp, err := CompileFSSTLike(&col, pat, ins)
			if err != nil {
				t.Fatal(err)
			}
			got, err := comp.ScanIndicesInto(&col, nil, &sc)
			if err != nil {
				t.Fatal(err)
			}
			var want []uint32
			for i, r := range rows {
				if likeMatchBytes(pat, r, ins) {
					want = append(want, uint32(i))
				}
			}
			if !slices.Equal(got, want) {
				t.Fatalf("pat=%q ins=%v got=%v want=%v", pat, ins, got, want)
			}
		}
	}
}
