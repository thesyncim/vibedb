package query

import (
	"fmt"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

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
