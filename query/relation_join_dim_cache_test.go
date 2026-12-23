package query

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

// TestRelationJoinScanBatchSkipsDimCache verifies that transient store.ScanBatch
// snapshots (Generation == 0, reused *store.Chunk pointers across Reset/Append)
// never populate or hit relationJoinDimCache, preventing stale row indices and
// out-of-bounds panics across consecutive batches.
func TestRelationJoinScanBatchSkipsDimCache(t *testing.T) {
	st, err := PrepareStatement("SELECT a.n, b.n FROM entities a LEFT JOIN accounts b ON a.account_id = b.id AND a.n >= 0")
	if err != nil {
		t.Fatal(err)
	}
	if st.relationJoin() == nil {
		t.Fatal("expected relationJoin plan")
	}
	var leftBatch, rightBatch store.ScanBatch
	var exec Exec

	runBatch := func(leftN, rightN int, offset int) int {
		leftBatch.Reset()
		rightBatch.Reset()
		for i := range leftN {
			doc := fmt.Sprintf(`{"n":%d,"account_id":%d}`, offset+i, offset+i)
			if _, err := leftBatch.Append([]byte(doc)); err != nil {
				t.Fatal(err)
			}
		}
		for i := range rightN {
			doc := fmt.Sprintf(`{"id":%d,"n":%d}`, offset+i, (offset+i)*10)
			if _, err := rightBatch.Append([]byte(doc)); err != nil {
				t.Fatal(err)
			}
		}
		named := []NamedSnapshot{
			{Name: "entities", Snapshot: leftBatch.Snapshot()},
			{Name: "accounts", Snapshot: rightBatch.Snapshot()},
		}
		cur, err := st.RunInto(&exec, FromNamedSnapshots(named, "entities"), nil)
		if err != nil {
			t.Fatal(err)
		}
		count := 0
		for cur.Next() {
			gotA, _ := cur.Cell(0).Int64()
			gotB, _ := cur.Cell(1).Int64()
			if gotB != gotA*10 {
				t.Fatalf("mismatch for batch offset=%d: a.n=%d b.n=%d, want %d", offset, gotA, gotB, gotA*10)
			}
			count++
		}
		return count
	}

	// First batch populates 32 rows; second shrinks to 11 rows reusing the same
	// mutable *store.Chunk pointers at Generation == 0.
	if got := runBatch(32, 32, 0); got != 32 {
		t.Fatalf("batch 1 rows = %d, want 32", got)
	}
	if got := runBatch(11, 11, 100); got != 11 {
		t.Fatalf("batch 2 rows = %d, want 11", got)
	}
	// Third batch keeps the same row count (11) with disjoint keys.
	if got := runBatch(11, 11, 200); got != 11 {
		t.Fatalf("batch 3 rows = %d, want 11", got)
	}
}
