package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
)

func TestTailReclaimHighWasteRunsMultipleRounds(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tail-reclaim-rounds.vdb")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := Create(f, Options{Durability: DurabilityBufferedVisible})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	defer func() {
		_ = tbl.Close()
		_ = f.Close()
	}()

	// Insert enough rows to produce ~60 leaves (~64 KiB each).
	const batches = 140
	const perBatch = 2000
	for bIdx := range batches {
		keys, b := buildColumnarTestBatch(bIdx*perBatch, perBatch)
		if err := tbl.PutColumnarBatch(keys, b); err != nil {
			columnbatch.PutBatch(b)
			t.Fatalf("PutColumnarBatch %d: %v", bIdx, err)
		}
		columnbatch.PutBatch(b)
	}
	if err := tbl.Flush(); err != nil {
		t.Fatalf("initial Flush: %v", err)
	}
	beforeSize, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}

	// Delete the lower 60% of rows so > 16 live leaves remain pinned at the tail
	// (more than a single tailRelocateMaxLeavesHigh = 16 round can relocate) with
	// > 50% waste in low-offset holes.
	const deleteBatches = 84
	for chunk := range deleteBatches {
		delKeys := make([][]byte, perBatch)
		for i := range perBatch {
			delKeys[i] = []byte(fmt.Sprintf("row:%08d", chunk*perBatch+i))
		}
		if _, err := tbl.DeleteColumnarKeys(delKeys); err != nil {
			t.Fatalf("DeleteColumnarKeys %d: %v", chunk, err)
		}
	}
	if err := tbl.Flush(); err != nil {
		t.Fatalf("reclaim Flush: %v", err)
	}
	afterSize, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("high-waste single Flush: before=%d after=%d reclaimed=%d",
		beforeSize.Size(), afterSize.Size(), beforeSize.Size()-afterSize.Size())
	// With only 1 round (16 leaves), most of the deleted prefix remains pinned
	// behind the remaining high-offset leaves. Multiple high-waste rounds should
	// reclaim at least 35% of the original file in a single Flush.
	if afterSize.Size() > (beforeSize.Size()*65)/100 {
		t.Fatalf("expected high-waste multi-round tail reclaim to shrink file below 65%%: before=%d after=%d",
			beforeSize.Size(), afterSize.Size())
	}
}
