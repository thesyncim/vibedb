package query

import (
	"encoding/binary"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestScanWideBlocksParallelBoundedStaging(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "staged.vjc")
	specs := []columnbatch.ColSpec{
		{Name: "ts", Type: columnbatch.TypeInt64},
		{Name: "v", Type: columnbatch.TypeInt64},
	}
	tbl, f := openExecTestTable(t, path, specs)
	defer f.Close()
	defer tbl.Close()

	const blocks = 6
	const rowsPerBlock = 2048
	var keys [][]byte
	batches := make([]*columnbatch.Batch, 0, blocks)
	var wantSum int64
	for bi := range blocks {
		b := columnbatch.GetBatch()
		b.ResetSchema(specs...)
		for r := range rowsPerBlock {
			k := make([]byte, 8)
			binary.BigEndian.PutUint64(k, uint64(bi*rowsPerBlock+r+1))
			keys = append(keys, k)
			v := int64(10 + (r+bi)%50)
			b.Cols[0].AppendInt64(int64(bi*rowsPerBlock + r))
			b.Cols[1].AppendInt64(v)
			wantSum += v
		}
		b.Rows = rowsPerBlock
		batches = append(batches, b)
	}
	if err := tbl.PutColumnarBatches(keys, batches); err != nil {
		t.Fatalf("PutColumnarBatches: %v", err)
	}
	for _, b := range batches {
		columnbatch.PutBatch(b)
	}

	var snap durable.Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatalf("SnapshotInto: %v", err)
	}
	defer snap.Close()

	// Exercise tiny budget (forces oversized single-stripe synchronous fallback AND window flushes).
	prev := parallelStageBudgetBytes
	parallelStageBudgetBytes = 512
	defer func() { parallelStageBudgetBytes = prev }()

	var w0, w1 CompressedExecScratch
	defer w0.Release()
	defer w1.Release()
	var gotRows uint64
	var perWorker [2]uint64
	st, err := scanWideBlocksParallel([]*durable.Snapshot{&snap}, 2, nil, []*CompressedExecScratch{&w0, &w1},
		func(workerIdx int, blockRows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			perWorker[workerIdx] += uint64(blockRows)
			return nil
		})
	if err != nil {
		t.Fatalf("scanWideBlocksParallel: %v", err)
	}
	gotRows = perWorker[0] + perWorker[1]
	if gotRows != blocks*rowsPerBlock || st.RowsTotal != blocks*rowsPerBlock {
		t.Fatalf("rows got=%d stats=%d want=%d", gotRows, st.RowsTotal, blocks*rowsPerBlock)
	}
	if len(w0.parArena) != 0 {
		t.Fatalf("expected parArena flushed empty after scan, got len=%d", len(w0.parArena))
	}
	if cap(w0.parArena) > parallelStageBudgetBytes {
		t.Fatalf("oversized stripe must not grow parArena past budget (%d), got cap=%d", parallelStageBudgetBytes, cap(w0.parArena))
	}
	_ = wantSum
}
