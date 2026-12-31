package driver

import (
	"bytes"
	"encoding/binary"
	"strconv"
	"sync"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
)

func newWidePrepFixture(workers int) (*wideColumnarCopyWriter, *widePartitionBuf) {
	specs := []columnbatch.ColSpec{{Name: "id", Type: columnbatch.TypeInt64}}
	pb := &widePartitionBuf{strictlyAsc: true}
	pb.wb.ResetSchema(specs...)
	w := &wideColumnarCopyWriter{
		specs:         specs,
		clusterByCols: []int{0},
		poolWorkers:   workers,
		bufs:          []*widePartitionBuf{pb},
	}
	w.resCond = sync.NewCond(&w.resMu)
	return w, pb
}

func queueWidePrep(tb testing.TB, w *wideColumnarCopyWriter, pb *widePartitionBuf, tbl *table, rows int) {
	for i := range rows {
		pb.wb.Cols[0].AppendWideInt64(int64(pb.rowsFlushed) + int64(i))
	}
	pb.wb.Rows = rows
	if err := w.enqueuePartitionBatchLocked(tbl, pb, true); err != nil {
		tb.Fatal(err)
	}
}

// BenchmarkWideCopyPrepare measures COPY dispatch, worker encoding and
// recycling after the consumer releases the block. It excludes file I/O.
func BenchmarkWideCopyPrepare(b *testing.B) {
	const rows = 4096
	w, pb := newWidePrepFixture(1)
	defer w.discard()
	var tbl table
	run := func() {
		base := pb.rowsFlushed + 1
		queueWidePrep(b, w, pb, &tbl, rows)
		if err := w.waitPartitionPrep(pb); err != nil {
			b.Fatal(err)
		}
		if len(pb.pendingBlocks) != 1 || binary.BigEndian.Uint64(pb.pendingBlocks[0].FirstKey()) != base {
			b.Fatal("bad block")
		}
		recordCommittedPartitionLocked(&tbl, pb)
	}
	run()
	run()
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
}

func TestWideCopyPrepareOrderAndReuse(t *testing.T) {
	w, pb := newWidePrepFixture(4)
	defer w.discard()
	var tbl table
	var dst columnbatch.Batch
	for _, count := range []int{39, 3, 39} {
		base := pb.rowsFlushed + 1
		for i := range count {
			// Small jobs can finish while the preceding large job is running.
			n := 1
			if i%4 == 0 {
				n = 8192
			}
			queueWidePrep(t, w, pb, &tbl, n)
		}
		if err := w.waitAllPrep(); err != nil {
			t.Fatal(err)
		}
		if len(pb.pendingBlocks) != count {
			t.Fatalf("got %d blocks, want %d", len(pb.pendingBlocks), count)
		}
		total := 0
		for i := range pb.pendingBlocks {
			b := &pb.pendingBlocks[i]
			if binary.BigEndian.Uint64(b.FirstKey()) != base {
				t.Fatalf("block %d starts out of order", i)
			}
			if err := columnbatch.DecodeWideStripeChunkInto(&dst, b.Stripe(), 0, 1, nil); err != nil || uint64(dst.Cols[0].I64[0]) != base-1 {
				t.Fatalf("block %d lost its input during reuse: %v", i, err)
			}
			base += uint64(b.Rows())
			total += b.ApproxBytes()
		}
		if pb.pendingBytes != total || base != pb.rowsFlushed+1 {
			t.Fatal("incorrect row or byte accounting")
		}
		recordCommittedPartitionLocked(&tbl, pb)
		if len(pb.pendingBlocks) != 0 || pb.pendingBytes != 0 {
			t.Fatal("commit retained live blocks")
		}
	}
}

func TestWideCopyPrepareAbort(t *testing.T) {
	for _, invalid := range []bool{false, true} {
		w, pb := newWidePrepFixture(2)
		var tbl table
		if invalid {
			w.clusterByCols[0] = 100
		}
		queueWidePrep(t, w, pb, &tbl, 4096)
		if invalid && w.waitAllPrep() == nil {
			t.Fatal("invalid job accepted")
		}
		// Abort both an active queue and a failed queue. A second discard
		// from transaction cleanup must be harmless.
		w.discard()
		w.discard()
		if pb.inFlight != 0 || w.totFlight != 0 || pb.pendingBlocks != nil || pb.blockLease != nil || w.jobCh != nil || w.freeJobs != nil {
			t.Fatal("discard retained work")
		}
	}
}

func TestWideCopyPrepareZeroAlloc(t *testing.T) {
	if raceDetectorEnabled() {
		t.Skip("race instrumentation affects allocation counts")
	}
	w, pb := newWidePrepFixture(1)
	defer w.discard()
	var tbl table
	run := func() {
		queueWidePrep(t, w, pb, &tbl, 4096)
		if err := w.waitPartitionPrep(pb); err != nil {
			t.Fatal(err)
		}
		recordCommittedPartitionLocked(&tbl, pb)
	}
	// Both sides of the batch swap need capacity before measuring.
	run()
	run()
	// Measure the group as one operation so even a single allocation
	// across the 30 handoffs cannot round down to zero.
	if got := testing.AllocsPerRun(1, func() {
		for range 30 {
			run()
		}
	}); got != 0 {
		t.Fatalf("wide COPY preparation allocated %.0f times", got)
	}
}

// Conversion happens when concurrent inserts turn an initially empty
// destination into a merge. Returned output arenas may immediately be reused.
func TestWideCopyPrepareConvertAndRecycle(t *testing.T) {
	w, pb := newWidePrepFixture(2)
	defer w.discard()
	w.pkType = columnbatch.TypeInt64
	w.limits.MaxKeyBytes = 256
	var tbl table
	const rows = columnbatch.MaxBatchRows + 17
	queueWidePrep(t, w, pb, &tbl, rows)
	if err := w.waitAllPrep(); err != nil {
		t.Fatal(err)
	}
	if err := w.convertPendingBlocksToBatchesLocked(pb); err != nil {
		t.Fatal(err)
	}
	if pb.blockLease != nil || len(pb.pendingBatchKeys) != rows || len(pb.pendingBatches) != 2 {
		t.Fatal("incomplete staging or retained output arena")
	}

	other, next := newWidePrepFixture(1)
	defer other.discard()
	next.rowsFlushed = rows
	queueWidePrep(t, other, next, &tbl, rows)
	if err := other.waitAllPrep(); err != nil {
		t.Fatal(err)
	}

	var key, num [64]byte
	for i, got := range pb.pendingBatchKeys {
		want, err := appendOrderedCopyPKNumber(key[:0], strconv.AppendInt(num[:0], int64(i), 10), w.limits.MaxKeyBytes)
		if err != nil || len(got) != cap(got) || !bytes.Equal(got, want) ||
			pb.pendingBatches[i/columnbatch.MaxBatchRows].Cols[0].I64[i%columnbatch.MaxBatchRows] != int64(i) {
			t.Fatalf("logical key or value changed after reuse at row %d", i)
		}
	}
}
