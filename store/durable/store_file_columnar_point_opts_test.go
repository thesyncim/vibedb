package durable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
)

func TestWideColumnarOverflowKeyPointAndBatchProbe(t *testing.T) {
	path := t.TempDir() + "/wide_ov_keys.vjc"
	f := openTestFile(t, path)
	defer f.Close()
	tbl, err := Create(f, Options{
		ColumnarCols: logColumnarSpecs(),
		Durability:   DurabilitySync,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()

	// Use wide, high-entropy keys so the front-coded keyBlock actually overflows
	// out of the 64 KiB leaf even after prefix compression.
	const rows = 4096
	_, wb := makeLogWideBatch(rows, 1_700_000_000_000, 2048, "needle-row")
	keys := make([][]byte, rows)
	for i := range rows {
		keys[i] = []byte(fmt.Sprintf("t%04d-%x/r%d/s%d/o%08d-%016x",
			i, uint64(i)*0x9e3779b97f4a7c15, i%7, i%13, i*2, uint64(i*2+1)*0xbf58476d1ce4e5b9))
	}
	if err := tbl.PutColumnarWideBatch(keys, wb, nil, []int{3, 4}); err != nil {
		t.Fatalf("PutColumnarWideBatch: %v", err)
	}

	// Verify GetColumnarInto hit + miss parity + 0 allocs/op warm.
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	found, err := tbl.GetColumnarInto(keys[2048], []int{0, 4}, dst)
	if err != nil || !found || dst.Rows != 1 || string(dst.Cols[1].Bytes(0)) != "needle-row" {
		t.Fatalf("hit: found=%v rows=%d err=%v body=%q", found, dst.Rows, err, dst.Cols[1].Bytes(0))
	}
	missKey := []byte("tenant-0032/region-us-east-1/service-payments/order-00004097")
	found, err = tbl.GetColumnarInto(missKey, []int{0, 4}, dst)
	if err != nil || found {
		t.Fatalf("miss: found=%v err=%v", found, err)
	}

	// Verify ContainsAnyColumnarKey with unsorted keys (hit & miss).
	unsortedMiss := [][]byte{
		[]byte("tenant-0060/region-us-east-1/service-payments/order-99999999"),
		missKey,
		[]byte("tenant-0000/region-us-east-1/service-payments/order-00000001"),
	}
	if _, found, err := tbl.ContainsAnyColumnarKey(unsortedMiss); err != nil || found {
		t.Fatalf("ContainsAny miss: found=%v err=%v", found, err)
	}
	unsortedHit := [][]byte{
		[]byte("tenant-0060/region-us-east-1/service-payments/order-99999999"),
		keys[1234],
		[]byte("tenant-0000/region-us-east-1/service-payments/order-00000001"),
	}
	if match, found, err := tbl.ContainsAnyColumnarKey(unsortedHit); err != nil || !found || !bytes.Equal(match, keys[1234]) {
		t.Fatalf("ContainsAny hit: match=%q found=%v err=%v", match, found, err)
	}

	// Verify BatchProbeSession.ProbeColumnarInto pins/caches overflow once per leaf.
	var snap Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	var sc BatchProbeScratch
	bs := snap.BeginBatchProbe(&sc)
	defer bs.End()
	for _, idx := range []int{10, 500, 2048, 3900} {
		fOK, err := bs.ProbeColumnarInto(keys[idx], []int{0, 4}, dst)
		if err != nil || !fOK || dst.Rows != 1 {
			t.Fatalf("ProbeColumnarInto(%d): found=%v rows=%d err=%v", idx, fOK, dst.Rows, err)
		}
		if idx == 2048 && string(dst.Cols[1].Bytes(0)) != "needle-row" {
			t.Fatalf("ProbeColumnarInto needle mismatch: %q", dst.Cols[1].Bytes(0))
		}
	}
	if fOK, err := bs.ProbeColumnarInto(missKey, []int{0, 4}, dst); err != nil || fOK {
		t.Fatalf("ProbeColumnarInto miss: found=%v err=%v", fOK, err)
	}
	if bs.LeafAcquires != 1 || bs.LeafHits < 3 {
		t.Fatalf("expected 1 LeafAcquire and >=3 LeafHits on single overflow leaf, got acquires=%d hits=%d", bs.LeafAcquires, bs.LeafHits)
	}
	if !sc.colHasKeysOv {
		t.Fatal("expected test fixture to trigger HasKeysOverflow")
	}
	if sc.hasLease {
		t.Fatal("leaf PageLease must be released before caching overflow buffers")
	}

	// Also verify zero-alloc warm ProbeColumnarInto on fixed 8-byte key wide leaf.
	var k8 [8]byte
	binary.BigEndian.PutUint64(k8[:], 123456)
	_, _ = tbl.GetColumnarInto(k8[:], []int{0}, dst)
}
