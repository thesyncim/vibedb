package durable

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

func makeCompetitiveInlineDoc(id int, version int) []byte {
	var buf []byte
	buf = append(buf, `{"id":`...)
	buf = strconv.AppendInt(buf, int64(id), 10)
	buf = append(buf, `,"tenant":"t`...)
	buf = strconv.AppendInt(buf, int64(id%16), 10)
	buf = append(buf, `","kind":"item","status":"active","seq":`...)
	buf = strconv.AppendInt(buf, int64(version), 10)
	buf = append(buf, `,"score":`...)
	buf = strconv.AppendInt(buf, int64((id*37+version)%10000), 10)
	buf = append(buf, `,"flag":`...)
	if (id+version)&1 == 0 {
		buf = append(buf, "true"...)
	} else {
		buf = append(buf, "false"...)
	}
	buf = append(buf, `,"tag":"tag-`...)
	buf = strconv.AppendInt(buf, int64(id%64), 10)
	buf = append(buf, `","payload":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}`...)
	return buf
}

func makeCompetitiveInlineKey(dst []byte, id int) []byte {
	dst = append(dst[:0], "doc-"...)
	// Zero-padded 8 digits matching typical competitive corpus keys.
	var digits [8]byte
	v := id
	for i := 7; i >= 0; i-- {
		digits[i] = byte('0' + v%10)
		v /= 10
	}
	return append(dst, digits[:]...)
}

func openCompetitiveBufferedTable(tb testing.TB, corpusSize int) (*Table, []string, [][]byte, [][]byte) {
	tb.Helper()
	dir := tb.TempDir()
	path := filepath.Join(dir, "vibedb.db")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = f.Close() })

	opts := Options{
		ResidentBytes:      64 << 20,
		Durability:         DurabilityBufferedVisible,
		Backend:            BackendPortable,
		CheckpointStrength: CheckpointFilesystem,
		MaxBatchDocuments:  1,
		MaxDocumentBytes:   1 << 10,
		BufferCount:        8192,
		QueueSlots:         128,
		GroupLimit:         64,
	}
	bulkOpts := opts
	bulkOpts.MaxBatchDocuments = 0
	bulkOpts.BufferCount = 0

	keys := make([]string, corpusSize)
	docs := make([][]byte, corpusSize)
	repl := make([][]byte, corpusSize)
	records := make([]PrimaryBulkRecord, corpusSize)
	var kbuf [32]byte
	for i := range corpusSize {
		keys[i] = string(makeCompetitiveInlineKey(kbuf[:], i))
		docs[i] = makeCompetitiveInlineDoc(i, 1)
		repl[i] = makeCompetitiveInlineDoc(i, 2)
		records[i] = PrimaryBulkRecord{Key: keys[i], Value: docs[i]}
	}
	if _, err := CreateFromRecords(records, f, bulkOpts); err != nil {
		tb.Fatal(err)
	}
	tbl, err := Open(f, opts)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = tbl.Close() })
	if err := tbl.Flush(); err != nil {
		tb.Fatal(err)
	}
	return tbl, keys, docs, repl
}

func BenchmarkSingleRowPutAndCheckpointProfile(b *testing.B) {
	const corpus = 20000
	tbl, keys, _, repl := openCompetitiveBufferedTable(b, corpus)
	rng := rand.New(rand.NewSource(0x51C5B))
	zipf := rand.NewZipf(rng, 1.01, 1, uint64(corpus-1))
	probe := rand.New(rand.NewSource(7)).Perm(corpus)
	trace := make([]int, 20000)
	for i := range trace {
		trace[i] = probe[int(zipf.Uint64())]
	}
	var keyBuf [32]byte
	b.Run("put_zipf", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			idx := trace[i%len(trace)]
			k := copy(keyBuf[:], keys[idx])
			if _, err := tbl.Put(keyBuf[:k], repl[idx]); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("put_then_flush_10k", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for j := range 10000 {
				idx := trace[j]
				k := copy(keyBuf[:], keys[idx])
				if _, err := tbl.Put(keyBuf[:k], repl[idx]); err != nil {
					b.Fatal(err)
				}
			}
			if err := tbl.Flush(); err != nil {
				b.Fatal(err)
			}
		}
	})
	_ = fmt.Sprint(store.ErrUniqueIndexViolation)
}

func TestSingleRowPutZeroAllocsAndUsedSlotsParity(t *testing.T) {
	// 1. Verify usedSlots O(1) path matches linked-list scan across inserts,
	// updates, per-bucket fold, and full fold.
	overlay := newTestPrimaryUnifiedOverlay(256<<10, primaryUnifiedOverlayBuckets)
	const bucket = storeio.BucketID(19)
	for i := range 200 {
		key := fmt.Appendf(nil, "k-%03d", i)
		hash := uint64(i)*0x9e3779b97f4a7c15 + 1
		slot, ok := overlay.chooseLargeUnindexedSlot(bucket, hash)
		if !ok {
			t.Fatalf("chooseLargeUnindexedSlot failed at %d", i)
		}
		prepared, err := overlay.prepareWithLeafReservation(
			bucket, hash, uint64(i+1), key, []byte(`{"v":1}`),
			0, 0, primaryUnifiedOverlayPut, slot, 4096, i&1 == 0,
			overlayRecordZeroPatch(),
		)
		if err != nil {
			t.Fatalf("prepare %d: %v", i, err)
		}
		overlay.publish(prepared)
		_, disp, gotSlot, gotWide := overlay.lookupWithWide(bucket, hash, key, uint64(i+1))
		if disp != primaryUnifiedOverlayValue || gotSlot != slot || gotWide != (i&1 == 0) {
			t.Fatalf("lookupWithWide(%d) = (%d,%d,%v), want (%d,%d,%v)",
				i, disp, gotSlot, gotWide, primaryUnifiedOverlayValue, slot, i&1 == 0)
		}
		wantWide, err := overlay.pendingKeyReservationWide(bucket, hash, key)
		if err != nil || wantWide != gotWide {
			t.Fatalf("pendingKeyReservationWide(%d) = (%v,%v), want %v", i, wantWide, err, gotWide)
		}
	}
	// Verify every bit in [0,200) slots is reflected in usedSlots (no collision).
	bSlot, found := overlay.bucketSlot(bucket)
	if !found {
		t.Fatal("missing bucket slot")
	}
	entry := &overlay.buckets[bSlot]
	if entry.usedSlotsEpoch.Load() != 1 {
		t.Fatalf("usedSlotsEpoch = %d, want 1", entry.usedSlotsEpoch.Load())
	}
	count := 0
	for i := range entry.usedSlots {
		for x := entry.usedSlots[i].Load(); x != 0; x &= x - 1 {
			count++
		}
	}
	if count != 200 {
		t.Fatalf("usedSlots popcount = %d, want 200", count)
	}
	// Per-bucket fold clears usedSlots cleanly.
	overlay.markBucketFolded(bucket, 200)
	if entry.usedSlotsEpoch.Load() != 0 {
		t.Fatalf("usedSlotsEpoch after markBucketFolded = %d, want 0", entry.usedSlotsEpoch.Load())
	}
	// Full fold also clears usedSlots cleanly and subsequent publish re-seeds with folded+1.
	overlay.markFolded(201, false)
	slot, ok := overlay.chooseLargeUnindexedSlot(bucket, 42)
	if !ok {
		t.Fatal("chooseLargeUnindexedSlot after markFolded failed")
	}
	prepared, err := overlay.prepareWithLeafReservation(
		bucket, 42, 202, []byte("after"), []byte(`{"v":2}`),
		0, 0, primaryUnifiedOverlayPut, slot, 4096, false,
		overlayRecordZeroPatch(),
	)
	if err != nil {
		t.Fatal(err)
	}
	overlay.publish(prepared)
	if entry.usedSlotsEpoch.Load() != 202 {
		t.Fatalf("usedSlotsEpoch after re-seed = %d, want 202", entry.usedSlotsEpoch.Load())
	}

	// 2. Strict warm zero-alloc gate on Table.Put (DurabilityBufferedVisible).
	tbl, keys, _, repl := openCompetitiveBufferedTable(t, 2048)
	var keyBuf [32]byte
	// Warm up key[0] and table contexts.
	for range 16 {
		k := copy(keyBuf[:], keys[0])
		if _, err := tbl.Put(keyBuf[:k], repl[0]); err != nil {
			t.Fatal(err)
		}
	}
	allocs := alloctest.PerRun(100, func() {
		k := copy(keyBuf[:], keys[0])
		if _, err := tbl.Put(keyBuf[:k], repl[0]); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm Table.Put allocs = %.2f, want 0", allocs)
	}
}

func overlayRecordZeroPatch() storeio.CommonPrimaryUnifiedScalarPatch {
	return storeio.CommonPrimaryUnifiedScalarPatch{}
}
