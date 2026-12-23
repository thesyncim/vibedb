package storeio

import (
	"errors"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/bitmap"
)

func TestLazyDeleteVLD1CodecAndFailClosed(t *testing.T) {
	reg := NewLazyDeleteRegistry(DefaultLazyCompactWatermarkBps)
	snap := reg.MarkDeleted([]uint32{5, 100, 65536, 65537, 200_000, 100})
	if snap.Generation() != 1 || snap.DeletedCount() != 5 {
		t.Fatalf("unexpected snap: gen=%d card=%d", snap.Generation(), snap.DeletedCount())
	}

	raw, err := snap.MarshalAppend(nil)
	if err != nil {
		t.Fatalf("MarshalAppend: %v", err)
	}
	var decoded LazyDeleteSnapshot
	if err := DecodeLazyDeleteInto(raw, &decoded); err != nil {
		t.Fatalf("DecodeLazyDeleteInto: %v", err)
	}
	if decoded.Generation() != snap.Generation() || decoded.DeletedCount() != snap.DeletedCount() || decoded.WatermarkBps() != DefaultLazyCompactWatermarkBps {
		t.Fatalf("decoded header mismatch: gen=%d card=%d wm=%d", decoded.Generation(), decoded.DeletedCount(), decoded.WatermarkBps())
	}
	for _, id := range []uint32{5, 100, 65536, 65537, 200_000} {
		if !decoded.IsDeleted(id) {
			t.Fatalf("expected row %d deleted after decode", id)
		}
	}
	for _, id := range []uint32{0, 6, 99, 65535, 200_001} {
		if decoded.IsDeleted(id) {
			t.Fatalf("expected row %d live after decode", id)
		}
	}

	// Fail-closed corruption checks.
	for _, cut := range []int{0, 4, vldHeaderLen, len(raw) - 1} {
		var tmp LazyDeleteSnapshot
		if err := DecodeLazyDeleteInto(raw[:cut], &tmp); !errors.Is(err, ErrLazyDeleteCorrupt) {
			t.Fatalf("trunc %d: got %v want ErrLazyDeleteCorrupt", cut, err)
		}
	}
	bad := bytesCloneLocal(raw)
	bad[0] = 'X'
	var tmp LazyDeleteSnapshot
	if err := DecodeLazyDeleteInto(bad, &tmp); !errors.Is(err, ErrLazyDeleteCorrupt) {
		t.Fatalf("bad magic: got %v", err)
	}
	bad = bytesCloneLocal(raw)
	bad[len(bad)-1] ^= 0x04
	if err := DecodeLazyDeleteInto(bad, &tmp); !errors.Is(err, ErrLazyDeleteCorrupt) {
		t.Fatalf("bit flip: got %v", err)
	}
	bad = append(bytesCloneLocal(raw), 0)
	if err := DecodeLazyDeleteInto(bad, &tmp); !errors.Is(err, ErrLazyDeleteCorrupt) {
		t.Fatalf("trailing byte: got %v", err)
	}
}

func bytesCloneLocal(src []byte) []byte {
	dst := make([]byte, len(src))
	copy(dst, src)
	return dst
}

func TestLazyDeleteMultiIndexParityAndMVCC(t *testing.T) {
	const totalRows = 100_000
	const numIndexes = 6
	rng := rand.New(rand.NewPCG(77, 88))

	reg := NewLazyDeleteRegistry(DefaultLazyCompactWatermarkBps)
	idxs := NewLazySecondaryIndexes(reg, numIndexes)

	// Build 6 secondary indexes with varied cardinalities and distributions.
	ref := make([]map[uint64][]uint32, numIndexes)
	for m := range numIndexes {
		ref[m] = make(map[uint64][]uint32)
		buckets := uint64(4 << m) // 4, 8, 16, 32, 64, 128 keys
		for r := range uint32(totalRows) {
			k := uint64(rng.IntN(int(buckets)))
			ref[m][k] = append(ref[m][k], r)
		}
		for k, ids := range ref[m] {
			if err := idxs.SetPosting(m, k, NewPostingBlock(slices.Clone(ids))); err != nil {
				t.Fatal(err)
			}
		}
	}

	// Capture MVCC snapshot BEFORE massive delete (gen 0).
	snapBefore := reg.Current()

	// Massive delete: 35% of rows (exceeds 30% watermark!).
	deleted := make(map[uint32]bool)
	var batch1 []uint32
	for r := range uint32(totalRows) {
		if rng.IntN(100) < 35 {
			deleted[r] = true
			batch1 = append(batch1, r)
		}
	}
	rng.Shuffle(len(batch1), func(i, j int) { batch1[i], batch1[j] = batch1[j], batch1[i] })
	snapAfter := reg.MarkDeleted(batch1)
	if snapAfter.Generation() != 1 || snapAfter.DeletedCount() != uint32(len(deleted)) {
		t.Fatalf("snapAfter mismatch: gen=%d card=%d want=%d", snapAfter.Generation(), snapAfter.DeletedCount(), len(deleted))
	}

	var sc bitmap.Scratch
	var got []uint32
	for m := range numIndexes {
		for k := range uint64(min(8, 4<<m)) {
			// Older MVCC snapshot MUST still see every original row.
			got, dead0, compact0, err := idxs.LookupLiveInto(m, k, got[:0], snapBefore, &sc)
			if err != nil {
				t.Fatal(err)
			}
			if dead0 != 0 || compact0 || !slices.Equal(got, ref[m][k]) {
				t.Fatalf("snapBefore index=%d key=%d mismatch: dead=%d compact=%v len=%d want=%d",
					m, k, dead0, compact0, len(got), len(ref[m][k]))
			}

			// Newer snapshot MUST hide every deleted row and flag lazy compaction.
			var wantLive []uint32
			for _, id := range ref[m][k] {
				if !deleted[id] {
					wantLive = append(wantLive, id)
				}
			}
			got, dead1, compact1, err := idxs.LookupLiveInto(m, k, got[:0], snapAfter, &sc)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, wantLive) {
				t.Fatalf("snapAfter index=%d key=%d live mismatch: got=%d want=%d", m, k, len(got), len(wantLive))
			}
			if int(dead1) != len(ref[m][k])-len(wantLive) {
				t.Fatalf("snapAfter index=%d key=%d dead=%d want=%d", m, k, dead1, len(ref[m][k])-len(wantLive))
			}
			wantCompact := uint64(dead1)*10000 >= uint64(len(ref[m][k]))*uint64(DefaultLazyCompactWatermarkBps)
			if compact1 != wantCompact {
				t.Fatalf("snapAfter index=%d key=%d compact=%v want=%v", m, k, compact1, wantCompact)
			}
		}
	}

	// Verify lazy physical compaction drops dead IDs once safeSnap advances to snapAfter.
	var compactBuf []uint32
	var compacted bool
	var removed uint32
	var err error
	compactBuf, compacted, removed, err = idxs.MaybeCompactBlock(0, 0, compactBuf[:0], snapAfter, &sc)
	if err != nil || !compacted || removed == 0 {
		t.Fatalf("expected lazy compaction on index=0 key=0: compacted=%v removed=%d err=%v", compacted, removed, err)
	}
	// Second lookup after compaction sees 0 dead IDs and does not re-trigger compaction.
	got, dead2, compact2, err := idxs.LookupLiveInto(0, 0, got[:0], snapAfter, &sc)
	if err != nil || dead2 != 0 || compact2 {
		t.Fatalf("post-compact expected dead=0 compact=false, got dead=%d compact=%v err=%v", dead2, compact2, err)
	}
	if !slices.Equal(got, compactBuf) {
		t.Fatalf("post-compact live mismatch")
	}

	// Concurrent MVCC reader + writer race check.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		var localSc bitmap.Scratch
		var localDst []uint32
		for range 50 {
			s := reg.Current()
			localDst, _, _, _ = idxs.LookupLiveInto(1, 0, localDst[:0], s, &localSc)
		}
	}()
	go func() {
		defer wg.Done()
		for i := range 10 {
			reg.MarkDeleted([]uint32{uint32(i * 17), uint32(i*17 + 1)})
		}
	}()
	wg.Wait()
}

func TestLazyDeleteZeroAllocsWarm(t *testing.T) {
	const rows = 65_536
	reg := NewLazyDeleteRegistry(DefaultLazyCompactWatermarkBps)
	idxs := NewLazySecondaryIndexes(reg, 1)
	ids := make([]uint32, rows)
	var del []uint32
	for i := range rows {
		ids[i] = uint32(i)
		if i%5 == 0 {
			del = append(del, uint32(i))
		}
	}
	if err := idxs.SetPosting(0, 42, NewPostingBlock(ids)); err != nil {
		t.Fatal(err)
	}
	snap := reg.MarkDeletedSorted(del)
	raw, err := snap.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}

	var sc bitmap.Scratch
	dst := make([]uint32, 0, rows)
	var decoded LazyDeleteSnapshot

	// Warm both probe and VLD1 decode.
	dst, _, _, err = idxs.LookupLiveInto(0, 42, dst[:0], snap, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if err := DecodeLazyDeleteInto(raw, &decoded); err != nil {
		t.Fatal(err)
	}

	if a := testing.AllocsPerRun(50, func() {
		dst, _, _, err = idxs.LookupLiveInto(0, 42, dst[:0], snap, &sc)
		if err != nil {
			panic(err)
		}
	}); a != 0 {
		t.Fatalf("LookupLiveInto: got %.2f allocs/run, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		if err := DecodeLazyDeleteInto(raw, &decoded); err != nil {
			panic(err)
		}
	}); a != 0 {
		t.Fatalf("DecodeLazyDeleteInto: got %.2f allocs/run, want 0", a)
	}
	if a := testing.AllocsPerRun(100, func() {
		_ = snap.IsDeleted(12345)
	}); a != 0 {
		t.Fatalf("IsDeleted: got %.2f allocs/run, want 0", a)
	}
}

func BenchmarkLazyDelete1M6Indexes(b *testing.B) {
	const totalRows = 1_000_000
	const delRows = 250_000
	const numIndexes = 6

	// Prepare 6 posting lists and a 250k sorted delete batch.
	allIDs := make([]uint32, totalRows)
	for i := range totalRows {
		allIDs[i] = uint32(i)
	}
	delIDs := make([]uint32, delRows)
	for i := range delRows {
		delIDs[i] = uint32(i * 4)
	}
	delSet := make(map[uint32]struct{}, delRows)
	for _, id := range delIDs {
		delSet[id] = struct{}{}
	}

	// Lazy VLD1: stamp 250k deleted rowIDs ONCE across all 6 secondary indexes.
	b.Run("LazyDelete_Stamp_250k_of_1M_6Idx", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			reg := NewLazyDeleteRegistry(DefaultLazyCompactWatermarkBps)
			_ = reg.MarkDeletedSorted(delIDs)
		}
	})

	// Eager baseline: filter/rewrite all 6 secondary index posting lists on delete.
	b.Run("EagerDelete_Rewrite_250k_of_1M_6Idx", func(b *testing.B) {
		postings := make([][]uint32, numIndexes)
		for m := range numIndexes {
			postings[m] = slices.Clone(allIDs)
		}
		out := make([][]uint32, numIndexes)
		for m := range numIndexes {
			out[m] = make([]uint32, 0, totalRows)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			for m := range numIndexes {
				dst := out[m][:0]
				for _, id := range postings[m] {
					if _, drop := delSet[id]; !drop {
						dst = append(dst, id)
					}
				}
				out[m] = dst
			}
		}
	})

	// Warm L1 ANDNOT read probe on a 65,536-row posting block with 25% tombstones.
	reg := NewLazyDeleteRegistry(DefaultLazyCompactWatermarkBps)
	idxs := NewLazySecondaryIndexes(reg, numIndexes)
	blockIDs := allIDs[:65536]
	_ = idxs.SetPosting(0, 1, NewPostingBlock(slices.Clone(blockIDs)))
	snap := reg.MarkDeletedSorted(delIDs[:16384])
	var sc bitmap.Scratch
	dst := make([]uint32, 0, 65536)
	dst, _, _, _ = idxs.LookupLiveInto(0, 1, dst[:0], snap, &sc)

	b.Run("LazyLookup_ANDNOT_64k_25pctDead", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			dst, _, _, _ = idxs.LookupLiveInto(0, 1, dst[:0], snap, &sc)
		}
	})
}
