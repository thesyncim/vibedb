package tin

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibedb/internal/memlife"
)

func TestTinSlabOffHeapLifecycleAndFallback(t *testing.T) {
	if got := memlife.TagTinScratch.String(); got != "tin_scratch" {
		t.Fatalf("TagTinScratch.String() = %q, want tin_scratch", got)
	}
	slabPool := sharedTinSlab()
	if slabPool == nil {
		t.Fatal("expected tin off-heap TieredSlab to initialize")
	}

	disable := memlife.EnableDebugTracking()
	defer disable()
	before := memlife.Snapshot()
	_, _, baseSlab, _ := slabPool.TierStats(0)
	_, _, baseOv, _ := slabPool.TierStats(1)

	// 1. Sub-64 KiB stays off TieredSlab.
	small := acquireTinSlab(16 << 10)
	if small.IsOffHeap() {
		small.Release()
		t.Fatal("sub-64 KiB tin slab unexpectedly used off-heap pool")
	}
	small.Release()

	// 2. 64 KiB leases from tier 0.
	s64 := acquireTinSlab(tinSlabSlotBytes)
	_, _, liveSlab, _ := slabPool.TierStats(0)
	if !s64.IsOffHeap() || liveSlab != baseSlab+1 {
		s64.Release()
		t.Fatalf("64 KiB tin lease offHeap=%v live=%d base=%d", s64.IsOffHeap(), liveSlab, baseSlab)
	}
	s64.Release()
	s64.Release()

	// 3. 128 KiB leases from tier 1.
	s128 := acquireTinSlab(128 << 10)
	_, _, liveOv, _ := slabPool.TierStats(1)
	if !s128.IsOffHeap() || liveOv != baseOv+1 {
		s128.Release()
		t.Fatalf("128 KiB tin lease offHeap=%v live=%d base=%d", s128.IsOffHeap(), liveOv, baseOv)
	}
	s128.Release()

	// 4. > 256 KiB spills through MmapBackend.
	s512 := acquireTinSlab(512 << 10)
	if !s512.IsSpill() {
		s512.Release()
		t.Fatal("512 KiB tin lease did not use MmapBackend spill")
	}
	if got := memlife.LiveBytes(memlife.TagTinScratch); got <= before.Tags[memlife.TagTinScratch].LiveBytes {
		s512.Release()
		t.Fatalf("TagTinScratch LiveBytes did not increase: before=%d after=%d",
			before.Tags[memlife.TagTinScratch].LiveBytes, got)
	}
	s512.Release()

	// 5. Pooled SealedReadScratch leases off-heap for >= 64 KiB and releases on release(true).
	sc := getSealedReadScratch()
	_ = sc.ensureHdrBytes(tinSlabSlotBytes)
	_ = sc.ensureRawBytes(128 << 10)
	_, _, liveSlab, _ = slabPool.TierStats(0)
	_, _, liveOv, _ = slabPool.TierStats(1)
	if liveSlab != baseSlab+1 || liveOv != baseOv+1 {
		sc.release(true)
		t.Fatalf("pooled SealedReadScratch did not lease off-heap slabs: slab=%d/%d ov=%d/%d",
			liveSlab, baseSlab+1, liveOv, baseOv+1)
	}
	sc.release(true)
	_, _, liveSlab, _ = slabPool.TierStats(0)
	_, _, liveOv, _ = slabPool.TierStats(1)
	if liveSlab != baseSlab || liveOv != baseOv {
		t.Fatalf("pooled SealedReadScratch leaked slabs: slab=%d/%d ov=%d/%d",
			liveSlab, baseSlab, liveOv, baseOv)
	}

	// 6. Tier 0 exhaustion falls back acquireTinStreamBuf to streamCRCBufPool,
	// overflows acquireTinSlab(64 KiB) to tier 1, and falls back to Go heap once
	// both tiers are full.
	var holders []memlife.SlabLease
	for {
		l, ok := slabPool.AcquireTier(0, tinSlabSlotBytes)
		if !ok {
			break
		}
		holders = append(holders, l)
	}
	defer func() {
		for i := range holders {
			holders[i].Release()
		}
		memlife.AssertDeltaZero(t, before, memlife.TagTinScratch)
	}()

	fbLease, fbBuf := acquireTinStreamBuf()
	if fbLease.slab.IsOffHeap() || fbLease.pooled == nil || len(fbBuf) != 32*1024 {
		fbLease.release()
		t.Fatalf("expected streamCRCBufPool fallback when tier 0 full: offHeap=%v pooled=%v len=%d",
			fbLease.slab.IsOffHeap(), fbLease.pooled != nil, len(fbBuf))
	}
	fbLease.release()

	overflow := acquireTinSlab(tinSlabSlotBytes)
	if !overflow.IsOffHeap() {
		overflow.Release()
		t.Fatal("expected acquireTinSlab(64 KiB) to overflow into tier 1 when tier 0 is full")
	}
	overflow.Release()

	for {
		l, ok := slabPool.AcquireTier(1, tinOverflowSlabBytes)
		if !ok {
			break
		}
		holders = append(holders, l)
	}

	fbSlab := acquireTinSlab(tinSlabSlotBytes)
	if fbSlab.IsOffHeap() {
		fbSlab.Release()
		t.Fatal("expected Go heap fallback when both tin slab tiers are full")
	}
	fbSlab.Release()
}

func TestTinStreamWriteOpenQueryMaterializeCompactZeroLeak(t *testing.T) {
	slabPool := sharedTinSlab()
	if slabPool == nil {
		t.Fatal("expected tin off-heap TieredSlab to initialize")
	}
	_, _, baseSlab, _ := slabPool.TierStats(0)
	_, _, baseOv, _ := slabPool.TierStats(1)

	disable := memlife.EnableDebugTracking()
	defer disable()
	before := memlife.Snapshot()

	docs, _ := buildZipfCorpus(2000)
	ix := freshIndex(docs)

	var buf bytes.Buffer
	if _, err := WriteSealedStream(ix, &buf); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	sr, err := OpenSealedAt(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatal(err)
	}
	q, err := sr.ParseTINQL("common")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := sr.Score(q, 10, nil, nil); err != nil {
		t.Fatal(err)
	}
	mat, err := sr.MaterializeIndex()
	if err != nil {
		t.Fatal(err)
	}
	if mat.Docs() != ix.Docs() {
		t.Fatalf("MaterializeIndex docs=%d, want %d", mat.Docs(), ix.Docs())
	}

	var compactBuf bytes.Buffer
	if _, err := WriteLayeredStream(NewLayered(sr), nil, &compactBuf); err != nil {
		t.Fatal(err)
	}

	_, _, liveSlab, _ := slabPool.TierStats(0)
	_, _, liveOv, _ := slabPool.TierStats(1)
	if liveSlab != baseSlab {
		t.Fatalf("tin slab leaked slots: base=%d live=%d", baseSlab, liveSlab)
	}
	if liveOv != baseOv {
		t.Fatalf("tin overflow slab leaked slots: base=%d live=%d", baseOv, liveOv)
	}
	memlife.AssertDeltaZero(t, before, memlife.TagTinScratch)
}
