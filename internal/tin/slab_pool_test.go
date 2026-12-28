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
	ovPool := sharedTinOverflowSlab()
	if slabPool == nil || ovPool == nil {
		t.Fatal("expected tin off-heap slab pools to initialize")
	}

	disable := memlife.EnableDebugTracking()
	defer disable()
	before := memlife.Snapshot()
	baseSlab := slabPool.LiveSlots()
	baseOv := ovPool.LiveSlots()

	// 1. Sub-64 KiB stays on Go heap.
	small := acquireTinSlab(16 << 10)
	if small.isOffHeap() {
		small.release()
		t.Fatal("sub-64 KiB tin slab unexpectedly used off-heap pool")
	}
	small.release()

	// 2. 64 KiB leases from tinSlabPool.
	s64 := acquireTinSlab(tinSlabSlotBytes)
	if !s64.isOffHeap() || slabPool.LiveSlots() != baseSlab+1 {
		s64.release()
		t.Fatalf("64 KiB tin lease offHeap=%v live=%d base=%d", s64.isOffHeap(), slabPool.LiveSlots(), baseSlab)
	}
	s64.release()
	s64.release()

	// 3. 128 KiB leases from tinOverflowSlabPool.
	s128 := acquireTinSlab(128 << 10)
	if !s128.isOffHeap() || ovPool.LiveSlots() != baseOv+1 {
		s128.release()
		t.Fatalf("128 KiB tin lease offHeap=%v live=%d base=%d", s128.isOffHeap(), ovPool.LiveSlots(), baseOv)
	}
	s128.release()

	// 4. > 256 KiB uses tinLargeMmap.
	s512 := acquireTinSlab(512 << 10)
	if s512.region == nil {
		s512.release()
		t.Fatal("512 KiB tin lease did not use MmapBackend region")
	}
	if got := memlife.LiveBytes(memlife.TagTinScratch); got <= before.Tags[memlife.TagTinScratch].LiveBytes {
		s512.release()
		t.Fatalf("TagTinScratch LiveBytes did not increase: before=%d after=%d",
			before.Tags[memlife.TagTinScratch].LiveBytes, got)
	}
	s512.release()

	// 5. Pooled SealedReadScratch leases off-heap for >= 64 KiB and releases on release(true).
	sc := getSealedReadScratch()
	_ = sc.ensureHdrBytes(tinSlabSlotBytes)
	_ = sc.ensureRawBytes(128 << 10)
	if slabPool.LiveSlots() != baseSlab+1 || ovPool.LiveSlots() != baseOv+1 {
		sc.release(true)
		t.Fatalf("pooled SealedReadScratch did not lease off-heap slabs: slab=%d/%d ov=%d/%d",
			slabPool.LiveSlots(), baseSlab+1, ovPool.LiveSlots(), baseOv+1)
	}
	sc.release(true)
	if slabPool.LiveSlots() != baseSlab || ovPool.LiveSlots() != baseOv {
		t.Fatalf("pooled SealedReadScratch leaked slabs: slab=%d/%d ov=%d/%d",
			slabPool.LiveSlots(), baseSlab, ovPool.LiveSlots(), baseOv)
	}

	// 6. Pool exhaustion falls back cleanly to streamCRCBufPool / Go heap.
	var holders []memlife.SlabHandle
	for {
		h, _, ok := slabPool.Alloc()
		if !ok {
			break
		}
		holders = append(holders, h)
	}
	defer func() {
		for _, h := range holders {
			if err := slabPool.Free(h); err != nil {
				t.Errorf("free tin slab holder: %v", err)
			}
		}
		memlife.AssertDeltaZero(t, before, memlife.TagTinScratch)
	}()

	fbLease, fbBuf := acquireTinStreamBuf()
	if fbLease.slab.isOffHeap() || fbLease.pooled == nil || len(fbBuf) != 32*1024 {
		fbLease.release()
		t.Fatalf("expected streamCRCBufPool fallback when slab full: offHeap=%v pooled=%v len=%d",
			fbLease.slab.isOffHeap(), fbLease.pooled != nil, len(fbBuf))
	}
	fbLease.release()

	fbSlab := acquireTinSlab(tinSlabSlotBytes)
	if fbSlab.isOffHeap() {
		fbSlab.release()
		t.Fatal("expected Go heap fallback when tin slab pool is full")
	}
	fbSlab.release()
}

func TestTinStreamWriteOpenQueryMaterializeCompactZeroLeak(t *testing.T) {
	slabPool := sharedTinSlab()
	ovPool := sharedTinOverflowSlab()
	if slabPool == nil || ovPool == nil {
		t.Fatal("expected tin off-heap slab pools to initialize")
	}
	baseSlab := slabPool.LiveSlots()
	baseOv := ovPool.LiveSlots()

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

	if slabPool.LiveSlots() != baseSlab {
		t.Fatalf("tin slab leaked slots: base=%d live=%d", baseSlab, slabPool.LiveSlots())
	}
	if ovPool.LiveSlots() != baseOv {
		t.Fatalf("tin overflow slab leaked slots: base=%d live=%d", baseOv, ovPool.LiveSlots())
	}
	memlife.AssertDeltaZero(t, before, memlife.TagTinScratch)
}
