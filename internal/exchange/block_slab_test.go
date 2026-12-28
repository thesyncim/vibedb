package exchange

import (
	"bytes"
	"context"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/query"
)

func TestBlockArenaOffHeapZeroLeakAndFallback(t *testing.T) {
	pool := sharedBlockArenaSlab()
	if pool == nil {
		t.Fatal("expected blockArenaSlabPool to initialize")
	}
	_, _, baseLive, _ := pool.TierStats(0)

	disable := memlife.EnableDebugTracking()
	defer disable()
	before := memlife.Snapshot()

	var b block
	b.held = colwire.NewRows(1, 0)
	b.reset(1)
	b.size = blockArenaSlabMinBytes

	big := append([]byte{'"'}, bytes.Repeat([]byte("x"), 2000)...)
	big = append(big, '"')
	rows := colwire.NewRows(1, 4)
	for range 4 {
		rows.AppendRow(query.QuotedStringCell(big))
	}
	if err := b.addLegacy(nil, &rows); err != nil {
		t.Fatal(err)
	}
	if !b.arenaLease.IsOffHeap() {
		b.reset(1)
		t.Fatal("expected legacy block arena >= 64 KiB to lease from off-heap slab")
	}
	_, _, live, _ := pool.TierStats(0)
	if live != baseLive+1 {
		b.reset(1)
		t.Fatalf("LiveSlots=%d, want %d", live, baseLive+1)
	}

	out, err := b.finish(nil, nil)
	if err != nil || len(out) == 0 {
		b.reset(1)
		t.Fatalf("finish: len=%d err=%v", len(out), err)
	}
	_, _, live, _ = pool.TierStats(0)
	if b.arenaLease.IsOffHeap() || live != baseLive {
		b.reset(1)
		t.Fatalf("finish leaked arena slab: offHeap=%v live=%d base=%d",
			b.arenaLease.IsOffHeap(), live, baseLive)
	}
	b.reset(1)

	// Drain pool to verify clean heap fallback when exhausted.
	var holders []memlife.SlabLease
	for {
		l, ok := pool.AcquireTier(0, blockArenaSlabSlotBytes)
		if !ok {
			break
		}
		holders = append(holders, l)
	}
	defer func() {
		for i := range holders {
			holders[i].Release()
		}
		memlife.AssertDeltaZero(t, before, memlife.TagStorageSlab)
	}()

	b.size = blockArenaSlabMinBytes
	if err := b.addLegacy(nil, &rows); err != nil {
		t.Fatal(err)
	}
	if b.arenaLease.IsOffHeap() {
		b.reset(1)
		t.Fatal("expected heap fallback when block arena slab pool is full")
	}
	b.reset(1)

	// Verify Producer.Finish releases cleanly.
	p, err := NewPartitioner([]uint16{0}, 2)
	if err != nil {
		t.Fatal(err)
	}
	prod, err := NewProducer(p, 1, 16, 256<<10, 2*256<<10, 0, &countingSink{})
	if err != nil {
		t.Fatal(err)
	}
	if err := prod.Add(context.Background(), &rows); err != nil {
		t.Fatal(err)
	}
	if err := prod.Finish(context.Background()); err != nil {
		t.Fatal(err)
	}
}
