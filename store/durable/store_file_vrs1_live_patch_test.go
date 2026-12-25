package durable

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func buildTestVRS1Table(t *testing.T, rows int, withNullVal bool) *TableVRS1Index {
	t.Helper()
	schema, err := CompileTypedTupleSchema([]TypedColumnSpec{
		{Name: "id", Kind: TypedColInt64},
		{Name: "grp", Kind: TypedColInt64},
		{Name: "val", Kind: TypedColInt64},
		{Name: "body", Kind: TypedColText},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Build a minimal in-memory TableVRS1Index via the stripe builder.
	var sc TypedTupleStripeScratch
	sc.ensure(schema, rows)
	for r := range rows {
		pk := int64(r + 1)
		sc.ints[0][r] = pk
		sc.ints[1][r] = pk % 8
		if withNullVal && r == 10 {
			sc.nulls[2][r>>3] |= 1 << (uint(r) & 7)
			sc.ints[2][r] = 0
		} else {
			sc.ints[2][r] = pk * 10
		}
		sc.texts[3][r] = fmt.Appendf(nil, "doc-%d", pk)
	}
	rawStripe, err := storeio.EncodeCompactVRT1StripeInto(nil, schema.stripe, rows, sc.inputs, &sc.stripe)
	if err != nil {
		t.Fatal(err)
	}
	stripe, err := storeio.OpenCompactVRT1Stripe(rawStripe, schema.stripe)
	if err != nil {
		t.Fatal(err)
	}
	pkVals := make([]int64, rows)
	for r := range rows {
		pkVals[r] = int64(r + 1)
	}
	return &TableVRS1Index{
		Identity: SnapshotIdentity{
			StoreID:    [16]byte{1, 2, 3, 4},
			Generation: 7,
			FileEnd:    uint64(len(rawStripe)),
		},
		RowCount:  rows,
		PKCol:     0,
		schema:    schema,
		rawStripe: rawStripe,
		stripe:    stripe,
		pkVals:    pkVals,
	}
}

func TestVRS1LivePatchBasicsAndFailClosed(t *testing.T) {
	idx := buildTestVRS1Table(t, 128, true)
	defer idx.InvalidateLivePatch()

	// Unpatched reads return false (caller reads base VRS1).
	if _, ok := idx.ReadLivePointRowInt64(0, 2); ok {
		t.Fatal("expected unpatched read to return false")
	}
	// Patching PK column or non-int64 column fails closed.
	if idx.ApplyLiveInt64Patch("id", 1, 999) {
		t.Fatal("expected PK patch to fail closed")
	}
	if idx.ApplyLiveInt64Patch("body", 1, 999) {
		t.Fatal("expected text column patch to fail closed")
	}
	// Valid patch on val column updates row atomically and preserves neighbors.
	if !idx.ApplyLiveInt64Patch("val", 5, 55555) {
		t.Fatal("expected ApplyLiveInt64Patch(val, 5, 55555) to succeed")
	}
	if got, ok := idx.ReadLivePointRowInt64(4, 2); !ok || got != 55555 {
		t.Fatalf("row 4 val = (%d, %v), want (55555, true)", got, ok)
	}
	if got, ok := idx.ReadLivePointRowInt64(5, 2); !ok || got != 60 {
		t.Fatalf("row 5 val = (%d, %v), want (60, true)", got, ok)
	}
	// Base NULL row (row 10, pk=11) fails closed and is marked mutated.
	if idx.ApplyLiveInt64Patch("val", 11, 777) {
		t.Fatal("expected patch over NULL base row to fail closed")
	}
	if _, ok := idx.ReadLivePointRowInt64(10, 2); ok {
		t.Fatal("expected NULL base row read to return false")
	}
	// MarkRowMutated prevents further patching and forces fallback.
	idx.MarkRowMutated(5)
	if idx.ApplyLiveInt64Patch("val", 5, 99999) {
		t.Fatal("expected patch on mutated row to fail closed")
	}
	if _, ok := idx.ReadLivePointRowInt64(4, 2); ok {
		t.Fatal("expected mutated row read to return false")
	}
	// Out-of-base PK sets hasInsertedOutsideDense.
	if idx.ApplyLiveInt64Patch("val", 9999, 1) {
		t.Fatal("expected out-of-base PK patch to fail closed")
	}
	if !idx.LivePatch().HasInsertedOutsideDense() {
		t.Fatal("expected HasInsertedOutsideDense=true")
	}
	// Zero-alloc gate on warm ReadLivePointRowInt64.
	lp := idx.LivePatch()
	allocs := alloctest.PerRun(500, func() {
		got, ok := lp.ReadLivePointRowInt64(0, 2)
		if !ok || got != 10 {
			t.Fatalf("got (%d, %v), want (10, true)", got, ok)
		}
	})
	if allocs != 0 {
		t.Fatalf("ReadLivePointRowInt64 warm allocs = %.2f, want 0", allocs)
	}
	// Invalidate detaches and fails closed.
	idx.InvalidateLivePatch()
	if _, ok := lp.ReadLivePointRowInt64(0, 2); ok {
		t.Fatal("expected invalidated live patch read to return false")
	}
	if idx.LivePatch() != nil {
		t.Fatal("expected nil LivePatch after InvalidateLivePatch")
	}
}

func TestVRS1LivePatch16GoroutinesRace(t *testing.T) {
	idx := buildTestVRS1Table(t, 512, false)
	defer idx.InvalidateLivePatch()

	lp := idx.EnsureLivePatch()
	const workers = 16
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(workers + 2)

	for w := range workers {
		go func(id int) {
			defer wg.Done()
			for i := range 1000 {
				if stop.Load() {
					return
				}
				row := (id*31 + i) % 512
				if i%7 == 0 {
					idx.ApplyLiveInt64Patch("val", int64(row+1), int64(10000+i))
				} else {
					_, _ = lp.ReadLivePointRowInt64(row, 2)
				}
			}
		}(w)
	}
	go func() {
		defer wg.Done()
		for i := range 200 {
			idx.MarkRowMutated(int64(1 + (i*13)%512))
		}
	}()
	go func() {
		defer wg.Done()
		for range 50 {
			_ = idx.LivePatch()
		}
		stop.Store(true)
		idx.InvalidateLivePatch()
	}()
	wg.Wait()
}

func TestVRS1DeltaOverlayOverflowZeroAllocsAndNoStorm(t *testing.T) {
	dir := t.TempDir()
	dbFile, err := OpenDatabase(dir, DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer dbFile.Close()
	tbl, err := dbFile.CreateTable("items", Options{})
	if err != nil {
		t.Fatal(err)
	}
	schema, err := CompileTypedTupleSchema([]TypedColumnSpec{
		{Name: "id", Kind: TypedColInt64},
		{Name: "val", Kind: TypedColInt64},
	})
	if err != nil {
		t.Fatal(err)
	}
	var keyBuf [32]byte
	for i := 1; i <= 16; i++ {
		key := orderedkey.AppendInt64Ascending(keyBuf[:0], int64(i))
		doc := fmt.Appendf(nil, `{"id":%d,"val":%d}`, i, i*10)
		if _, err := tbl.Put(key, doc); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	idx, err := BuildTableVRS1FromSnapshot(snap, schema, 0)
	_ = snap.Close()
	if err != nil {
		t.Fatal(err)
	}
	tbl.AttachVRS1(idx)

	// Mutate > VRS1MaxDeltaRows distinct keys so the overlay permanently exceeds VRS1MaxDeltaRows.
	for i := 1; i <= VRS1MaxDeltaRows+64; i++ {
		key := orderedkey.AppendInt64Ascending(keyBuf[:0], int64(i))
		doc := fmt.Appendf(nil, `{"id":%d,"val":%d}`, i, i*20)
		if _, err := tbl.Put(key, doc); err != nil {
			t.Fatal(err)
		}
	}

	// Prime negative-cache sentinel once.
	if _, _, ok := tbl.AttachedVRS1LiveWithDelta(); ok {
		t.Fatal("expected AttachedVRS1LiveWithDelta to decline after >VRS1MaxDeltaRows mutations")
	}

	// Subsequent calls across 16 goroutines must be race-free and strictly 0 allocs/run.
	var wg sync.WaitGroup
	wg.Add(16)
	for range 16 {
		go func() {
			defer wg.Done()
			for range 200 {
				if _, _, ok := tbl.AttachedVRS1LiveWithDelta(); ok {
					t.Error("expected permanent decline after overflow sentinel")
					return
				}
			}
		}()
	}
	wg.Wait()

	allocs := alloctest.PerRun(500, func() {
		if _, _, ok := tbl.AttachedVRS1LiveWithDelta(); ok {
			t.Fatal("expected decline")
		}
	})
	if allocs != 0 {
		t.Fatalf("AttachedVRS1LiveWithDelta after overflow allocs/run = %.2f, want 0", allocs)
	}
}
