package durable

import (
	"fmt"
	"math"
	"reflect"
	"testing"
)

// Given consecutive compaction failures, then each one doubles the growth
// the next attempt waits for.
func TestTinCompactRetryRowsDoublesPerFailure(t *testing.T) {
	for _, tc := range []struct{ failures, failedRows, want int }{
		{0, 500, 0},
		{1, 500, 1000},
		{2, 500, 2000},
		{3, 500, 4000},
		{40, 500, 500 << 16},
		{1, math.MaxInt / 2, math.MaxInt - 1},
		{2, math.MaxInt / 2, math.MaxInt},
	} {
		if got := tinCompactRetryRows(tc.failures, tc.failedRows); got != tc.want {
			t.Fatalf("tinCompactRetryRows(%d, %d) = %d, want %d", tc.failures, tc.failedRows, got, tc.want)
		}
	}
}

// Given a layered derivation, then the derived generation shares its base's
// immutable key, slot, key-to-ordinal, leaf-ref, and per-bucket key tables COW
// while routing per-derivation mutations solely into its own delta overlays so
// a later derivation never writes into its base's.
func TestTinDerivationCopiesOrdinalTables(t *testing.T) {
	_, c := openReopenedLayeredFixture(t, t.TempDir(), 1200)
	old, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	base, err := c.tinBuild(old)
	if err != nil {
		t.Fatal(err)
	}
	mustPut(t, c, "doc-00042", layeredDoc(42, 90))
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	derived, err := c.tinBuild(snap)
	if err != nil {
		t.Fatal(err)
	}
	if len(derived.layers) == 0 || derived.sharesBase {
		t.Fatal("setup: the derived build is not a layered derivation")
	}
	if &derived.keys[0] != &base.keys[0] || &derived.slots.slots[0] != &base.slots.slots[0] {
		t.Fatal("expected COW derived build to share immutable base key and slot slices")
	}
	// Verify base ordinal metadata was not mutated by the derived update.
	if baseSlot, ok := base.slots.slotAt(42); !ok || base.keyAt(42) == nil {
		t.Fatalf("base ordinal 42 corrupted: slot=%+v ok=%v", baseSlot, ok)
	}
	if reflect.ValueOf(derived.baseKeyToOrdinal).UnsafePointer() != reflect.ValueOf(base.baseKeyToOrdinal).UnsafePointer() ||
		reflect.ValueOf(derived.baseBucketKeys).UnsafePointer() != reflect.ValueOf(base.baseBucketKeys).UnsafePointer() ||
		reflect.ValueOf(derived.leafRefs).UnsafePointer() != reflect.ValueOf(base.leafRefs).UnsafePointer() {
		t.Fatal("expected COW derived build to share immutable base key-to-ordinal, bucket-key, and leaf-ref maps")
	}
	if len(derived.deltaBucketKeys) == 0 || len(derived.deltaBucketKeys) >= len(base.baseBucketKeys) {
		t.Fatalf("expected O(delta) bucket overrides, got %d of %d", len(derived.deltaBucketKeys), len(base.baseBucketKeys))
	}
	if base.deltaBucketKeys != nil || base.deltaKeyToOrdinal != nil || base.deltaLeafRefs != nil {
		t.Fatal("derived update mutated base build delta overlays")
	}
}

// Given several layered generations over one base file and then a layered
// derivation that declines for size, when later generations build, then
// none of them derives over that file again — not from the build that
// declined, nor from an older sibling layered over the same file — and each
// derives from the newer heap build instead of rescanning.
func TestTinLayeredDeclineNotRetriedOverSameBase(t *testing.T) {
	setTinCompactRows(t, math.MaxInt/8)
	_, c := openReopenedLayeredFixture(t, t.TempDir(), 3000)
	stopTinSaver(c)
	c.tinCompactor.mu.Lock()
	c.tinCompactor.closed = true
	c.tinCompactor.mu.Unlock()
	_ = tinSearchKeys(t, c, "apple")
	var file *tinBaseFile
	c.tinMu.Lock()
	for _, b := range c.tinBuilds {
		if len(b.readers) > 0 {
			file = b.base
		}
	}
	c.tinMu.Unlock()
	if file == nil {
		t.Fatal("setup: no sidecar base loaded")
	}
	write := func(step int) {
		t.Helper()
		mustPut(t, c, fmt.Sprintf("doc-%05d", (step*997+13)%3000), layeredDoc(step, 60))
		_ = tinSearchKeys(t, c, "apple")
	}
	// One write's rows set the decline bound: past 4 x rows/2, so about the
	// third layered generation over the file declines.
	write(0)
	c.tinMu.Lock()
	rows := 0
	for _, b := range c.tinBuilds {
		if b.base == file && len(b.layers) > 0 {
			rows = max(rows, b.compactionRows())
		}
	}
	c.tinMu.Unlock()
	if rows == 0 {
		t.Fatal("setup: the first write derived no layered build")
	}
	setTinCompactRows(t, max(1, rows/2))
	step := 1
	for ; step < 12; step++ {
		write(step)
		c.tinMu.Lock()
		declines := c.tinLayeredDeclines
		c.tinMu.Unlock()
		if declines > 0 {
			break
		}
	}
	c.tinMu.Lock()
	siblings := 0
	for _, b := range c.tinBuilds {
		if b.base == file && len(b.layers) > 0 {
			siblings++
		}
	}
	declinedAt, declines := file.declinedAt, c.tinLayeredDeclines
	full, incremental := c.tinFullBuilds, c.tinIncrementalBuilds
	c.tinMu.Unlock()
	if declines != 1 || declinedAt == 0 {
		t.Fatalf("setup: %d size declines (file declined at %d), want one", declines, declinedAt)
	}
	if siblings < 2 {
		t.Fatalf("setup: %d layered builds over the file cached at the decline, want at least 2", siblings)
	}
	for i := 0; i < 4; i++ {
		write(step + 1 + i)
	}
	c.tinMu.Lock()
	gotDeclinedAt, gotDeclines := file.declinedAt, c.tinLayeredDeclines
	gotFull, gotIncremental := c.tinFullBuilds, c.tinIncrementalBuilds
	c.tinMu.Unlock()
	if gotDeclines != 1 || gotDeclinedAt != declinedAt {
		t.Fatalf("later generations derived over the declined file again: %d declines, declined at %d then %d", gotDeclines, declinedAt, gotDeclinedAt)
	}
	if gotFull != full || gotIncremental != incremental+4 {
		t.Fatalf("full %d -> %d, incremental %d -> %d: want every later generation derived, none scanned", full, gotFull, incremental, gotIncremental)
	}
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	assertLayeredDurableParity(t, c, snap, "after the decline", false)
}
