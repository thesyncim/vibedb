package durable

import (
	"encoding/binary"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

func TestRangeColumnarWideOverflowReleasesLeafLeaseBeforeOverflowRead(t *testing.T) {
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "p0", Type: columnbatch.TypeInt64},
		{Name: "p1", Type: columnbatch.TypeInt64},
		{Name: "p2", Type: columnbatch.TypeInt64},
		{Name: "p3", Type: columnbatch.TypeInt64},
	}
	tbl := openTestColumnarTable(t, specs, Options{Durability: DurabilitySync})

	const rows = 4096
	wb, keys := makeTestWideBatch(specs, rows, false)
	var rng uint64 = 0x517cc1b727220a95
	for c := 1; c < len(specs); c++ {
		for r := range rows {
			rng ^= rng << 13
			rng ^= rng >> 7
			rng ^= rng << 17
			wb.Cols[c].I64[r] = int64(rng)
		}
	}
	if err := tbl.PutColumnarWideBatch(keys, wb, nil, nil); err != nil {
		t.Fatalf("PutColumnarWideBatch: %v", err)
	}

	state := tbl.state.Load()
	route, err := tbl.routeKeyInPrimaryRoot(state.root.PrimaryRoot, tbl.primaryCatalogBounds(state), keys[0])
	if err != nil {
		t.Fatalf("routeKeyInPrimaryRoot: %v", err)
	}
	checkLease, err := tbl.cache.Acquire(route.Ref)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	view, empty, err := admitColumnarPrimaryLeaf(checkLease.Header(), checkLease.Payload(), tbl.storeID, route.Bucket)
	hasStripeOv := err == nil && !empty && view.HasStripeOverflow()
	hasKeysOv := err == nil && !empty && view.HasKeysOverflow()
	checkLease.Release()
	if !hasStripeOv && !hasKeysOv {
		t.Fatalf("expected wide leaf overflow (stripe=%v keys=%v err=%v empty=%v)", hasStripeOv, hasKeysOv, err, empty)
	}

	// Swap in a single-frame-sized cache (just enough for the primary leaf OR one
	// overflow page) to deterministically prove rangeColumnarPrimaryGraphBuffer
	// releases the primary leaf lease before calling readColumnarOverflowBuf.
	// Without the fix, the overflow acquire fails with ErrPageCachePinned.
	origCache := tbl.cache
	tinyCache, err := storeio.NewPageCache(tbl.file, storeio.PageCacheOptions{
		PageSize:      tbl.options.PageSize,
		MaxPageSize:   tbl.options.MaxPageSize,
		ResidentBytes: int64(tbl.options.MaxPageSize),
		StoreID:       tbl.storeID,
	})
	if err != nil {
		t.Fatalf("NewPageCache: %v", err)
	}
	tbl.cache = tinyCache
	defer func() {
		tbl.cache = origCache
		_ = tinyCache.Close()
	}()

	var got int
	var lower, upper [8]byte
	binary.BigEndian.PutUint64(lower[:], 1)
	binary.BigEndian.PutUint64(upper[:], rows+1)
	_, err = tbl.rangeColumnarPrimaryGraphBuffer(
		state, state.root.Generation, lower[:], upper[:], nil, nil,
		func(k, v []byte) error {
			got++
			return nil
		},
	)
	if err != nil {
		t.Fatalf("rangeColumnarPrimaryGraphBuffer with tiny cache: %v", err)
	}
	if got != rows {
		t.Fatalf("scanned %d rows, want %d", got, rows)
	}
}
