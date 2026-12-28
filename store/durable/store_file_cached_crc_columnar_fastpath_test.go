package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestColdMissValidateLoadedFailClosed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cold-validate.vdb")
	f := openTestColumnarFile(t, path)
	opts := Options{
		Durability:       DurabilitySync,
		InlineValueBytes: 128, // force overflow pages for large docs
	}
	col, err := Create(f, opts)
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}
	// Populate both compact leaves and overflow pages.
	largeVal := fmt.Sprintf(`{"payload":"%s"}`, bytes.Repeat([]byte("A"), 2048))
	for i := range 20 {
		key := []byte(fmt.Sprintf("k:%04d", i))
		val := []byte(fmt.Sprintf(`{"id":%d,"tag":"t%d"}`, i, i%4))
		if i == 5 {
			val = []byte(largeVal)
		}
		if _, err := col.Put(key, val); err != nil {
			col.Close()
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	if err := col.Flush(); err != nil {
		col.Close()
		t.Fatalf("Flush: %v", err)
	}
	if err := col.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopen so we inspect the exact durable on-disk PageRefs persisted after Close.
	fReopen := openTestColumnarFile(t, path)
	col, err = Open(fReopen, opts)
	if err != nil {
		fReopen.Close()
		t.Fatalf("Open: %v", err)
	}
	state := col.state.Load()
	storeID := col.storeID
	fileEnd := state.fileEnd
	nextLogical := state.root.NextLogicalID
	gen := state.root.Generation
	pageSize := uint32(col.options.PageSize)

	// Locate the primary leaf ref and an overflow page ref via router + compact leaf.
	router := col.primaryRouter.Load()
	route, ok := router.Route([]byte("k:0005"))
	if !ok {
		col.Close()
		t.Fatal("route k:0005")
	}
	leafRef := route.Ref
	leafLease, err := router.AcquireLeaf(col.cache, route)
	if err != nil {
		col.Close()
		t.Fatal(err)
	}
	stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
		leafLease.Header(), leafLease.Payload(), storeID, route.Bucket,
	)
	if !ok {
		leafLease.Release()
		col.Close()
		t.Fatal("open compact stripe")
	}
	rank, found := stripe.FindKey([]byte("k:0005"))
	if !found {
		leafLease.Release()
		col.Close()
		t.Fatal("k:0005 missing")
	}
	overflowRef, isOv := stripe.OverflowRef(rank)
	if !isOv {
		leafLease.Release()
		col.Close()
		t.Fatal("expected k:0005 to be overflow")
	}
	origLeaf := append([]byte(nil), leafLease.Page()...)
	leafLease.Release()

	ovLease, err := col.cache.Acquire(overflowRef)
	if err != nil {
		col.Close()
		t.Fatal(err)
	}
	origOv := append([]byte(nil), ovLease.Page()...)
	ovLease.Release()

	if err := col.Close(); err != nil {
		t.Fatal(err)
	}

	makeColdCache := func(t *testing.T, backing *os.File) *storeio.PageCache {
		t.Helper()
		v := newFileStorePageValidator(pageSize, 0)
		v.fileEnd.Store(fileEnd)
		v.nextLogicalID.Store(nextLogical)
		v.generation.Store(gen)
		cache, err := storeio.NewPageCache(backing, storeio.PageCacheOptions{
			PageSize:       int(pageSize),
			MaxPageSize:    storeio.CommonPrimaryLeafMaxExtentBytes,
			ResidentBytes:  2 << 20,
			StoreID:        storeID,
			ValidateLoaded: v.validateLoaded,
		})
		if err != nil {
			t.Fatalf("NewPageCache: %v", err)
		}
		return cache
	}

	copyFile := func(t *testing.T, name string) *os.File {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		dst := filepath.Join(dir, name)
		if err := os.WriteFile(dst, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		nf, err := os.OpenFile(dst, os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = nf.Close() })
		return nf
	}

	t.Run("valid_cold_load", func(t *testing.T) {
		nf := copyFile(t, "valid.vdb")
		cache := makeColdCache(t, nf)
		defer cache.Close()
		l1, err := cache.Acquire(leafRef)
		if err != nil {
			t.Fatalf("cold Acquire(leaf): %v", err)
		}
		l1.Release()
		l2, err := cache.Acquire(overflowRef)
		if err != nil {
			t.Fatalf("cold Acquire(overflow): %v", err)
		}
		l2.Release()
	})

	t.Run("corrupt_leaf_payload_bitflip", func(t *testing.T) {
		nf := copyFile(t, "flip-leaf.vdb")
		bad := append([]byte(nil), origLeaf...)
		bad[storeio.PageHeaderSize+8] ^= 0x01
		if _, err := nf.WriteAt(bad, int64(leafRef.Offset)); err != nil {
			t.Fatal(err)
		}
		cache := makeColdCache(t, nf)
		defer cache.Close()
		if _, err := cache.Acquire(leafRef); !errors.Is(err, storeio.ErrPageCorrupt) {
			t.Fatalf("bit-flipped leaf error = %v, want ErrPageCorrupt", err)
		}
	})

	t.Run("wrong_store_id_resealed", func(t *testing.T) {
		nf := copyFile(t, "wrong-storeid.vdb")
		bad := append([]byte(nil), origLeaf...)
		bad[40] ^= 0xff // StoreID byte [40:56] in common page header
		if _, err := storeio.SealPage(bad); err != nil {
			t.Fatal(err)
		}
		if _, err := nf.WriteAt(bad, int64(leafRef.Offset)); err != nil {
			t.Fatal(err)
		}
		cache := makeColdCache(t, nf)
		defer cache.Close()
		if _, err := cache.Acquire(leafRef); !errors.Is(err, storeio.ErrPageCacheReference) {
			t.Fatalf("wrong StoreID error = %v, want ErrPageCacheReference", err)
		}
	})

	t.Run("semantic_corrupt_leaf_resealed", func(t *testing.T) {
		nf := copyFile(t, "semantic-leaf.vdb")
		bad := append([]byte(nil), origLeaf...)
		// Corrupt compact magic bytes & reseal valid CRC so only ValidateLoaded catches it.
		copy(bad[storeio.PageHeaderSize:storeio.PageHeaderSize+4], "XXXX")
		if _, err := storeio.SealPage(bad); err != nil {
			t.Fatal(err)
		}
		if _, err := nf.WriteAt(bad, int64(leafRef.Offset)); err != nil {
			t.Fatal(err)
		}
		cache := makeColdCache(t, nf)
		defer cache.Close()
		if _, err := cache.Acquire(leafRef); !errors.Is(err, storeio.ErrCommonPrimaryLeafCorrupt) {
			t.Fatalf("semantically corrupt leaf error = %v, want ErrCommonPrimaryLeafCorrupt", err)
		}
	})

	t.Run("semantic_corrupt_overflow_resealed", func(t *testing.T) {
		nf := copyFile(t, "semantic-ov.vdb")
		bad := append([]byte(nil), origOv...)
		// Corrupt reserved bytes inside overflow payload header & reseal.
		binary.LittleEndian.PutUint32(bad[storeio.PageHeaderSize+4:storeio.PageHeaderSize+8], 0xdeadbeef)
		if _, err := storeio.SealPage(bad); err != nil {
			t.Fatal(err)
		}
		if _, err := nf.WriteAt(bad, int64(overflowRef.Offset)); err != nil {
			t.Fatal(err)
		}
		cache := makeColdCache(t, nf)
		defer cache.Close()
		if _, err := cache.Acquire(overflowRef); !errors.Is(err, storeio.ErrOverflowPageCorrupt) {
			t.Fatalf("semantically corrupt overflow error = %v, want ErrOverflowPageCorrupt", err)
		}
	})
}

func TestColumnarCyclicCatalogFailsClosed(t *testing.T) {
	const pageSize = 4096
	storeID := [16]byte{7, 8, 9, 10}
	layout, err := storeio.MutableStoreLayout(pageSize)
	if err != nil {
		t.Fatal(err)
	}
	rootOff := layout.DataStart
	branchAOff := rootOff + storeio.GlobalTabletCatalogRootBytes
	branchBOff := branchAOff + storeio.GlobalTabletCatalogNodeBytes
	fileEnd := branchBOff + storeio.GlobalTabletCatalogNodeBytes
	nextLogical := uint64(storeio.PrimaryFirstDynamicLogicalID) + 100

	bounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                storeID,
		SelectedRootGeneration: 5,
		FileEnd:                fileEnd,
		NextLogicalID:          nextLogical,
	}

	rootLogicalID := storeio.GlobalTabletCatalogRootLogicalID
	branch0LogicalID := uint64(storeio.GlobalTabletCatalogBranchPageLogicalIDBase)
	branch1LogicalID := uint64(storeio.GlobalTabletCatalogBranchPageLogicalIDBase) + 1
	leaf0LogicalID := uint64(storeio.GlobalTabletCatalogLeafPageLogicalIDBase)

	branchARef := storeio.PageRef{
		Offset: branchAOff, LogicalID: branch0LogicalID,
		Generation: 5, Length: storeio.GlobalTabletCatalogNodeBytes, Kind: storeio.PagePrimaryCatalog,
	}
	branchBRef := storeio.PageRef{
		Offset: branchBOff, LogicalID: branch1LogicalID,
		Generation: 5, Length: storeio.GlobalTabletCatalogNodeBytes, Kind: storeio.PagePrimaryCatalog,
	}
	rootRef := storeio.PageRef{
		Offset: rootOff, LogicalID: rootLogicalID,
		Generation: 5, Length: storeio.GlobalTabletCatalogRootBytes, Kind: storeio.PagePrimaryCatalog,
	}

	// Build a valid Root pointing to BranchA (at branchAOff).
	rootPage, err := storeio.EncodeGlobalTabletCatalogNode(
		make([]byte, storeio.GlobalTabletCatalogRootBytes),
		storeio.GlobalTabletCatalogNodeHeader{
			StoreID:        storeID,
			Generation:     5,
			LogicalID:      rootLogicalID,
			Kind:           storeio.PagePrimaryCatalog,
			Level:          storeio.GlobalTabletCatalogRoot,
			RootChildLevel: storeio.GlobalTabletCatalogBranch,
			ChildKind:      storeio.PagePrimaryCatalog,
			ChildLength:    storeio.GlobalTabletCatalogNodeBytes,
			PageID:         0,
			Bounds:         bounds,
		},
		[]storeio.GlobalTabletCatalogNodeEntry{
			{ID: 0, Ref: branchARef},
		},
	)
	if err != nil {
		t.Fatalf("encode root: %v", err)
	}

	// Build a valid BranchA whose child slot points to leaf0 at branchBOff,
	// then write a page at branchBOff whose LogicalID matches leaf0LogicalID
	// (so PageCache admits it under ValidateLoaded==nil) but whose level is
	// GlobalTabletCatalogBranch pointing back to branchAOff (forming a cycle!).
	leafRefAtB := storeio.PageRef{
		Offset: branchBOff, LogicalID: leaf0LogicalID,
		Generation: 5, Length: storeio.GlobalTabletCatalogNodeBytes, Kind: storeio.PagePrimaryCatalog,
	}
	branchAPage, err := storeio.EncodeGlobalTabletCatalogNode(
		make([]byte, storeio.GlobalTabletCatalogNodeBytes),
		storeio.GlobalTabletCatalogNodeHeader{
			StoreID:     storeID,
			Generation:  5,
			LogicalID:   branch0LogicalID,
			Kind:        storeio.PagePrimaryCatalog,
			Level:       storeio.GlobalTabletCatalogBranch,
			ChildKind:   storeio.PagePrimaryCatalog,
			ChildLength: storeio.GlobalTabletCatalogNodeBytes,
			PageID:      0,
			Bounds:      bounds,
		},
		[]storeio.GlobalTabletCatalogNodeEntry{
			{ID: 0, Ref: leafRefAtB},
		},
	)
	if err != nil {
		t.Fatalf("encode branchA: %v", err)
	}

	// Case 1: Cycle BranchA -> (leafRefAtB holding Branch level!) -> BranchA (re-sealed).
	cyclicBPage := append([]byte(nil), branchAPage...)
	// Patch page header LogicalID to leaf0LogicalID so PageCache's identity check passes,
	// while keeping payload level == GlobalTabletCatalogBranch (monotonic level violation + cycle!).
	binary.LittleEndian.PutUint64(cyclicBPage[32:40], leaf0LogicalID)
	// Also patch BranchB's 12-byte handle offset to point back to branchAOff.
	mapBytes := int(binary.LittleEndian.Uint32(cyclicBPage[storeio.PageHeaderSize+12 : storeio.PageHeaderSize+16]))
	handleOff := storeio.PageHeaderSize + storeio.GlobalTabletCatalogNodePayloadHeaderBytes + mapBytes
	offUnits := branchAOff / 8
	for i := range 6 {
		cyclicBPage[handleOff+i] = byte(offUnits >> (8 * i))
	}
	if _, err := storeio.SealPage(cyclicBPage); err != nil {
		t.Fatalf("seal cyclicBPage: %v", err)
	}

	// Case 2: Self-looping BranchA whose handle points directly to branchAOff.
	selfLoopBranchA := append([]byte(nil), branchAPage...)
	mapBytesA := int(binary.LittleEndian.Uint32(selfLoopBranchA[storeio.PageHeaderSize+12 : storeio.PageHeaderSize+16]))
	handleOffA := storeio.PageHeaderSize + storeio.GlobalTabletCatalogNodePayloadHeaderBytes + mapBytesA
	for i := range 6 {
		selfLoopBranchA[handleOffA+i] = byte(offUnits >> (8 * i))
	}
	if _, err := storeio.SealPage(selfLoopBranchA); err != nil {
		t.Fatalf("seal selfLoopBranchA: %v", err)
	}

	runCyclicCase := func(t *testing.T, name string, startRef storeio.PageRef, pages map[uint64][]byte) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), name+".vdb")
			f := openTestColumnarFile(t, p)
			defer f.Close()
			if err := f.Truncate(int64(fileEnd)); err != nil {
				t.Fatal(err)
			}
			for off, img := range pages {
				if _, err := f.WriteAt(img, int64(off)); err != nil {
					t.Fatal(err)
				}
			}
			// Intentionally omit ValidateLoaded so the cyclic pages enter cache
			// and exercise the walker/router's own depth & level-transition guards.
			cache, err := storeio.NewPageCache(f, storeio.PageCacheOptions{
				PageSize:      pageSize,
				MaxPageSize:   storeio.GlobalTabletCatalogRootBytes,
				ResidentBytes: 1 << 20,
				StoreID:       storeID,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer cache.Close()

			col := &Table{cache: cache, tableResources: tableResources{storeID: storeID}}
			if _, err := col.routeKeyInPrimaryRoot(startRef, bounds, []byte("probe")); !errors.Is(err, storeio.ErrGlobalTabletCatalogCorrupt) {
				t.Fatalf("routeKeyInPrimaryRoot error = %v, want ErrGlobalTabletCatalogCorrupt", err)
			}
			if err := col.walkPrimaryCatalogLeaves(startRef, bounds, func(storeio.SegmentedTabletRouterRoute) error {
				t.Fatal("unexpected leaf visit on cyclic catalog")
				return nil
			}); !errors.Is(err, storeio.ErrGlobalTabletCatalogCorrupt) {
				t.Fatalf("walkPrimaryCatalogLeaves error = %v, want ErrGlobalTabletCatalogCorrupt", err)
			}
		})
	}

	runCyclicCase(t, "root_branch_cycle_and_level_inversion", rootRef, map[uint64][]byte{
		rootOff:    rootPage,
		branchAOff: branchAPage,
		branchBOff: cyclicBPage,
	})

	runCyclicCase(t, "self_loop_branch", rootRef, map[uint64][]byte{
		rootOff:    rootPage,
		branchAOff: selfLoopBranchA,
	})

	// Case 3: Branch -> BranchB with matching Branch level (level doesn't strictly decrease).
	branchBAsLeaf := append([]byte(nil), branchAPage...)
	binary.LittleEndian.PutUint64(branchBAsLeaf[32:40], branch1LogicalID)
	if _, err := storeio.SealPage(branchBAsLeaf); err != nil {
		t.Fatal(err)
	}
	runCyclicCase(t, "invalid_root_kind", storeio.PageRef{
		Offset: branchBOff, LogicalID: branch1LogicalID, Generation: 5,
		Length: storeio.GlobalTabletCatalogNodeBytes, Kind: storeio.PageOverflow,
	}, map[uint64][]byte{
		branchBOff: branchBAsLeaf,
	})
	_ = branchBRef
}
