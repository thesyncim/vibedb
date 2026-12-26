package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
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

			col := &Table{cache: cache, storeID: storeID}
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

type richColumnarRow struct {
	iConst   int64
	iFor     int64
	iDelta   int64
	iNull    bool
	iVal     int64
	decNull  bool
	decVal   int64
	fVal     float64
	bVal     bool
	sDict    string
	sWide    string
	sNull    bool
	sOpt     string
	dynNull  bool
	dynKind  columnbatch.DynamicKind
	dynBool  bool
	dynI64   int64
	dynF64   float64
	dynBytes []byte
}

func buildRichColumnarRows(startID, count, version int) ([][]byte, *columnbatch.Batch, map[string]richColumnarRow) {
	rng := rand.New(rand.NewSource(int64(startID*31 + version*1009 + 7)))
	keys := make([][]byte, count)
	expected := make(map[string]richColumnarRow, count)
	b := columnbatch.GetBatch()
	b.ResetSchema(
		columnbatch.ColSpec{Name: "i_const", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "i_for", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "i_delta", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "i_nullable", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "dec", Type: columnbatch.TypeDecimal, Scale: 2},
		columnbatch.ColSpec{Name: "f64", Type: columnbatch.TypeFloat64},
		columnbatch.ColSpec{Name: "flag", Type: columnbatch.TypeBool},
		columnbatch.ColSpec{Name: "region", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "wide_lz4", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "opt_str", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "dyn", Type: columnbatch.TypeDynamic},
	)
	wideBase := string(bytes.Repeat([]byte("columnar-wide-payload-block-"), 12))
	for i := range count {
		id := startID + i
		k := fmt.Sprintf("ck:%08d", id)
		keys[i] = []byte(k)

		r := richColumnarRow{
			iConst:  int64(42 + version),
			iFor:    int64(1000 + (id*17+version)%500),
			iDelta:  int64(id)*10 + int64(version) + int64(i%3),
			iNull:   (id+version)%7 == 0,
			iVal:    int64(id*-13 + version),
			decNull: (id+version)%11 == 0,
			decVal:  int64(id*100 + version),
			fVal:    float64(id)*0.25 + float64(version)*0.125,
			bVal:    (id+version)%2 == 0,
			sDict:   fmt.Sprintf("az-%d", (id+version)%6),
			sWide:   fmt.Sprintf("%s-%08d-v%d", wideBase, id, version),
			sNull:   (id+version)%5 == 0,
			sOpt:    fmt.Sprintf("opt-%d-v%d", id%23, version),
			dynNull: (id+version)%9 == 0,
		}
		if id%29 == 0 {
			r.fVal = math.NaN()
		}
		b.Cols[0].AppendInt64(r.iConst)
		b.Cols[1].AppendInt64(r.iFor)
		b.Cols[2].AppendInt64(r.iDelta)
		if r.iNull {
			b.Cols[3].AppendNull()
		} else {
			b.Cols[3].AppendInt64(r.iVal)
		}
		if r.decNull {
			b.Cols[4].AppendNull()
		} else {
			b.Cols[4].AppendDecimal(r.decVal)
		}
		b.Cols[5].AppendFloat64(r.fVal)
		b.Cols[6].AppendBool(r.bVal)
		b.Cols[7].AppendString(r.sDict)
		b.Cols[8].AppendString(r.sWide)
		if r.sNull {
			b.Cols[9].AppendNull()
		} else {
			b.Cols[9].AppendString(r.sOpt)
		}
		if r.dynNull {
			b.Cols[10].AppendNull()
		} else {
			switch (id + version) % 5 {
			case 0:
				r.dynKind = columnbatch.DynBool
				r.dynBool = rng.Intn(2) == 1
				b.Cols[10].AppendDynamicBool(r.dynBool)
			case 1:
				r.dynKind = columnbatch.DynInt64
				r.dynI64 = int64(id*97 + version)
				b.Cols[10].AppendDynamicInt64(r.dynI64)
			case 2:
				r.dynKind = columnbatch.DynFloat64
				r.dynF64 = float64(id) * 1.5
				b.Cols[10].AppendDynamicFloat64(r.dynF64)
			case 3:
				r.dynKind = columnbatch.DynBytes
				r.dynBytes = []byte(fmt.Sprintf("raw-dyn-%d-%d", id, version))
				b.Cols[10].AppendDynamicBytes(r.dynBytes)
			case 4:
				r.dynKind = columnbatch.DynJSON
				r.dynBytes = []byte(fmt.Sprintf(`{"id":%d,"v":%d}`, id, version))
				b.Cols[10].AppendDynamicJSON(r.dynBytes)
			}
		}
		expected[k] = r
	}
	b.Rows = count
	return keys, b, expected
}

func assertRichBatchRow(t testing.TB, b *columnbatch.Batch, row int, want richColumnarRow) {
	t.Helper()
	if b.Cols[0].Int64(row) != want.iConst {
		t.Fatalf("i_const got=%d want=%d", b.Cols[0].Int64(row), want.iConst)
	}
	if b.Cols[1].Int64(row) != want.iFor {
		t.Fatalf("i_for got=%d want=%d", b.Cols[1].Int64(row), want.iFor)
	}
	if b.Cols[2].Int64(row) != want.iDelta {
		t.Fatalf("i_delta got=%d want=%d", b.Cols[2].Int64(row), want.iDelta)
	}
	if b.Cols[3].IsNull(row) != want.iNull || (!want.iNull && b.Cols[3].Int64(row) != want.iVal) {
		t.Fatalf("i_nullable mismatch")
	}
	if b.Cols[4].IsNull(row) != want.decNull || (!want.decNull && b.Cols[4].Int64(row) != want.decVal) {
		t.Fatalf("dec mismatch")
	}
	if math.Float64bits(b.Cols[5].Float64(row)) != math.Float64bits(want.fVal) {
		t.Fatalf("f64 bits mismatch")
	}
	if b.Cols[6].Bool(row) != want.bVal {
		t.Fatalf("flag mismatch")
	}
	if string(b.Cols[7].Bytes(row)) != want.sDict {
		t.Fatalf("region got=%q want=%q", b.Cols[7].Bytes(row), want.sDict)
	}
	if string(b.Cols[8].Bytes(row)) != want.sWide {
		t.Fatalf("wide_lz4 mismatch")
	}
	if b.Cols[9].IsNull(row) != want.sNull || (!want.sNull && string(b.Cols[9].Bytes(row)) != want.sOpt) {
		t.Fatalf("opt_str mismatch")
	}
	if b.Cols[10].IsNull(row) != want.dynNull {
		t.Fatalf("dyn null mismatch")
	}
	if !want.dynNull {
		if b.Cols[10].DynamicKindAt(row) != want.dynKind {
			t.Fatalf("dyn kind got=%v want=%v", b.Cols[10].DynamicKindAt(row), want.dynKind)
		}
		switch want.dynKind {
		case columnbatch.DynBool:
			if b.Cols[10].DynamicBool(row) != want.dynBool {
				t.Fatalf("dyn bool mismatch")
			}
		case columnbatch.DynInt64:
			if b.Cols[10].DynamicInt64(row) != want.dynI64 {
				t.Fatalf("dyn int64 mismatch")
			}
		case columnbatch.DynFloat64:
			if math.Float64bits(b.Cols[10].DynamicFloat64(row)) != math.Float64bits(want.dynF64) {
				t.Fatalf("dyn float64 mismatch")
			}
		case columnbatch.DynBytes, columnbatch.DynJSON:
			if !bytes.Equal(b.Cols[10].DynamicBytes(row), want.dynBytes) {
				t.Fatalf("dyn bytes mismatch")
			}
		}
	}
}

func TestColumnarFastPathParitySnapshotsAndConcurrentWrites(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "columnar-fastpath.vdb")
	f := openTestColumnarFile(t, path)
	col, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}
	defer col.Close()

	// Phase 1: Insert 12,000 rich rows in 4 batches (> MaxBatchRows=4096) to force multi-leaf splits
	// even with tight EncDict/EncDoD/EncALP/EncRLE compression.
	const phase1Rows = 12000
	exp1 := make(map[string]richColumnarRow, phase1Rows)
	for base := 0; base < phase1Rows; base += 3000 {
		keysPart, batchPart, expPart := buildRichColumnarRows(base, 3000, 1)
		if err := col.PutColumnarBatch(keysPart, batchPart); err != nil {
			columnbatch.PutBatch(batchPart)
			t.Fatalf("PutColumnarBatch base=%d: %v", base, err)
		}
		columnbatch.PutBatch(batchPart)
		for k, v := range expPart {
			exp1[k] = v
		}
	}

	if col.primaryRouter.Load().Len() < 3 {
		t.Fatalf("expected multi-leaf columnar layout, got %d leaves", col.primaryRouter.Load().Len())
	}

	snap1, err := col.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot 1: %v", err)
	}
	defer snap1.Close()

	// Phase 2: Concurrently read via GetColumnarInto, ContainsAnyColumnarKey,
	// ScanColumnarInto, and ScanColumnarParallel while mutating (updates + inserts + deletes).
	var stop atomic.Bool
	errCh := make(chan error, 16)
	var wg sync.WaitGroup

	// Concurrent live point-lookup + ContainsAny readers.
	for r := range 4 {
		worker := r
		wg.Add(1)
		go func() {
			defer wg.Done()
			dst := columnbatch.GetBatch()
			defer columnbatch.PutBatch(dst)
			for iter := 0; !stop.Load() && iter < 500; iter++ {
				id := (worker*131 + iter*17) % (phase1Rows + 700)
				k := []byte(fmt.Sprintf("ck:%08d", id))
				found, err := col.GetColumnarInto(k, nil, dst)
				if err != nil {
					errCh <- fmt.Errorf("live GetColumnarInto: %w", err)
					return
				}
				if found && dst.Rows != 1 {
					errCh <- fmt.Errorf("live GetColumnarInto rows=%d want 1", dst.Rows)
					return
				}
				// Also test projected subset & empty projection.
				found2, err := col.GetColumnarInto(k, []int{2, 7, 10}, dst)
				if err != nil {
					errCh <- fmt.Errorf("live GetColumnarInto projected: %w", err)
					return
				}
				if found2 && (dst.Rows != 1 || len(dst.Cols) != 3) {
					errCh <- fmt.Errorf("projected mismatch: rows=%d cols=%d", dst.Rows, len(dst.Cols))
					return
				}
				// Tail reject & mid-range probe.
				_, _, err = col.ContainsAnyColumnarKey([][]byte{[]byte("zz:99999999"), []byte("zz:99999998")})
				if err != nil {
					errCh <- fmt.Errorf("ContainsAnyColumnarKey tail: %w", err)
					return
				}
			}
		}()
	}

	// Concurrent live & historical snapshot scan readers.
	wg.Add(2)
	go func() {
		defer wg.Done()
		dst := columnbatch.GetBatch()
		defer columnbatch.PutBatch(dst)
		for iter := 0; !stop.Load() && iter < 30; iter++ {
			rows := 0
			if err := col.ScanColumnarInto([]int{0, 7, 10}, dst, func(b *columnbatch.Batch) error {
				rows += b.Rows
				return nil
			}); err != nil {
				errCh <- fmt.Errorf("live ScanColumnarInto: %w", err)
				return
			}
			if rows == 0 {
				errCh <- fmt.Errorf("live ScanColumnarInto saw 0 rows")
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for iter := 0; !stop.Load() && iter < 30; iter++ {
			var rows atomic.Int64
			if err := snap1.ScanColumnarParallel(4, []int{1, 8, 10}, func(_ int, b *columnbatch.Batch) error {
				rows.Add(int64(b.Rows))
				return nil
			}); err != nil {
				errCh <- fmt.Errorf("snap1 ScanColumnarParallel: %w", err)
				return
			}
			if rows.Load() != phase1Rows {
				errCh <- fmt.Errorf("snap1 ScanColumnarParallel rows=%d want %d", rows.Load(), phase1Rows)
				return
			}
		}
	}()

	// Writer: update 300 existing rows, append 700 new rows, delete 100 rows.
	updKeys, updBatch, expUpd := buildRichColumnarRows(200, 300, 2)
	if err := col.PutColumnarBatch(updKeys, updBatch); err != nil {
		columnbatch.PutBatch(updBatch)
		t.Fatalf("PutColumnarBatch update: %v", err)
	}
	columnbatch.PutBatch(updBatch)

	newKeys, newBatch, expNew := buildRichColumnarRows(phase1Rows, 700, 3)
	if err := col.PutColumnarBatch(newKeys, newBatch); err != nil {
		columnbatch.PutBatch(newBatch)
		t.Fatalf("PutColumnarBatch append: %v", err)
	}
	columnbatch.PutBatch(newBatch)

	delKeys := make([][]byte, 100)
	for i := range 100 {
		delKeys[i] = []byte(fmt.Sprintf("ck:%08d", i*5))
	}
	if _, err := col.DeleteColumnarKeys(delKeys); err != nil {
		t.Fatalf("DeleteColumnarKeys: %v", err)
	}

	stop.Store(true)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Build expected final map.
	expFinal := make(map[string]richColumnarRow, len(exp1)+len(expNew))
	for k, v := range exp1 {
		expFinal[k] = v
	}
	for k, v := range expUpd {
		expFinal[k] = v
	}
	for k, v := range expNew {
		expFinal[k] = v
	}
	for _, k := range delKeys {
		delete(expFinal, string(k))
	}

	// Verify historical snap1 exact bit-for-bit parity (exercises rooted fallback path!).
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	for id := 0; id < phase1Rows; id += 19 {
		k := fmt.Sprintf("ck:%08d", id)
		found, err := snap1.GetColumnarInto([]byte(k), nil, dst)
		if err != nil || !found {
			t.Fatalf("snap1 GetColumnarInto(%s): found=%v err=%v", k, found, err)
		}
		assertRichBatchRow(t, dst, 0, exp1[k])
	}
	// Keys added after snap1 must NOT exist in snap1.
	if found, err := snap1.GetColumnarInto([]byte("ck:00012300"), nil, dst); err != nil || found {
		t.Fatalf("snap1 exposed future key: found=%v err=%v", found, err)
	}

	// Verify latest table via ResidentPrimaryRouter fast path: exact parity on every sampled row!
	for id := 0; id < phase1Rows+700; id += 7 {
		k := fmt.Sprintf("ck:%08d", id)
		want, wantFound := expFinal[k]
		found, err := col.GetColumnarInto([]byte(k), nil, dst)
		if err != nil {
			t.Fatalf("col GetColumnarInto(%s): %v", k, err)
		}
		if found != wantFound {
			t.Fatalf("col GetColumnarInto(%s) found=%v want=%v", k, found, wantFound)
		}
		if found {
			assertRichBatchRow(t, dst, 0, want)
		}
	}

	// Verify empty projection []int{} on GetColumnarInto.
	if found, err := col.GetColumnarInto([]byte("ck:00000001"), []int{}, dst); err != nil || !found || dst.Rows != 1 || len(dst.Cols) != 0 {
		t.Fatalf("empty projection: found=%v rows=%d cols=%d err=%v", found, dst.Rows, len(dst.Cols), err)
	}

	// Verify ContainsAnyColumnarKey: tail fast-reject, absent mid-range, and present hit.
	if hit, ok, err := col.ContainsAnyColumnarKey([][]byte{[]byte("ck:00015000"), []byte("ck:00015001")}); err != nil || ok || hit != nil {
		t.Fatalf("tail fast-reject: hit=%q ok=%v err=%v", hit, ok, err)
	}
	if hit, ok, err := col.ContainsAnyColumnarKey([][]byte{[]byte("ck:00000000"), []byte("ck:00000005")}); err != nil || ok || hit != nil {
		t.Fatalf("deleted keys reported present: hit=%q ok=%v err=%v", hit, ok, err)
	}
	if hit, ok, err := col.ContainsAnyColumnarKey([][]byte{[]byte("ck:00000000"), []byte("ck:00000251")}); err != nil || !ok || string(hit) != "ck:00000251" {
		t.Fatalf("present key missed: hit=%q ok=%v err=%v", hit, ok, err)
	}

	// Verify ScanColumnarInto & ScanColumnarParallel on latest Snapshot (router fast path!).
	latestSnap, err := col.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer latestSnap.Close()

	var seqRows int
	var seqSum int64
	if err := latestSnap.ScanColumnarInto([]int{2}, dst, func(b *columnbatch.Batch) error {
		seqRows += b.Rows
		s, _, _ := columnbatch.SumInt64(&b.Cols[0], nil)
		seqSum += s
		return nil
	}); err != nil {
		t.Fatalf("latestSnap ScanColumnarInto: %v", err)
	}
	if seqRows != len(expFinal) {
		t.Fatalf("seqRows=%d want %d", seqRows, len(expFinal))
	}

	var parRows atomic.Int64
	var parSum atomic.Int64
	if err := latestSnap.ScanColumnarParallel(4, []int{2}, func(_ int, b *columnbatch.Batch) error {
		parRows.Add(int64(b.Rows))
		s, _, _ := columnbatch.SumInt64(&b.Cols[0], nil)
		parSum.Add(s)
		return nil
	}); err != nil {
		t.Fatalf("latestSnap ScanColumnarParallel: %v", err)
	}
	if int(parRows.Load()) != seqRows || parSum.Load() != seqSum {
		t.Fatalf("parallel mismatch: rows=(%d vs %d) sum=(%d vs %d)", parRows.Load(), seqRows, parSum.Load(), seqSum)
	}
}

func BenchmarkWarmOverlayPutDelete(b *testing.B) {
	dir := b.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "overlay-bench.vdb"), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		b.Fatal(err)
	}
	opts := Options{
		Durability:      DurabilityBufferedVisible,
		RecoveryJournal: false,
		ResidentBytes:   64 << 20,
	}
	col, err := Create(f, opts)
	if err != nil {
		f.Close()
		b.Fatal(err)
	}
	defer col.Close()

	// Fill a realistic 32-64 KiB compact leaf (~1000 records) so the warm overlay
	// Put/Delete path exercises full-size cached leaf lookups.
	const numKeys = 1000
	keys := make([][]byte, numKeys)
	vals := make([][]byte, numKeys)
	for i := range numKeys {
		keys[i] = []byte(fmt.Sprintf("overlay-key-%06d", i))
		vals[i] = []byte(fmt.Sprintf(`{"id":%d,"score":%d,"region":"us-east-%d","tag":"steady-state-payload-%06d"}`, i, i*10, i%4, i))
		if _, err := col.Put(keys[i], vals[i]); err != nil {
			b.Fatal(err)
		}
	}
	if err := col.Flush(); err != nil {
		b.Fatal(err)
	}

	b.Run("WarmOverlayPut", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			idx := i % numKeys
			if _, err := col.Put(keys[idx], vals[idx]); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("WarmOverlayDeletePutPair", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			idx := i % numKeys
			if _, err := col.Delete(keys[idx]); err != nil {
				b.Fatal(err)
			}
			if _, err := col.Put(keys[idx], vals[idx]); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkColdMissPageLoad(b *testing.B) {
	dir := b.TempDir()
	path := filepath.Join(dir, "cold-miss.vdb")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		b.Fatal(err)
	}
	col, err := Create(f, Options{Durability: DurabilityBufferedVisible, RecoveryJournal: false, ResidentBytes: 64 << 20})
	if err != nil {
		f.Close()
		b.Fatal(err)
	}
	// Populate enough varied records to produce multiple full 32-64 KiB compact leaves.
	rng := rand.New(rand.NewSource(123))
	var pad [64]byte
	for i := range 6000 {
		for j := range pad {
			pad[j] = byte('a' + rng.Intn(26))
		}
		k := []byte(fmt.Sprintf("cold-key-%08d", i))
		v := []byte(fmt.Sprintf(`{"id":%d,"group":%d,"pad":"%s"}`, i, i%32, pad))
		if _, err := col.Put(k, v); err != nil {
			col.Close()
			b.Fatal(err)
		}
	}
	if err := col.Flush(); err != nil {
		col.Close()
		b.Fatal(err)
	}
	if err := col.Close(); err != nil {
		b.Fatal(err)
	}
	fReopen, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		b.Fatal(err)
	}
	col, err = Open(fReopen, Options{Durability: DurabilitySync})
	if err != nil {
		fReopen.Close()
		b.Fatal(err)
	}
	state := col.state.Load()
	storeID := col.storeID
	fileEnd := state.fileEnd
	nextLogical := state.root.NextLogicalID
	gen := state.root.Generation
	pageSize := uint32(col.options.PageSize)

	router := col.primaryRouter.Load()
	nLeaves := router.Len()
	refs := make([]storeio.PageRef, 0, nLeaves)
	for rank := range nLeaves {
		r, ok := router.RouteAtRank(rank)
		if ok {
			refs = append(refs, r.Ref)
		}
	}
	if err := col.Close(); err != nil {
		b.Fatal(err)
	}
	if len(refs) < 2 {
		b.Fatalf("expected >= 2 leaves to force cold misses, got %d", len(refs))
	}

	readFile, err := os.Open(path)
	if err != nil {
		b.Fatal(err)
	}
	defer readFile.Close()

	// Size PageCache to hold only 1 max-size leaf so cycling through refs forces a cold miss every iteration.
	validator := newFileStorePageValidator(pageSize, 0)
	validator.fileEnd.Store(fileEnd)
	validator.nextLogicalID.Store(nextLogical)
	validator.generation.Store(gen)

	cache, err := storeio.NewPageCache(readFile, storeio.PageCacheOptions{
		PageSize:       int(pageSize),
		MaxPageSize:    storeio.CommonPrimaryLeafMaxExtentBytes,
		ResidentBytes:  storeio.CommonPrimaryLeafMaxExtentBytes,
		StoreID:        storeID,
		ValidateLoaded: validator.validateLoaded,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer cache.Close()

	b.Run("CompactLeaf", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			ref := refs[i%len(refs)]
			lease, err := cache.Acquire(ref)
			if err != nil {
				b.Fatal(err)
			}
			lease.Release()
		}
	})

	b.Run("Overflow64KiB", func(b *testing.B) {
		ovPath := filepath.Join(b.TempDir(), "cold-ov.vdb")
		ovFile, err := os.OpenFile(ovPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			b.Fatal(err)
		}
		defer ovFile.Close()
		const ovSize = storeio.CommonPrimaryLeafMaxExtentBytes
		layout, err := storeio.MutableStoreLayout(pageSize)
		if err != nil {
			b.Fatal(err)
		}
		ovFileEnd := layout.DataStart + 2*uint64(ovSize)
		if err := ovFile.Truncate(int64(ovFileEnd)); err != nil {
			b.Fatal(err)
		}
		payloadData := bytes.Repeat([]byte("overflow-benchmark-data-block-64"), 1800)
		ovRefs := make([]storeio.PageRef, 2)
		for idx := range 2 {
			off := layout.DataStart + uint64(idx)*uint64(ovSize)
			lid := uint64(50 + idx)
			img, err := storeio.EncodeOverflowPage(
				make([]byte, ovSize),
				storeio.OverflowPageHeader{
					StoreID: storeID, Generation: 2, LogicalID: lid, PageSize: ovSize,
					Total: uint64(len(payloadData)),
				},
				payloadData, ovFileEnd, 200, pageSize,
			)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := ovFile.WriteAt(img, int64(off)); err != nil {
				b.Fatal(err)
			}
			ovRefs[idx] = storeio.PageRef{
				Offset: off, LogicalID: lid, Generation: 2, Length: ovSize, Kind: storeio.PageOverflow,
			}
		}
		ovVal := newFileStorePageValidator(pageSize, 0)
		ovVal.fileEnd.Store(ovFileEnd)
		ovVal.nextLogicalID.Store(200)
		ovVal.generation.Store(2)
		ovCache, err := storeio.NewPageCache(ovFile, storeio.PageCacheOptions{
			PageSize:       int(pageSize),
			MaxPageSize:    ovSize,
			ResidentBytes:  ovSize,
			StoreID:        storeID,
			ValidateLoaded: ovVal.validateLoaded,
		})
		if err != nil {
			b.Fatal(err)
		}
		defer ovCache.Close()

		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			lease, err := ovCache.Acquire(ovRefs[i&1])
			if err != nil {
				b.Fatal(err)
			}
			lease.Release()
		}
	})
}

func BenchmarkColumnarPointLookup4096AndContainsAny(b *testing.B) {
	dir := b.TempDir()
	path := filepath.Join(dir, "col-point.vdb")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		b.Fatal(err)
	}
	col, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		f.Close()
		b.Fatal(err)
	}
	defer col.Close()

	// Pack compact typed rows so leaves pack up to 4096 rows per 64 KiB leaf!
	const totalRows = 16384
	const batchRows = 4096
	allKeys := make([][]byte, 0, totalRows)
	for base := 0; base < totalRows; base += batchRows {
		keys := make([][]byte, batchRows)
		batch := columnbatch.GetBatch()
		batch.ResetSchema(
			columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "score", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "price", Type: columnbatch.TypeFloat64},
			columnbatch.ColSpec{Name: "active", Type: columnbatch.TypeBool},
			columnbatch.ColSpec{Name: "region", Type: columnbatch.TypeBytes},
		)
		for i := range batchRows {
			id := base + i
			keys[i] = []byte(fmt.Sprintf("k%07d", id))
			batch.Cols[0].AppendInt64(int64(id))
			batch.Cols[1].AppendInt64(int64(id % 1000))
			batch.Cols[2].AppendFloat64(float64(id%250) * 0.5)
			batch.Cols[3].AppendBool(id%2 == 0)
			batch.Cols[4].AppendString(fmt.Sprintf("r-%d", id%8))
		}
		batch.Rows = batchRows
		if err := col.PutColumnarBatch(keys, batch); err != nil {
			columnbatch.PutBatch(batch)
			b.Fatal(err)
		}
		columnbatch.PutBatch(batch)
		allKeys = append(allKeys, keys...)
	}

	b.Run("GetColumnarInto_AllCols", func(b *testing.B) {
		dst := columnbatch.GetBatch()
		defer columnbatch.PutBatch(dst)
		if ok, err := col.GetColumnarInto(allKeys[0], nil, dst); err != nil || !ok {
			b.Fatalf("warmup: ok=%v err=%v", ok, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			k := allKeys[(i*997)%len(allKeys)]
			ok, err := col.GetColumnarInto(k, nil, dst)
			if err != nil || !ok {
				b.Fatalf("GetColumnarInto: ok=%v err=%v", ok, err)
			}
		}
	})

	b.Run("GetColumnarInto_Projected2Cols", func(b *testing.B) {
		dst := columnbatch.GetBatch()
		defer columnbatch.PutBatch(dst)
		cols := []int{1, 4}
		if ok, err := col.GetColumnarInto(allKeys[0], cols, dst); err != nil || !ok {
			b.Fatalf("warmup: ok=%v err=%v", ok, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			k := allKeys[(i*997)%len(allKeys)]
			ok, err := col.GetColumnarInto(k, cols, dst)
			if err != nil || !ok {
				b.Fatalf("GetColumnarInto: ok=%v err=%v", ok, err)
			}
		}
	})

	b.Run("ContainsAnyColumnarKey_TailReject64", func(b *testing.B) {
		probe := make([][]byte, 64)
		for i := range probe {
			probe[i] = []byte(fmt.Sprintf("z%07d", i))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, found, err := col.ContainsAnyColumnarKey(probe)
			if err != nil || found {
				b.Fatalf("ContainsAnyColumnarKey: found=%v err=%v", found, err)
			}
		}
	})

	b.Run("ContainsAnyColumnarKey_MidRangeProbe64Absent", func(b *testing.B) {
		probe := make([][]byte, 64)
		for i := range probe {
			probe[i] = []byte(fmt.Sprintf("k%07d!", i*200))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, found, err := col.ContainsAnyColumnarKey(probe)
			if err != nil || found {
				b.Fatalf("ContainsAnyColumnarKey: found=%v err=%v", found, err)
			}
		}
	})
}
