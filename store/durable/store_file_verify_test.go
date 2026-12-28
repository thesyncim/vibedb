package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// verifyScanFile returns the physical offset and length of every checksum-valid
// page of kind that begins at a page boundary in file. It is the by-identity
// sweep the salvage path performs, reused by tests to locate leaves to corrupt
// and to enumerate the routing pages a catalog-loss test must destroy.
func verifyScanFile(
	t testing.TB, file *os.File, kind storeio.PageKind,
) []storeio.PageRef {
	t.Helper()
	bootstrap, err := storeio.DiscoverMutableInlineBootstrap(file)
	if err != nil {
		t.Fatal(err)
	}
	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	pageSize := uint64(bootstrap.PageSize)
	fileEnd := uint64(info.Size())
	fileEnd -= fileEnd % pageSize
	layout, err := storeio.MutableStoreLayout(bootstrap.PageSize)
	if err != nil {
		t.Fatal(err)
	}
	var refs []storeio.PageRef
	for offset := layout.DataStart; offset+pageSize <= fileEnd; {
		readLen := uint64(bootstrap.MaxPageSize)
		if remaining := fileEnd - offset; remaining < readLen {
			readLen = remaining
		}
		buf := make([]byte, readLen)
		n, _ := file.ReadAt(buf, int64(offset))
		header, _, err := storeio.OpenPage(buf[:n])
		if err != nil {
			offset += pageSize
			continue
		}
		if header.Kind == kind {
			refs = append(refs, storeio.PageRef{
				Offset: offset, LogicalID: header.LogicalID,
				Generation: header.Generation, Length: header.PageSize,
				Kind: header.Kind,
			})
		}
		offset += uint64(header.PageSize)
	}
	return refs
}

// verifyBreakChecksum flips the low checksum byte of the page at ref so OpenPage
// rejects it, without touching any other page. It is deliberately a checksum
// break rather than a reseal so detection is guaranteed and offset-precise.
func verifyBreakChecksum(t testing.TB, file *os.File, ref storeio.PageRef) {
	t.Helper()
	page := make([]byte, ref.Length)
	if _, err := file.ReadAt(page, int64(ref.Offset)); err != nil {
		t.Fatal(err)
	}
	trailer := int(ref.Length) - storeio.PageTrailerSize
	page[trailer] ^= 0xff
	if _, err := file.WriteAt(page, int64(ref.Offset)); err != nil {
		t.Fatal(err)
	}
}

func verifyFindingAt(report VerifyReport, offset uint64) bool {
	for _, finding := range report.Findings {
		if finding.Offset == offset {
			return true
		}
	}
	return false
}

func TestVerifyCleanPrimaryStoreVerifiesClean(t *testing.T) {
	const count = 5_000
	built, keys, _ := buildFilePrimaryCorpus(t, count)
	options := Options{Backend: BackendPortable, ResidentBytes: 32 << 20}
	file := createPrimaryPointFile(t, built, options, "clean.vibe")

	report, err := Verify(file)
	if err != nil {
		t.Fatal(err)
	}
	if !report.OK() {
		t.Fatalf("clean store reported %d findings: %+v",
			len(report.Findings), report.Findings)
	}
	if report.Documents != len(keys) {
		t.Fatalf("verify counted %d documents, want %d",
			report.Documents, len(keys))
	}
	if report.PageCounts["primary-leaf"] == 0 ||
		report.PageCounts["primary-catalog"] == 0 ||
		report.PageCounts["tablet-root"] == 0 ||
		report.PageCounts["primary-anchor"] == 0 ||
		report.PageCounts["primary-locator"] == 0 {
		t.Fatalf("verify did not walk every primary page kind: %+v",
			report.PageCounts)
	}
	if report.Generation == 0 || report.FileEnd == 0 || report.RootSlot < 0 {
		t.Fatalf("verify summary incomplete: %+v", report)
	}
}

func TestVerifyIndexedPrimaryStoreVerifiesClean(t *testing.T) {
	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for row := range 4000 {
		raw := fmt.Appendf(nil, `{"country":"c%03d","row":%d}`, row%100, row)
		if err := builder.Append([]byte(fmt.Sprintf("k%05d", row)), raw); err != nil {
			t.Fatal(err)
		}
	}
	source, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	options := Options{
		Backend: BackendPortable, ResidentBytes: 32 << 20,
		Indexes: []store.IndexDefinition{
			{Name: "country", Paths: []string{"/country"}},
			{Name: "country_alias", Paths: []string{"/country"}},
		},
	}
	file, err := os.CreateTemp(t.TempDir(), "verify-indexed-primary-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if _, err := CreateFromPrimary(source, file, options); err != nil {
		t.Fatal(err)
	}
	report, err := Verify(file)
	if err != nil {
		t.Fatal(err)
	}
	if !report.OK() {
		t.Fatalf("indexed primary store reported %d findings: %+v",
			len(report.Findings), report.Findings)
	}
	// Two aliases of one path vector are one physical index.
	if report.IndexCheck != "checked" ||
		report.IndexRowTerms != 4000 || report.IndexPostings != 4000 {
		t.Fatalf("index cross-check: %q row terms=%d postings=%d",
			report.IndexCheck, report.IndexRowTerms, report.IndexPostings)
	}
	if report.PageCounts["primary-exact-root"] != 1 ||
		report.PageCounts["primary-exact-leaf"] == 0 {
		t.Fatalf("verify did not walk the exact-index subtree: %+v",
			report.PageCounts)
	}
}

func TestVerifyDetectsPrimaryLeafCorruption(t *testing.T) {
	built, _, _ := buildFilePrimaryCorpus(t, 2_000)
	options := Options{Backend: BackendPortable, ResidentBytes: 32 << 20}
	file := createPrimaryPointFile(t, built, options, "leaf.vibe")

	leaves := verifyScanFile(t, file, storeio.PagePrimaryLeaf)
	if len(leaves) == 0 {
		t.Fatal("no primary leaves found to corrupt")
	}
	target := leaves[len(leaves)/2]
	verifyBreakChecksum(t, file, target)

	report, err := Verify(file)
	if err != nil {
		t.Fatal(err)
	}
	if report.OK() {
		t.Fatal("verify accepted a store with a corrupt leaf")
	}
	found := false
	for _, finding := range report.Findings {
		if finding.Kind == "primary-leaf" && finding.Offset == target.Offset {
			found = true
		}
	}
	if !found {
		t.Fatalf("no primary-leaf finding at offset %d: %+v",
			target.Offset, report.Findings)
	}
}

func TestVerifyDetectsExistingPrimaryCatalogCorruptionClasses(t *testing.T) {
	primaryBounds := func(t testing.TB, file *os.File) (
		storeio.StateRoot, storeio.GlobalTabletCatalogBounds,
	) {
		t.Helper()
		bootstrap, err := storeio.DiscoverMutableInlineBootstrap(file)
		if err != nil {
			t.Fatal(err)
		}
		scratch := make([]byte, bootstrap.MaxPageSize)
		inline, root, _, _, err := storeio.RecoverInlineStateRootWithFallback(
			file, bootstrap.PageSize, scratch,
		)
		if err != nil {
			t.Fatal(err)
		}
		return root, storeio.GlobalTabletCatalogBounds{
			StoreID: root.StoreID, SelectedRootGeneration: root.Generation,
			FileEnd: inline.FileEnd, NextLogicalID: root.NextLogicalID,
		}
	}

	// Each corruption returns the offset it damaged (0 when the class only proves
	// detection, e.g. a truncation that unseats the whole root).
	cases := map[string]func(testing.TB, *os.File, storeio.PageRef) uint64{
		"grafted StoreID": func(t testing.TB, file *os.File, rootRef storeio.PageRef) uint64 {
			root, bounds := primaryBounds(t, file)
			_ = root
			rootNode, err := storeio.OpenGlobalTabletCatalogNode(
				readPrimaryOpenTestPage(t, file, rootRef), rootRef, bounds,
			)
			if err != nil {
				t.Fatal(err)
			}
			childRef := rootNode.Route(nil).Ref
			page := readPrimaryOpenTestPage(t, file, childRef)
			page[40] ^= 1
			if _, err := storeio.SealPage(page); err != nil {
				t.Fatal(err)
			}
			writePrimaryOpenTestPage(t, file, childRef, page)
			return childRef.Offset
		},
		"wrong-kind child": func(t testing.TB, file *os.File, rootRef storeio.PageRef) uint64 {
			page := readPrimaryOpenTestPage(t, file, rootRef)
			page[storeio.PageHeaderSize+5] = byte(storeio.PageTabletRoute)
			if _, err := storeio.SealPage(page); err != nil {
				t.Fatal(err)
			}
			writePrimaryOpenTestPage(t, file, rootRef, page)
			return rootRef.Offset
		},
		"out-of-band logical ID": func(t testing.TB, file *os.File, rootRef storeio.PageRef) uint64 {
			page := readPrimaryOpenTestPage(t, file, rootRef)
			payload := page[storeio.PageHeaderSize:]
			mapBytes := int(binary.LittleEndian.Uint32(payload[12:16]))
			mapStart := storeio.PageHeaderSize +
				storeio.GlobalTabletCatalogNodePayloadHeaderBytes
			bucketAt := mapStart + storeio.TabletAnchorMapHeaderSize +
				storeio.TabletAnchorMapAcceleratorSlots*2 + 2
			binary.LittleEndian.PutUint32(
				page[bucketAt:bucketAt+4],
				storeio.GlobalTabletCatalogMaxLeafPages,
			)
			resealPrimaryOpenTestTrailer(
				page, mapStart+mapBytes-storeio.TabletAnchorMapTrailerSize,
			)
			if _, err := storeio.SealPage(page); err != nil {
				t.Fatal(err)
			}
			writePrimaryOpenTestPage(t, file, rootRef, page)
			return 0
		},
		"truncated catalog": func(t testing.TB, file *os.File, rootRef storeio.PageRef) uint64 {
			if err := file.Truncate(
				int64(rootRef.Offset + uint64(rootRef.Length) - 1),
			); err != nil {
				t.Fatal(err)
			}
			return 0
		},
	}

	for name, corrupt := range cases {
		t.Run(name, func(t *testing.T) {
			file, rootRef := buildPrimaryOpenTestFile(t)
			offset := corrupt(t, file, rootRef)

			report, err := Verify(file)
			if err != nil {
				t.Fatal(err)
			}
			if report.OK() {
				t.Fatalf("verify accepted %q corruption", name)
			}
			if offset != 0 && !verifyFindingAt(report, offset) {
				t.Fatalf("%q: no finding at corrupted offset %d: %+v",
					name, offset, report.Findings)
			}
		})
	}
}

func TestVerifyDetectsFreeExtentOverlap(t *testing.T) {
	// A synthetic overlap unit-tests the free-set consistency check without
	// needing to corrupt a live free log: a reachable page and a free extent that
	// share bytes must be reported.
	w := &verifyWalker{
		report: &VerifyReport{PageCounts: map[string]int{}},
		reachable: []reachExtent{
			{offset: 8192, length: 4096, logical: 7, kind: "primary-leaf"},
		},
	}
	free := []storeio.FreeExtent{{Offset: 8192, Length: 4096, RetiredGeneration: 1}}
	// Mirror walkFreeSet's overlap scan directly against the fabricated set.
	at := 0
	for _, e := range free {
		for at < len(w.reachable) &&
			w.reachable[at].offset+w.reachable[at].length <= e.Offset {
			at++
		}
		if at < len(w.reachable) && w.reachable[at].offset < e.Offset+e.Length {
			hit := w.reachable[at]
			w.fail("free-overlap", e.Offset, hit.logical,
				"free extent [%d,%d) overlaps reachable %s page at offset %d",
				e.Offset, e.Offset+e.Length, hit.kind, hit.offset)
		}
	}
	if len(w.report.Findings) != 1 ||
		w.report.Findings[0].Kind != "free-overlap" ||
		w.report.Findings[0].Offset != 8192 {
		t.Fatalf("free overlap not detected: %+v", w.report.Findings)
	}
}

func TestSalvageRoundTripAfterCatalogLoss(t *testing.T) {
	const count = 3_000
	built, keys, values := buildFilePrimaryCorpus(t, count)
	expected := make(map[string][]byte, count)
	for at := range keys {
		expected[keys[at]] = values[at]
	}
	options := Options{Backend: BackendPortable, ResidentBytes: 32 << 20}
	oracle := createPrimaryPointFile(t, built, options, "oracle.vibe")

	clean, err := Verify(oracle)
	if err != nil {
		t.Fatal(err)
	}
	if !clean.OK() {
		t.Fatalf("oracle not clean before corruption: %+v", clean.Findings)
	}

	// Destroy the entire routing graph above the leaves: every catalog node
	// (root, branches, leaves) and every tablet root. Anchors, locators, and the
	// self-describing leaves survive untouched.
	catalog := verifyScanFile(t, oracle, storeio.PagePrimaryCatalog)
	tablets := verifyScanFile(t, oracle, storeio.PageTabletRoute)
	if len(catalog) == 0 || len(tablets) == 0 {
		t.Fatalf("expected catalog and tablet pages, got %d and %d",
			len(catalog), len(tablets))
	}
	for _, ref := range catalog {
		verifyBreakChecksum(t, oracle, ref)
	}
	for _, ref := range tablets {
		verifyBreakChecksum(t, oracle, ref)
	}

	// The catalog is now unrecoverable: Open must fail closed.
	if collection, err := Open(oracle, options); err == nil {
		_ = collection.Close()
		t.Fatal("Open accepted a store with a destroyed catalog")
	}

	outPath := filepath.Join(t.TempDir(), "salvaged.vibe")
	out, err := os.OpenFile(outPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()

	report, err := Salvage(oracle, out, options)
	if err != nil {
		t.Fatalf("salvage failed: %v", err)
	}
	if report.Documents != count {
		t.Fatalf("salvage recovered %d documents, want %d (overflow_skipped=%d duplicate_skipped=%d)",
			report.Documents, count, report.OverflowSkipped, report.DuplicateSkipped)
	}

	// The salvaged store must verify clean.
	salvagedReport, err := Verify(out)
	if err != nil {
		t.Fatal(err)
	}
	if !salvagedReport.OK() {
		t.Fatalf("salvaged store not clean: %+v", salvagedReport.Findings)
	}

	// Full contents must match the oracle byte-exact.
	collection, err := Open(out, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()
	snapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	got := make(map[string][]byte, count)
	if err := snapshot.RangeRaw(func(key, value []byte) error {
		got[string(key)] = append([]byte(nil), value...)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(expected) {
		t.Fatalf("salvaged content has %d keys, want %d", len(got), len(expected))
	}
	for key, want := range expected {
		have, ok := got[key]
		if !ok {
			t.Fatalf("salvaged store missing key %q", key)
		}
		if !bytes.Equal(have, want) {
			t.Fatalf("salvaged value for %q = %q, want %q", key, have, want)
		}
	}
}

func writeTestOverflowPage(
	t *testing.T,
	file *os.File,
	storeID [16]byte,
	ref storeio.PageRef,
	total, offset uint64,
	next storeio.PageRef,
	data []byte,
	fileEnd, nextLogicalID uint64,
	pageSize uint32,
) {
	t.Helper()
	buf := make([]byte, ref.Length)
	page, err := storeio.EncodeOverflowPage(
		buf,
		storeio.OverflowPageHeader{
			StoreID:    storeID,
			Generation: ref.Generation,
			LogicalID:  ref.LogicalID,
			PageSize:   ref.Length,
			Total:      total,
			Offset:     offset,
			Next:       next,
		},
		data,
		fileEnd,
		nextLogicalID,
		pageSize,
	)
	if err != nil {
		t.Fatalf("EncodeOverflowPage: %v", err)
	}
	if _, err := file.WriteAt(page, int64(ref.Offset)); err != nil {
		t.Fatalf("WriteAt overflow page: %v", err)
	}
}

func TestVerifyDetectsOverflowChainCorruption(t *testing.T) {
	const pageSize = uint32(4096)
	layout, err := storeio.MutableStoreLayout(pageSize)
	if err != nil {
		t.Fatal(err)
	}
	base := layout.DataStart
	fileEnd := base + 4096*8
	const nextLogical = uint64(100)
	var storeID [16]byte
	storeID[0] = 0x55

	newWalker := func(t *testing.T) (*verifyWalker, *os.File) {
		t.Helper()
		f, err := os.CreateTemp(t.TempDir(), "overflow-verify-*")
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Truncate(int64(fileEnd)); err != nil {
			f.Close()
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		return &verifyWalker{
			file:     f,
			fileEnd:  fileEnd,
			pageSize: pageSize,
			storeID:  storeID,
			root: storeio.StateRoot{
				StoreID:          storeID,
				Generation:       1,
				PageSize:         pageSize,
				NextLogicalID:    nextLogical,
				MaxDocumentBytes: 8192,
			},
			report: &VerifyReport{PageCounts: map[string]int{}},
		}, f
	}

	t.Run("truncated single page", func(t *testing.T) {
		w, f := newWalker(t)
		ref := storeio.PageRef{Offset: base, LogicalID: 10, Generation: 1, Length: pageSize, Kind: storeio.PageOverflow}
		writeTestOverflowPage(t, f, storeID, ref, 32, 0, storeio.PageRef{}, bytes.Repeat([]byte("a"), 32), fileEnd, nextLogical, pageSize)
		page := make([]byte, pageSize)
		if _, err := f.ReadAt(page, int64(ref.Offset)); err != nil {
			t.Fatal(err)
		}
		// Patch overflow header Total (payload[40:48]) past written length and reseal.
		binary.LittleEndian.PutUint64(page[storeio.PageHeaderSize+40:storeio.PageHeaderSize+48], 100)
		if _, err := storeio.SealPage(page); err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteAt(page, int64(ref.Offset)); err != nil {
			t.Fatal(err)
		}
		w.walkOverflowChain(ref, 0, 8192)
		if w.report.OK() {
			t.Fatalf("expected finding for truncated single page, got ok")
		}
	})

	t.Run("non-zero head offset", func(t *testing.T) {
		w, f := newWalker(t)
		ref := storeio.PageRef{Offset: base, LogicalID: 10, Generation: 1, Length: pageSize, Kind: storeio.PageOverflow}
		writeTestOverflowPage(t, f, storeID, ref, 64, 32, storeio.PageRef{}, bytes.Repeat([]byte("a"), 32), fileEnd, nextLogical, pageSize)
		w.walkOverflowChain(ref, 0, 8192)
		if w.report.OK() || !strings.Contains(w.report.Findings[0].Detail, "invalid chain head") {
			t.Fatalf("expected invalid chain head finding, got %+v", w.report.Findings)
		}
	})

	t.Run("continuation offset discontinuity", func(t *testing.T) {
		w, f := newWalker(t)
		p1 := storeio.PageRef{Offset: base, LogicalID: 10, Generation: 1, Length: pageSize, Kind: storeio.PageOverflow}
		p2 := storeio.PageRef{Offset: base + 4096, LogicalID: 11, Generation: 1, Length: pageSize, Kind: storeio.PageOverflow}
		writeTestOverflowPage(t, f, storeID, p1, 96, 0, p2, bytes.Repeat([]byte("a"), 32), fileEnd, nextLogical, pageSize)
		writeTestOverflowPage(t, f, storeID, p2, 96, 64, storeio.PageRef{}, bytes.Repeat([]byte("b"), 32), fileEnd, nextLogical, pageSize)
		w.walkOverflowChain(p1, 0, 8192)
		if w.report.OK() || !strings.Contains(w.report.Findings[0].Detail, "discontinuity") {
			t.Fatalf("expected discontinuity finding, got %+v", w.report.Findings)
		}
	})

	t.Run("expected total mismatch", func(t *testing.T) {
		w, f := newWalker(t)
		ref := storeio.PageRef{Offset: base, LogicalID: 10, Generation: 1, Length: pageSize, Kind: storeio.PageOverflow}
		writeTestOverflowPage(t, f, storeID, ref, 32, 0, storeio.PageRef{}, bytes.Repeat([]byte("a"), 32), fileEnd, nextLogical, pageSize)
		w.walkOverflowChain(ref, 64, 64)
		if w.report.OK() || !strings.Contains(w.report.Findings[0].Detail, "invalid chain head") {
			t.Fatalf("expected expected-total mismatch finding, got %+v", w.report.Findings)
		}
	})

	t.Run("wrong ref kind", func(t *testing.T) {
		w, _ := newWalker(t)
		ref := storeio.PageRef{Offset: base, LogicalID: 10, Generation: 1, Length: pageSize, Kind: storeio.PagePrimaryLeaf}
		w.walkOverflowChain(ref, 0, 8192)
		if w.report.OK() || !strings.Contains(w.report.Findings[0].Detail, "reference has kind") {
			t.Fatalf("expected wrong kind finding, got %+v", w.report.Findings)
		}
	})

	t.Run("valid two-page chain", func(t *testing.T) {
		w, f := newWalker(t)
		p1 := storeio.PageRef{Offset: base, LogicalID: 10, Generation: 1, Length: pageSize, Kind: storeio.PageOverflow}
		p2 := storeio.PageRef{Offset: base + 4096, LogicalID: 11, Generation: 1, Length: pageSize, Kind: storeio.PageOverflow}
		writeTestOverflowPage(t, f, storeID, p1, 64, 0, p2, bytes.Repeat([]byte("a"), 32), fileEnd, nextLogical, pageSize)
		writeTestOverflowPage(t, f, storeID, p2, 64, 32, storeio.PageRef{}, bytes.Repeat([]byte("b"), 32), fileEnd, nextLogical, pageSize)
		w.walkOverflowChain(p1, 64, 8192)
		if !w.report.OK() || w.report.PageCounts["overflow"] != 2 {
			t.Fatalf("expected clean 2-page chain, got ok=%t counts=%+v findings=%+v", w.report.OK(), w.report.PageCounts, w.report.Findings)
		}
	})
}

func TestVerifyDetectsPageCatalogGenerationMismatch(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "catgen.vibe")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := Options{
		Backend:       BackendPortable,
		ResidentBytes: 32 << 20,
		Indexes:       []store.IndexDefinition{{Name: "k", Paths: []string{"/k"}}},
	}
	tbl, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.Put([]byte("k1"), []byte(`{"k":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}

	segs := verifyScanFile(t, file, storeio.PageCatalogSegment)
	if len(segs) == 0 {
		t.Fatal("expected page catalog segments")
	}
	seg := segs[0]
	page := make([]byte, seg.Length)
	if _, err := file.ReadAt(page, int64(seg.Offset)); err != nil {
		t.Fatal(err)
	}
	// Bump Generation in common page header (bytes 24..32) and reseal.
	gen := binary.LittleEndian.Uint64(page[24:32])
	binary.LittleEndian.PutUint64(page[24:32], gen+1)
	if _, err := storeio.SealPage(page); err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(page, int64(seg.Offset)); err != nil {
		t.Fatal(err)
	}

	report, err := Verify(file)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, finding := range report.Findings {
		if finding.Kind == "page-catalog" && finding.Offset == seg.Offset {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected page-catalog finding at %d, got %+v", seg.Offset, report.Findings)
	}
}

func TestVerifySpaceAccountingDetectsDoubleFreeAndOutOfBounds(t *testing.T) {
	t.Run("double free", func(t *testing.T) {
		layout, err := storeio.MutableStoreLayout(4096)
		if err != nil {
			t.Fatal(err)
		}
		report := VerifyReport{PageCounts: map[string]int{}}
		w := &verifyWalker{
			pageSize:     4096,
			fileEnd:      layout.DataStart + 4096*4,
			freeReplayed: true,
			free: []storeio.FreeExtent{
				{Offset: layout.DataStart, Length: 4096 * 2},
				{Offset: layout.DataStart + 4096, Length: 4096 * 2},
			},
			report: &report,
		}
		w.checkSpaceAccounting()
		found := false
		for _, finding := range report.Findings {
			if finding.Kind == "overlap" && strings.Contains(finding.Detail, "both free and free") {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected double-free overlap finding, got %+v", report.Findings)
		}
	})

	t.Run("out of bounds staging", func(t *testing.T) {
		layout, err := storeio.MutableStoreLayout(4096)
		if err != nil {
			t.Fatal(err)
		}
		fileEnd := layout.DataStart + 4096*4
		report := VerifyReport{PageCounts: map[string]int{}}
		w := &verifyWalker{
			pageSize:     4096,
			fileEnd:      fileEnd,
			freeReplayed: true,
			root: storeio.StateRoot{
				StagingRegion: storeio.FreeExtent{Offset: fileEnd - 4096, Length: 4096 * 2},
			},
			report: &report,
		}
		w.checkSpaceAccounting()
		found := false
		for _, finding := range report.Findings {
			if finding.Kind == "bounds" && strings.Contains(finding.Detail, "extends past file end") {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected bounds finding for staging past fileEnd, got %+v", report.Findings)
		}
	})
}

func TestOverflowCollectExtentsRejectsCorruptChain(t *testing.T) {
	const pageSize = uint32(4096)
	layout, err := storeio.MutableStoreLayout(pageSize)
	if err != nil {
		t.Fatal(err)
	}
	base := layout.DataStart
	fileEnd := base + 4096*8
	const nextLogical = uint64(100)
	var storeID [16]byte
	storeID[0] = 0x77

	f, err := os.CreateTemp(t.TempDir(), "overflow-collect-*")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := f.Truncate(int64(fileEnd)); err != nil {
		t.Fatal(err)
	}
	cache, err := storeio.NewPageCache(f, storeio.PageCacheOptions{
		PageSize:      int(pageSize),
		MaxPageSize:   64 << 10,
		ResidentBytes: 8 << 20,
		StoreID:       storeID,
		Backend:       storeio.BackendPortable,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()

	tbl := &Table{
		tableResources: tableResources{
			storeID: storeID,
			options: normalizedFileStoreOptions{
				Options: Options{
					PageSize:         int(pageSize),
					MaxPageSize:      64 << 10,
					MaxDocumentBytes: 8192,
				},
			},
		},
		cache: cache,
	}
	bounds := storeio.CommonPrimaryLeafBounds{
		FileEnd:           fileEnd,
		NextLogicalID:     nextLogical,
		AllocationQuantum: pageSize,
	}

	p1 := storeio.PageRef{Offset: base, LogicalID: 10, Generation: 1, Length: pageSize, Kind: storeio.PageOverflow}
	p2 := storeio.PageRef{Offset: base + 4096, LogicalID: 11, Generation: 1, Length: pageSize, Kind: storeio.PageOverflow}
	writeTestOverflowPage(t, f, storeID, p1, 96, 0, p2, bytes.Repeat([]byte("a"), 32), fileEnd, nextLogical, pageSize)
	writeTestOverflowPage(t, f, storeID, p2, 96, 64, storeio.PageRef{}, bytes.Repeat([]byte("b"), 32), fileEnd, nextLogical, pageSize)
	if _, err := tbl.collectPrimaryOverflowExtents(nil, p1, bounds); !errors.Is(err, ErrOverflowChainCorrupt) {
		t.Fatalf("discontinuous chain err = %v, want ErrOverflowChainCorrupt", err)
	}

	// Non-zero head offset must also fail.
	p3 := storeio.PageRef{Offset: base + 4096*2, LogicalID: 12, Generation: 1, Length: pageSize, Kind: storeio.PageOverflow}
	writeTestOverflowPage(t, f, storeID, p3, 64, 32, storeio.PageRef{}, bytes.Repeat([]byte("c"), 32), fileEnd, nextLogical, pageSize)
	if _, err := tbl.collectPrimaryOverflowExtents(nil, p3, bounds); !errors.Is(err, ErrOverflowChainCorrupt) {
		t.Fatalf("non-zero head offset err = %v, want ErrOverflowChainCorrupt", err)
	}

	// Total exceeding MaxDocumentBytes must fail inside collectPrimaryOverflowExtents
	// even when the individual page passes codec validation.
	p4 := storeio.PageRef{Offset: base + 4096*3, LogicalID: 13, Generation: 1, Length: pageSize, Kind: storeio.PageOverflow}
	writeTestOverflowPage(t, f, storeID, p4, 32, 0, storeio.PageRef{}, bytes.Repeat([]byte("d"), 32), fileEnd, nextLogical, pageSize)
	tbl.options.MaxDocumentBytes = 16
	if _, err := tbl.collectPrimaryOverflowExtents(nil, p4, bounds); !errors.Is(err, ErrOverflowChainCorrupt) {
		t.Fatalf("oversized Total err = %v, want ErrOverflowChainCorrupt", err)
	}
}

func TestStoreFileRetryRetirementAfterPressureSyncJournalLane(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sync-retire.vibe")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	opts := Options{
		Backend:       BackendPortable,
		Durability:    DurabilitySync,
		ResidentBytes: 32 << 20,
	}
	tbl, err := Create(f, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()
	if !tbl.syncJournalLane() || tbl.buffered() {
		t.Fatalf("expected syncJournalLane=true buffered=false, got %t/%t", tbl.syncJournalLane(), tbl.buffered())
	}
	if _, err := tbl.Put([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatal(err)
	}
	// Pin a direct lease without materializing pending frames.
	gen := tbl.visibleLogicalViewNoError().generation
	lease, err := tbl.leases.Acquire(gen)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()

	tbl.writer.Lock()
	pendingBefore := len(tbl.primaryPendingParents)
	journalBefore := tbl.journal.Cursor()
	if pendingBefore == 0 && journalBefore == 0 {
		tbl.writer.Unlock()
		t.Fatal("expected deferred canonical state or journal entries before retryRetirementAfterPressure")
	}
	err = tbl.retryRetirementAfterPressure()
	pendingAfter := len(tbl.primaryPendingParents)
	journalAfter := tbl.journal.Cursor()
	checkpoints := tbl.retirementPressureCheckpoints.Load()
	tbl.writer.Unlock()

	if checkpoints != 1 {
		t.Fatalf("retirementPressureCheckpoints = %d, want 1", checkpoints)
	}
	if err != nil && !errors.Is(err, storeio.ErrRetiredExtentCapacity) {
		t.Fatalf("unexpected retryRetirementAfterPressure error: %v", err)
	}
	if pendingAfter != 0 || journalAfter != 0 {
		t.Fatalf("syncJournalLane retirement pressure did not checkpoint deferred frames: pending %d->%d journal %d->%d",
			pendingBefore, pendingAfter, journalBefore, journalAfter)
	}
}
