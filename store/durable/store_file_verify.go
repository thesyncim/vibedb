package durable

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"slices"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// The offline verify and salvage tools provide read-only structural inspection
// and catalog-loss recovery.
//
// Both are strictly read-only against their input. They deliberately do NOT
// take the writer lock and do NOT apply the in-place materialization-journal
// rollback that Open performs, because that rollback writes to the file. They
// therefore want a quiescent file or a copy: a concurrent writer can retire and
// reuse the extents this walk is reading, and a file with an un-rolled-back
// materialization capsule is verified as written rather than as it would open.
// The primary-graph stores this package builds through CreateFromPrimary use no
// in-place materialization, so the durable-as-written image is the recovered
// image for them.

// VerifyFinding is one detected violation. Offset is the physical file offset of
// the offending page or free extent (zero when the finding is not tied to a
// single extent); LogicalID is its stable identity when known. Kind is a stable
// machine token so downstream scripts can classify without parsing Detail.
type VerifyFinding struct {
	Kind      string
	Offset    uint64
	LogicalID uint64
	Detail    string
}

// VerifyReport is the structured result of one full offline walk. A file is
// clean exactly when Findings is empty; every counter is still populated so a
// clean report can be diffed across runs.
type VerifyReport struct {
	// RootSlot is the selected inline superblock slot, or -1 when no valid root
	// could be selected (in which case Findings carries the reason).
	RootSlot   int
	Generation uint64
	FileEnd    uint64
	// StagingBytes is the size of an online index build's reserved region
	// the root still names; opening the store releases it.
	StagingBytes uint64
	Documents    int
	FreeExtents  int
	// PageCounts records how many pages of each kind the walk validated.
	PageCounts map[string]int
	// IndexCheck states whether the exact-index posting cross-check ran:
	// "checked", "skipped: <reason>", or empty for a store with no exact index.
	IndexCheck string
	// IndexRowTerms counts the (row, index) terms the primary rows imply, and
	// IndexPostings the live posting bits the exact indexes hold. On a clean
	// checked store the two are equal.
	IndexRowTerms int64
	IndexPostings int64
	// SkipSummariesChecked counts compact primary stripes whose data-skipping
	// summary tables were validated during the walk.
	SkipSummariesChecked int
	// TinSidecarCheck states the status of an adjacent `.tin` streaming
	// sidecar: "checked", "absent", "corrupt", or empty when unavailable.
	TinSidecarCheck string
	Findings        []VerifyFinding
	// UnlistedFindings counts per-posting index findings detected beyond the
	// per-index listing cap. Each index with any has one
	// index-findings-truncated finding stating its share, so the listed
	// per-posting findings plus UnlistedFindings is every one the walk named.
	UnlistedFindings int
}

// OK reports whether the walk found no violations.
func (r VerifyReport) OK() bool { return len(r.Findings) == 0 }

// Verify walks everything reachable from the newest valid root of a store file
// and returns a structured report. It selects the root exactly like recovery's
// first phase (newest structurally valid inline superblock whose top-level
// references resolve, with fallback to the preceding valid generation), then
// proves, for every reachable page: common-page checksum and identity; the
// catalog -> catalog-branch -> catalog-leaf -> tablet -> locator/anchor -> leaf
// graph shape; that leaf keys are globally lexically ordered across the whole
// traversal (which is exactly the fences-ordered / keys-within-fences invariant
// for an ordered graph); that no two reachable pages alias one extent; that
// no durable free extent overlaps a reachable page; and, when the primary walk
// is complete, that the root's DocumentCount equals the rows it found.
//
// For an indexed store it also proves that every physical exact index holds
// exactly the postings its primary rows imply (store_file_verify_index.go):
// term leaves are admitted against the live slot map derived from the rows, as
// Open admits them, and a per-bucket posting digest names every missing, stale,
// or dead-slot posting and, for a unique index, every duplicated term.
//
// A structural error walking the file (an unreadable superblock, an
// unselectable root) is reported as a finding, not returned as err; err is
// reserved for an I/O failure that prevents the walk from running at all. The
// caller decides process exit status from report.OK().
func Verify(file *os.File) (VerifyReport, error) {
	report := VerifyReport{RootSlot: -1, PageCounts: map[string]int{}}
	if file == nil {
		return report, fmt.Errorf("vibedb: verify requires a non-nil file")
	}
	bootstrap, err := storeio.DiscoverMutableInlineBootstrap(file)
	if err != nil {
		report.Findings = append(report.Findings, VerifyFinding{
			Kind: "superblock", Detail: err.Error(),
		})
		return report, nil
	}
	scratch := make([]byte, bootstrap.MaxPageSize)
	inline, root, slot, _, err := storeio.RecoverInlineStateRootWithFallback(
		file, bootstrap.PageSize, scratch,
	)
	// Also inspect the newest structurally valid inline superblock directly.
	// If its PrimaryRoot is a direct PagePrimaryLeaf that was corrupted on disk,
	// RecoverInlineStateRootWithFallback would either fail with ErrSuperblockNotFound
	// or silently fall back to an older generation; Verify must instead walk and
	// report the corrupted leaf explicitly.
	if layout, lerr := storeio.MutableStoreLayout(bootstrap.PageSize); lerr == nil {
		var rawSlots [2][storeio.InlineSuperblockSize]byte
		_, _ = file.ReadAt(rawSlots[0][:], int64(layout.RootOffsets[0]))
		_, _ = file.ReadAt(rawSlots[1][:], int64(layout.RootOffsets[1]))
		if newest, newestSlot, serr := storeio.SelectInlineSuperblock(
			rawSlots[0][:], rawSlots[1][:],
		); serr == nil && newest.State.PrimaryRoot.Kind == storeio.PagePrimaryLeaf {
			if err != nil || newest.Generation > root.Generation {
				inline, root, slot, err = newest, newest.State, newestSlot, nil
			}
		}
	}
	if err != nil {
		report.Findings = append(report.Findings, VerifyFinding{
			Kind: "root", Detail: err.Error(),
		})
		return report, nil
	}
	report.RootSlot = slot
	report.Generation = root.Generation
	report.StagingBytes = root.StagingRegion.Length
	report.FileEnd = inline.FileEnd

	w := &verifyWalker{
		file:        file,
		fileEnd:     inline.FileEnd,
		pageSize:    root.PageSize,
		maxPageSize: bootstrap.MaxPageSize,
		storeID:     root.StoreID,
		root:        root,
		report:      &report,
		catBounds: storeio.GlobalTabletCatalogBounds{
			StoreID:                root.StoreID,
			SelectedRootGeneration: root.Generation,
			FileEnd:                inline.FileEnd,
			NextLogicalID:          root.NextLogicalID,
		},
		leafBounds: storeio.CommonPrimaryLeafBounds{
			FileEnd:           inline.FileEnd,
			NextLogicalID:     root.NextLogicalID,
			AllocationQuantum: root.PageSize,
		},
	}

	w.walkStateRefs()
	w.initSkipIndexCheck()
	if root.ExactIndexRoot != (storeio.PageRef{}) {
		w.idx = newVerifyIndexCheck(w)
		if root.Options&storeio.StateOptionPartialFold != 0 {
			// The checkpoint's last commit would have written the indexes.
			w.idx.disabled, w.idx.skipped = true, "interrupted checkpoint, indexes are derived again on open"
		}
	} else if root.IndexCount != 0 {
		w.fail("index-root", 0, 0,
			"root records %d physical exact indexes but no exact-index root",
			root.IndexCount)
	}
	if root.PrimaryRoot == (storeio.PageRef{}) {
		w.fail("root", 0, 0, "table has no ordered-primary root")
	} else {
		before, emitted := len(report.Findings), 0
		if w.idx != nil {
			emitted = w.idx.emitted
		}
		w.walkPrimary()
		structural := len(report.Findings) - before
		if w.idx != nil {
			structural -= w.idx.emitted - emitted
		}
		if w.idx != nil && !w.idx.disabled && structural != 0 {
			// A primary page that failed to open leaves its rows out of the live
			// map; every posting into it would read as dead.
			w.idx.disabled = true
			w.idx.skipped = "primary graph findings"
		}
		if structural == 0 {
			// Only a complete walk counts every row. This finding comes after
			// the check above so it does not switch off the index cross-check.
			w.checkDocumentCount()
		}
	}
	if root.ExactIndexRoot != (storeio.PageRef{}) {
		w.walkExactIndexes()
	}
	if w.idx != nil {
		w.idx.finish(w)
		if w.idx.disabled {
			report.IndexCheck = "skipped: " + w.idx.skipped
		} else {
			report.IndexCheck = "checked"
		}
	} else if root.ExactIndexRoot != (storeio.PageRef{}) {
		report.IndexCheck = "skipped: no exact-index catalog"
	}
	w.checkReachableOverlap()
	w.walkFreeSet(&inline.FreeDelta)
	w.checkSpaceAccounting()
	w.verifyTinSidecar()
	return report, nil
}

type verifyWalker struct {
	file        *os.File
	fileEnd     uint64
	pageSize    uint32
	maxPageSize uint32
	storeID     [16]byte
	root        storeio.StateRoot
	catBounds   storeio.GlobalTabletCatalogBounds
	leafBounds  storeio.CommonPrimaryLeafBounds
	report      *VerifyReport

	reachable []reachExtent
	haveLast  bool
	lastKey   []byte

	// free and freePages are the replayed durable free set (fenced extents
	// included) and the free log's own pages, kept for space accounting.
	free         []storeio.FreeExtent
	freePages    []storeio.FreeExtent
	freeReplayed bool

	exactSeen        map[storeio.PageRef]struct{}
	exactPackDecoder storeio.PrimaryExactPackDecoder
	exactBounds      storeio.PrimaryExactIndexBounds

	// idx is the exact-index posting cross-check, nil for an unindexed store.
	idx *verifyIndexCheck
	// skipIndexCount is the persisted skip-index path count loaded from the
	// page catalog when skipCountKnown is true.
	skipCountKnown  bool
	skipIndexCount  int
	describeScratch []byte
	// quiet suppresses findings, extent records, and page counts while the
	// cross-check re-walks an already validated index to name postings.
	quiet bool
}

type reachExtent struct {
	offset  uint64
	length  uint64
	logical uint64
	kind    string
}

func (w *verifyWalker) fail(
	kind string, offset, logical uint64, format string, args ...any,
) {
	if w.quiet {
		return
	}
	w.report.Findings = append(w.report.Findings, VerifyFinding{
		Kind: kind, Offset: offset, LogicalID: logical,
		Detail: fmt.Sprintf(format, args...),
	})
}

func (w *verifyWalker) count(kind string) {
	if !w.quiet {
		w.report.PageCounts[kind]++
	}
}

// walkExactIndexes proves the ordered-primary exact-index subtree: the
// PagePrimaryExactRoot reference catalog opens and admits (which validates that
// its leaf references are in-bounds, strictly ordered, and distinct from the
// root), and every non-empty PagePrimaryExactLeaf envelope opens with a matching
// identity. Each extent is recorded so the overlap check proves the posting
// tiles never alias a live routing page. When the cross-check runs, every term
// leaf is admitted against the live slot masks derived from the walked rows, as
// Open admits it, and its postings feed the cross-check.
func (w *verifyWalker) walkExactIndexes() {
	rootRef := w.root.ExactIndexRoot
	bounds := storeio.PrimaryExactIndexBounds{
		StoreID: w.storeID, Generation: w.root.Generation,
		FileEnd: w.fileEnd, NextLogicalID: w.root.NextLogicalID,
		AllocationQuantum: w.pageSize, MaxPageSize: w.maxPageSize,
		IndexCount: w.root.IndexCount,
	}
	w.exactBounds = bounds
	w.record(rootRef, "primary-exact-root")
	page, ok := w.openAndCheckIdentity(rootRef, "primary-exact-root")
	if !ok {
		return
	}
	view, err := storeio.OpenPrimaryExactRootPage(page, rootRef, bounds)
	if err != nil {
		w.fail("primary-exact-root", rootRef.Offset, rootRef.LogicalID,
			"admit: %v", err)
		return
	}
	w.count("primary-exact-root")
	if err := w.exactPackDecoder.Prepare(
		storeio.PrimaryExactPackMaxPayloadBytes - storeio.PrimaryExactPackHeaderBytes,
	); err != nil {
		w.fail("primary-exact-root", rootRef.Offset, rootRef.LogicalID,
			"pack decoder: %v", err)
		return
	}
	w.exactSeen = make(map[storeio.PageRef]struct{})
	for indexID := 0; indexID < view.Len(); indexID++ {
		entry, ok := view.Entry(uint32(indexID))
		if !ok {
			w.fail("primary-exact-root", rootRef.Offset, rootRef.LogicalID,
				"root catalog entry %d", indexID)
			return
		}
		if entry.LeafCount == 0 {
			continue
		}
		var idxState *verifyIndexState
		findingsBefore, emittedBefore := len(w.report.Findings), 0
		if w.idx != nil && indexID < len(w.idx.state) {
			idxState = &w.idx.state[indexID]
			idxState.catalog, idxState.leafCount = entry.Catalog, entry.LeafCount
			emittedBefore = w.idx.emitted
		}
		state := verifyExactCatalogState{indexID: uint32(indexID)}
		w.walkExactCatalogPage(entry.Catalog, bounds, true, &state)
		if state.leaves != entry.LeafCount {
			w.fail("primary-exact-root", rootRef.Offset, rootRef.LogicalID,
				"index %d catalog leaves=%d want=%d",
				indexID, state.leaves, entry.LeafCount)
		}
		if idxState != nil {
			w.idx.finishUniqueTerm(w, indexID)
			structural := len(w.report.Findings) - findingsBefore -
				(w.idx.emitted - emittedBefore)
			if structural != 0 {
				idxState.broken = true
			}
		}
	}
	if w.idx != nil && uint32(view.Len()) != uint32(len(w.idx.state)) {
		w.fail("primary-exact-root", rootRef.Offset, rootRef.LogicalID,
			"exact root names %d indexes, catalog defines %d",
			view.Len(), len(w.idx.state))
		w.idx.disabled = true
		w.idx.skipped = "exact root and catalog disagree"
	}
}

type verifyExactCatalogState struct {
	previousKey  []byte
	previousTile uint32
	leaves       uint32
	indexID      uint32
	packRef      storeio.PageRef
}

// walkExactCatalogPage proves one PagePrimaryExactCatalog page and, for a
// level-1 page, its level-0 children; every referenced term leaf opens with a
// matching identity and is recorded for the overlap check.
func (w *verifyWalker) walkExactCatalogPage(
	ref storeio.PageRef, bounds storeio.PrimaryExactIndexBounds,
	allowIndex bool, state *verifyExactCatalogState,
) {
	w.record(ref, "primary-exact-catalog")
	page, ok := w.openAndCheckIdentity(ref, "primary-exact-catalog")
	if !ok {
		return
	}
	view, err := storeio.OpenPrimaryExactCatalogPage(page, ref, bounds)
	if err != nil {
		w.fail("primary-exact-catalog", ref.Offset, ref.LogicalID,
			"admit: %v", err)
		return
	}
	w.count("primary-exact-catalog")
	if view.Level() == 1 {
		if !allowIndex {
			w.fail("primary-exact-catalog", ref.Offset, ref.LogicalID,
				"catalog tree exceeds depth 2")
			return
		}
		for i := 0; i < view.Len(); i++ {
			child, ok := view.Child(uint32(i))
			if !ok {
				w.fail("primary-exact-catalog", ref.Offset, ref.LogicalID,
					"catalog child %d", i)
				return
			}
			w.walkExactCatalogPage(child, bounds, false, state)
		}
		return
	}
	if err := view.ForEachEntry(func(entry storeio.PrimaryExactCatalogEntry) error {
		kind := "primary-exact-leaf"
		if entry.Leaf.Kind == storeio.PagePrimaryExactPack {
			kind = "primary-exact-pack"
		}
		if _, seen := w.exactSeen[entry.Leaf]; !seen && !w.quiet {
			if w.exactSeen == nil {
				w.exactSeen = make(map[storeio.PageRef]struct{})
			}
			w.exactSeen[entry.Leaf] = struct{}{}
			w.record(entry.Leaf, kind)
			if entry.Leaf.Kind == storeio.PagePrimaryExactPack {
				w.count("primary-exact-pack")
			}
		}
		var payload []byte
		switch entry.Leaf.Kind {
		case storeio.PagePrimaryExactPack:
			if entry.Leaf != state.packRef {
				page, ok := w.openAndCheckIdentity(entry.Leaf, kind)
				if !ok {
					return nil
				}
				if err := storeio.OpenPrimaryExactPackPage(
					page, entry.Leaf, bounds, &w.exactPackDecoder,
				); err != nil {
					w.fail(kind, entry.Leaf.Offset, entry.Leaf.LogicalID,
						"admit: %v", err)
					return nil
				}
				state.packRef = entry.Leaf
			}
			memberID, idErr := w.exactPackDecoder.MemberIndexID(int(entry.Member))
			if idErr != nil {
				w.fail(kind, entry.Leaf.Offset, entry.Leaf.LogicalID,
					"pack member %d: %v", entry.Member, idErr)
				return nil
			}
			if memberID > state.indexID {
				w.fail(kind, entry.Leaf.Offset, entry.Leaf.LogicalID,
					"pack member %d: %v", entry.Member, storeio.ErrPrimaryExactPackIndex)
				return nil
			}
			raw, err := w.exactPackDecoder.Member(int(entry.Member), memberID)
			if err != nil {
				w.fail(kind, entry.Leaf.Offset, entry.Leaf.LogicalID,
					"pack member %d: %v", entry.Member, err)
				return nil
			}
			payload = raw
		default:
			state.packRef = storeio.PageRef{}
			leaf, ok := w.openAndCheckIdentity(entry.Leaf, kind)
			if !ok {
				return nil
			}
			opened, err := storeio.OpenPrimaryExactLeafPage(
				leaf, entry.Leaf, bounds,
			)
			if err != nil {
				w.fail(kind, entry.Leaf.Offset,
					entry.Leaf.LogicalID, "admit: %v", err)
				return nil
			}
			payload = opened
		}
		var view storeio.IndexTermLeafView
		var liveErr error
		if w.idx != nil && !w.idx.disabled {
			view, liveErr, err = w.idx.openLeaf(payload, w.storeID)
		} else {
			var allLive [storeio.TermPostingTileChunks]uint64
			for i := range allLive {
				allLive[i] = ^uint64(0)
			}
			view, err = storeio.OpenIndexTermLeaf(
				payload, w.storeID,
				func(uint32) *[storeio.TermPostingTileChunks]uint64 {
					return &allLive
				},
			)
		}
		if err != nil {
			w.fail("primary-exact-leaf", entry.Leaf.Offset,
				entry.Leaf.LogicalID, "term codec: %v", err)
			return nil
		}
		it := view.Ordered()
		key, match, ok := it.Next()
		if !ok {
			w.fail("primary-exact-leaf", entry.Leaf.Offset,
				entry.Leaf.LogicalID, "empty term leaf")
			return nil
		}
		maskIt := match.MaskIterator()
		firstTile, _, ok := maskIt.Next()
		if !ok {
			w.fail("primary-exact-leaf", entry.Leaf.Offset,
				entry.Leaf.LogicalID, "first term has no postings")
			return nil
		}
		prefix := key
		if len(prefix) > storeio.PrimaryExactCatalogPrefixBytes {
			prefix = prefix[:storeio.PrimaryExactCatalogPrefixBytes]
		}
		flags := uint8(0)
		if entry.Flags&storeio.PrimaryExactCatalogPiece != 0 {
			flags |= storeio.PrimaryExactCatalogPiece
			if view.Len() != 1 {
				w.fail("primary-exact-leaf", entry.Leaf.Offset,
					entry.Leaf.LogicalID, "piece leaf has %d terms", view.Len())
			}
		}
		if storeio.CatalogRunCut(
			storeio.IndexTermRouteHash(w.storeID, key), entry.LegacyCuts,
		) {
			flags |= storeio.PrimaryExactCatalogRunCut
		}
		if !bytes.Equal(entry.Prefix, prefix) ||
			entry.FirstTile != firstTile || entry.Flags != flags {
			w.fail("primary-exact-leaf", entry.Leaf.Offset,
				entry.Leaf.LogicalID, "catalog metadata mismatch")
			return nil
		}
		if state.leaves != 0 {
			cmp := bytes.Compare(state.previousKey, key)
			if cmp > 0 || cmp == 0 && state.previousTile >= firstTile {
				w.fail("primary-exact-leaf", entry.Leaf.Offset,
					entry.Leaf.LogicalID, "catalog term order")
				return nil
			}
		}
		state.previousKey = append(state.previousKey[:0], key...)
		state.previousTile = firstTile
		state.leaves++
		w.count("primary-exact-leaf")
		if w.idx != nil && !w.idx.disabled &&
			int(state.indexID) < len(w.idx.state) {
			w.idx.visitLeafPostings(
				w, int(state.indexID), entry.Leaf, view, liveErr,
			)
		}
		return nil
	}); err != nil {
		w.fail("primary-exact-catalog", ref.Offset, ref.LogicalID,
			"entries: %v", err)
	}
}

func (w *verifyWalker) record(ref storeio.PageRef, kind string) {
	// Record the extent claimed by the routing reference regardless of whether
	// the page itself later opens, so a corrupt page that is nonetheless referenced
	// still participates in aliasing and free-overlap detection.
	if w.quiet || uint64(ref.Length) == 0 ||
		ref.Offset+uint64(ref.Length) < ref.Offset ||
		ref.Offset+uint64(ref.Length) > w.fileEnd {
		return
	}
	w.reachable = append(w.reachable, reachExtent{
		offset: ref.Offset, length: uint64(ref.Length),
		logical: ref.LogicalID, kind: kind,
	})
}

func (w *verifyWalker) readExtent(offset, length uint64) ([]byte, error) {
	if length == 0 || offset+length < offset || offset+length > w.fileEnd {
		return nil, fmt.Errorf(
			"extent [%d,%d) out of file bounds (end %d)",
			offset, offset+length, w.fileEnd,
		)
	}
	buf := make([]byte, length)
	if _, err := w.file.ReadAt(buf, int64(offset)); err != nil {
		return nil, err
	}
	return buf, nil
}

// openAndCheckIdentity reads one common page and proves its checksum plus that
// the encoded identity matches the reference that reached it. Grafting a page
// from another file or generation, or aliasing the wrong logical page at a valid
// offset, fails here before any typed decoder trusts the payload.
func (w *verifyWalker) openAndCheckIdentity(
	ref storeio.PageRef, kind string,
) ([]byte, bool) {
	page, err := w.readExtent(ref.Offset, uint64(ref.Length))
	if err != nil {
		w.fail(kind, ref.Offset, ref.LogicalID, "read: %v", err)
		return nil, false
	}
	header, _, err := storeio.OpenPage(page)
	if err != nil {
		w.fail(kind, ref.Offset, ref.LogicalID, "open: %v", err)
		return nil, false
	}
	if header.Kind != ref.Kind {
		w.fail(kind, ref.Offset, ref.LogicalID,
			"page kind %d does not match reference kind %d",
			header.Kind, ref.Kind)
		return nil, false
	}
	if header.LogicalID != ref.LogicalID || header.Generation != ref.Generation {
		w.fail(kind, ref.Offset, ref.LogicalID,
			"page identity logical=%d generation=%d does not match reference logical=%d generation=%d",
			header.LogicalID, header.Generation, ref.LogicalID, ref.Generation)
		return nil, false
	}
	if header.StoreID != w.storeID {
		w.fail(kind, ref.Offset, ref.LogicalID, "grafted StoreID")
		return nil, false
	}
	return page, true
}

// walkStateRefs validates every non-primary top-level reference the state root
// publishes and the immutable page-catalog run. The primary root's subtree is
// walked separately by walkPrimary.
func (w *verifyWalker) walkStateRefs() {
	// The ordered-primary graph and its exact-index root are walked by
	// walkPrimary and walkExactIndexes.
	w.walkPageCatalog()
}

func (w *verifyWalker) walkPageCatalog() {
	extent, ok := storeio.StateRootPageCatalogExtent(w.root)
	if !ok || extent.Length == 0 {
		return
	}
	head := w.root.PageCatalogHead
	segments := extent.Length / uint64(w.pageSize)
	for i := range segments {
		ref := storeio.PageRef{
			Offset:     head.Offset + i*uint64(w.pageSize),
			LogicalID:  head.LogicalID + i,
			Generation: head.Generation,
			Length:     w.pageSize,
			Kind:       storeio.PageCatalogSegment,
		}
		w.record(ref, "page-catalog")
		page, err := w.readExtent(ref.Offset, uint64(ref.Length))
		if err != nil {
			w.fail("page-catalog", ref.Offset, ref.LogicalID, "read: %v", err)
			continue
		}
		header, _, err := storeio.OpenPage(page)
		if err != nil {
			w.fail("page-catalog", ref.Offset, ref.LogicalID, "open: %v", err)
			continue
		}
		if header.Kind != storeio.PageCatalogSegment ||
			header.LogicalID != ref.LogicalID ||
			header.Generation != ref.Generation ||
			header.PageSize != ref.Length ||
			header.StoreID != w.storeID {
			w.fail("page-catalog", ref.Offset, ref.LogicalID,
				"catalog segment identity")
			continue
		}
		w.count("page-catalog")
	}
}

// walkPrimary exhaustively descends the ordered primary graph. Node shapes,
// levels, and stable IDs are proven exactly as validateOpenedPrimaryGraph proves
// them, and the walk then continues into anchors and leaves — which that opener
// deliberately skips — so every durable primary page is checksum-, identity-,
// and structure-validated, and every live key is ordering-checked.
func (w *verifyWalker) openCatalogNode(
	ref storeio.PageRef, kind string, level storeio.GlobalTabletCatalogNodeLevel,
	pageID uint32,
) (storeio.GlobalTabletCatalogNodeView, bool) {
	w.record(ref, kind)
	page, err := w.readExtent(ref.Offset, uint64(ref.Length))
	if err != nil {
		w.fail(kind, ref.Offset, ref.LogicalID, "read: %v", err)
		return storeio.GlobalTabletCatalogNodeView{}, false
	}
	node, err := storeio.OpenGlobalTabletCatalogNode(page, ref, w.catBounds)
	if err != nil {
		w.fail(kind, ref.Offset, ref.LogicalID, "open: %v", err)
		return storeio.GlobalTabletCatalogNodeView{}, false
	}
	if node.Level() != level || node.PageID() != pageID || node.Count() == 0 ||
		(level == storeio.GlobalTabletCatalogBranch &&
			node.ChildLevel() != storeio.GlobalTabletCatalogLeaf) {
		w.fail(kind, ref.Offset, ref.LogicalID,
			"catalog %s shape level=%d pageID=%d count=%d",
			kind, node.Level(), node.PageID(), node.Count())
		return storeio.GlobalTabletCatalogNodeView{}, false
	}
	w.count(kind)
	return node, true
}

func (w *verifyWalker) walkPrimary() {
	ref := w.root.PrimaryRoot
	if ref.Kind == storeio.PagePrimaryLeaf {
		bucketU, ok := storeio.MakeTabletLocalIdentityBucket(0, 0)
		if !ok {
			w.fail("primary-leaf", ref.Offset, ref.LogicalID, "direct leaf bucket identity")
			return
		}
		w.walkLeaf(storeio.SegmentedTabletRouterRoute{
			Bucket: storeio.BucketID(bucketU),
			Ref:    ref,
		})
		return
	}
	node, ok := w.openCatalogNode(ref, "primary-catalog", storeio.GlobalTabletCatalogRoot, 0)
	if !ok {
		return
	}
	childLevel := node.ChildLevel()
	cursor := node.LowerBound(nil)
	for {
		route, ok := cursor.Route()
		if !ok {
			w.fail("primary-catalog", ref.Offset, ref.LogicalID,
				"catalog root cursor")
			return
		}
		switch childLevel {
		case storeio.GlobalTabletCatalogLeaf:
			w.walkCatalogLeaf(route)
		case storeio.GlobalTabletCatalogBranch:
			w.walkCatalogBranch(route)
		default:
			w.fail("primary-catalog", route.Ref.Offset, route.Ref.LogicalID,
				"catalog root child level %d", childLevel)
		}
		if !cursor.Next() {
			break
		}
	}
}

func (w *verifyWalker) walkCatalogBranch(route storeio.GlobalTabletCatalogNodeRoute) {
	branch, ok := w.openCatalogNode(
		route.Ref, "primary-catalog-branch", storeio.GlobalTabletCatalogBranch, route.ID,
	)
	if !ok {
		return
	}
	cursor := branch.LowerBound(nil)
	for {
		leafRoute, ok := cursor.Route()
		if !ok {
			w.fail("primary-catalog-branch", route.Ref.Offset, route.Ref.LogicalID,
				"catalog branch cursor")
			return
		}
		w.walkCatalogLeaf(leafRoute)
		if !cursor.Next() {
			break
		}
	}
}

func (w *verifyWalker) walkCatalogLeaf(route storeio.GlobalTabletCatalogNodeRoute) {
	leaf, ok := w.openCatalogNode(
		route.Ref, "primary-catalog-leaf", storeio.GlobalTabletCatalogLeaf, route.ID,
	)
	if !ok {
		return
	}
	cursor := leaf.LowerBound(nil)
	for {
		tabletRoute, ok := cursor.Route()
		if !ok {
			w.fail("primary-catalog-leaf", route.Ref.Offset, route.Ref.LogicalID,
				"catalog leaf cursor")
			return
		}
		w.walkTablet(tabletRoute.Ref)
		if !cursor.Next() {
			break
		}
	}
}

func (w *verifyWalker) walkTablet(ref storeio.PageRef) {
	w.record(ref, "tablet-root")
	page, err := w.readExtent(ref.Offset, uint64(ref.Length))
	if err != nil {
		w.fail("tablet-root", ref.Offset, ref.LogicalID, "read: %v", err)
		return
	}
	tablet, err := storeio.OpenGlobalTabletCatalogTabletRoot(page, ref, w.catBounds)
	if err != nil {
		w.fail("tablet-root", ref.Offset, ref.LogicalID, "open: %v", err)
		return
	}
	w.count("tablet-root")
	locatorRef, ok := tablet.LocatorRef()
	if !ok {
		w.fail("tablet-root", ref.Offset, ref.LogicalID, "missing locator reference")
		return
	}
	w.walkLocator(locatorRef)
	for rank := 0; rank < tablet.AnchorCount(); rank++ {
		anchorRoute, ok := tablet.AnchorAt(rank)
		if !ok {
			w.fail("primary-anchor", ref.Offset, ref.LogicalID,
				"anchor iteration rank %d", rank)
			continue
		}
		w.walkAnchor(&tablet, anchorRoute)
	}
}

func (w *verifyWalker) walkLocator(ref storeio.PageRef) {
	w.record(ref, "primary-locator")
	page, err := w.readExtent(ref.Offset, uint64(ref.Length))
	if err != nil {
		w.fail("primary-locator", ref.Offset, ref.LogicalID, "read: %v", err)
		return
	}
	if _, err := storeio.OpenGlobalTabletCatalogLocator(page, ref, w.catBounds); err != nil {
		w.fail("primary-locator", ref.Offset, ref.LogicalID, "open: %v", err)
		return
	}
	w.count("primary-locator")
}

func (w *verifyWalker) walkAnchor(
	tablet *storeio.GlobalTabletCatalogTabletRootView,
	route storeio.GlobalTabletCatalogAnchorRoute,
) {
	w.record(route.Ref, "primary-anchor")
	page, err := w.readExtent(route.Ref.Offset, uint64(route.Ref.Length))
	if err != nil {
		w.fail("primary-anchor", route.Ref.Offset, route.Ref.LogicalID,
			"read: %v", err)
		return
	}
	// The context-free admission proof binds anchor identity, structure, leaf
	// handles, and snapshot bounds before the rooted iterator trusts any offset.
	if err := storeio.ValidateGlobalTabletCatalogAnchor(
		page, route.Ref, w.catBounds,
	); err != nil {
		w.fail("primary-anchor", route.Ref.Offset, route.Ref.LogicalID,
			"validate: %v", err)
		return
	}
	anchor, err := storeio.OpenGlobalTabletCatalogAnchor(page, tablet, route.PageID)
	if err != nil {
		w.fail("primary-anchor", route.Ref.Offset, route.Ref.LogicalID,
			"open: %v", err)
		return
	}
	w.count("primary-anchor")
	for rank := 0; rank < anchor.Count(); rank++ {
		leafRoute, ok := anchor.RouteAt(rank, 0)
		if !ok {
			w.fail("primary-leaf", route.Ref.Offset, route.Ref.LogicalID,
				"anchor leaf iteration rank %d", rank)
			continue
		}
		w.walkLeaf(leafRoute)
	}
}

func (w *verifyWalker) walkLeaf(route storeio.SegmentedTabletRouterRoute) {
	w.record(route.Ref, "primary-leaf")
	page, err := w.readExtent(route.Ref.Offset, uint64(route.Ref.Length))
	if err != nil {
		w.fail("primary-leaf", route.Ref.Offset, route.Ref.LogicalID,
			"read: %v", err)
		return
	}
	switch storeio.PrimaryLeafClass(page) {
	case storeio.CommonPrimaryLeafCompact:
		stripe, err := storeio.OpenCompactPrimaryStripe(
			page, w.storeID, route.Bucket, route.Ref,
			w.root.Generation, w.leafBounds,
		)
		if err != nil {
			w.fail("primary-leaf", route.Ref.Offset, route.Ref.LogicalID,
				"open compact: %v", err)
			return
		}
		w.count("primary-leaf")
		w.verifyCompactStripeSummaries(route, &stripe)
		var keyScratch [storeio.CommonPrimaryLeafMaxKeyBytes]byte
		for rank := 0; rank < stripe.Len(); rank++ {
			key, ok := stripe.AppendKey(keyScratch[:0], rank)
			if !ok {
				w.fail("primary-leaf", route.Ref.Offset, route.Ref.LogicalID,
					"unified row %d", rank)
				return
			}
			w.checkLeafOrder(route, key)
			if head, ok := stripe.OverflowRef(rank); ok {
				w.walkOverflowChain(head, 0, uint64(w.root.MaxDocumentBytes))
			}
		}
		if w.idx != nil {
			w.idx.observeLeaf(w, route, &stripe)
		}
	case storeio.CommonPrimaryLeafColumnar:
		colLeaf, err := storeio.OpenColumnarPrimaryLeaf(
			page, w.storeID, route.Bucket, route.Ref,
			w.root.Generation, w.leafBounds,
		)
		if err != nil {
			w.fail("primary-leaf", route.Ref.Offset, route.Ref.LogicalID,
				"open columnar: %v", err)
			return
		}
		w.count("primary-leaf")
		if colLeaf.HasStripeOverflow() {
			total := uint64(colLeaf.StripeTotalBytes())
			w.walkOverflowChain(colLeaf.StripeOverflowHead(), total, total)
		}
		if colLeaf.HasKeysOverflow() {
			total := uint64(colLeaf.KeyBlockTotalBytes())
			w.walkOverflowChain(colLeaf.KeyOverflowHead(), total, total)
		}
		if w.idx != nil && !w.idx.disabled {
			// derivePrimaryLiveFromRouter refuses a columnar leaf, so an
			// indexed store holding one does not open.
			w.fail("index-rows", route.Ref.Offset, route.Ref.LogicalID,
				"columnar leaf of bucket %d in an exact-indexed store", route.Bucket)
			w.idx.emitted++
			w.idx.disabled = true
			w.idx.skipped = "columnar leaf"
		}
		if colLeaf.HasKeysOverflow() {
			checked := 0
			if fk, ok := colLeaf.FirstKey(); ok {
				w.checkLeafOrder(route, fk)
				checked++
			}
			if lk, ok := colLeaf.ExtLastKey(); ok {
				if colLeaf.Len() > 1 {
					w.checkLeafOrder(route, lk)
					checked++
				}
			}
			if colLeaf.Len() > checked {
				w.report.Documents += colLeaf.Len() - checked
			}
		} else {
			var keyScratch [storeio.CommonPrimaryLeafMaxKeyBytes]byte
			for rank := 0; rank < colLeaf.Len(); rank++ {
				key, ok := colLeaf.AppendKey(keyScratch[:0], rank)
				if !ok {
					w.fail("primary-leaf", route.Ref.Offset, route.Ref.LogicalID,
						"columnar row %d", rank)
					return
				}
				w.checkLeafOrder(route, key)
			}
		}
	default:
		w.fail("primary-leaf", route.Ref.Offset, route.Ref.LogicalID,
			"unsupported leaf class %d", storeio.PrimaryLeafClass(page))
		return
	}
}

// walkOverflowChain records and authenticates every page of one value's
// overflow chain, enforcing cross-page offset continuity, agreed Total, and
// final byte-length completeness so overflow pages participate in aliasing,
// free-overlap, and space-accounting checks like every other reachable page.
// When expectedTotal is non-zero, the chain's declared Total must match it
// exactly; maxTotal caps Total in all cases.
func (w *verifyWalker) walkOverflowChain(ref storeio.PageRef, expectedTotal, maxTotal uint64) {
	var total, have uint64
	for steps := uint64(0); ref != (storeio.PageRef{}); steps++ {
		if steps > w.fileEnd/uint64(w.pageSize) {
			w.fail("overflow", ref.Offset, ref.LogicalID, "overflow chain does not terminate")
			return
		}
		w.record(ref, "overflow")
		if ref.Kind != storeio.PageOverflow {
			w.fail("overflow", ref.Offset, ref.LogicalID,
				"overflow chain reference has kind %d, want %d", ref.Kind, storeio.PageOverflow)
			return
		}
		page, ok := w.openAndCheckIdentity(ref, "overflow")
		if !ok {
			return
		}
		view, err := storeio.OpenOverflowPage(page, w.fileEnd, w.root.NextLogicalID, w.pageSize)
		if err != nil {
			w.fail("overflow", ref.Offset, ref.LogicalID, "open: %v", err)
			return
		}
		header := view.Header()
		if steps == 0 {
			if header.Offset != 0 || header.Total == 0 ||
				header.Total > maxTotal ||
				(expectedTotal != 0 && header.Total != expectedTotal) {
				w.fail("overflow", ref.Offset, ref.LogicalID,
					"invalid chain head offset=%d total=%d expected=%d max=%d",
					header.Offset, header.Total, expectedTotal, maxTotal)
				return
			}
			total = header.Total
		} else if header.Total != total || header.Offset != have {
			w.fail("overflow", ref.Offset, ref.LogicalID,
				"chain discontinuity offset=%d want=%d total=%d want=%d",
				header.Offset, have, header.Total, total)
			return
		}
		pieceLen := uint64(view.UncompressedLen())
		if pieceLen > total-have {
			w.fail("overflow", ref.Offset, ref.LogicalID,
				"chain piece length %d exceeds remaining total %d", pieceLen, total-have)
			return
		}
		have += pieceLen
		w.count("overflow")
		ref = header.Next
	}
	if have != total {
		w.fail("overflow", 0, 0,
			"overflow chain truncated: have=%d want=%d", have, total)
	}
}

// checkLeafOrder proves globally non-decreasing keys across leaves. The catalog,
// tablet, anchor, and leaf iterators are each lexical, so a left-to-right
// traversal must yield increasing keys. A leaf holding a key outside its routed
// fence breaks this order; the check is a sound, cross-leaf proof of the
// fences-ordered / keys-within-fences invariant without re-deriving separators.
func (w *verifyWalker) checkLeafOrder(
	route storeio.SegmentedTabletRouterRoute, key []byte,
) {
	if w.haveLast && bytes.Compare(w.lastKey, key) >= 0 {
		w.fail("leaf-order", route.Ref.Offset, route.Ref.LogicalID,
			"key %q not greater than previous %q", key, w.lastKey)
	}
	w.lastKey = append(w.lastKey[:0], key...)
	w.haveLast = true
	w.report.Documents++
}

// checkDocumentCount compares the rows the primary walk found with the
// document count the root records. Len, scans and the planner's row bounds
// read that count, so drift (a Put counted as new over an existing row, a
// Delete that missed its row) is damage even when every page is sound.
func (w *verifyWalker) checkDocumentCount() {
	if rows := uint64(w.report.Documents); rows != w.root.DocumentCount {
		w.fail("document-count", 0, 0,
			"primary graph holds %d rows, root records %d documents",
			rows, w.root.DocumentCount)
	}
}

// checkReachableOverlap proves that no two reachable pages claim overlapping
// physical bytes. After sorting by offset, an overlap between any two extents
// implies an overlap between an adjacent pair, so the adjacent scan is complete.
func (w *verifyWalker) checkReachableOverlap() {
	slices.SortFunc(w.reachable, func(a, b reachExtent) int {
		return cmp.Compare(a.offset, b.offset)
	})
	for i := 1; i < len(w.reachable); i++ {
		prev := w.reachable[i-1]
		cur := w.reachable[i]
		if prev.offset+prev.length > cur.offset {
			w.fail("reachable-overlap", cur.offset, cur.logical,
				"%s page overlaps preceding %s page at offset %d",
				cur.kind, prev.kind, prev.offset)
		}
	}
}

// walkFreeSet reconstructs the durable free set exactly as the store does at
// open (inline delta over external delta chain over the segment-indexed image,
// every segment forced resident) and proves no free extent overlaps a reachable
// page. A store must never advertise a live page as reusable.
func (w *verifyWalker) walkFreeSet(inlineFree *storeio.InlineFreeDelta) {
	residentBudget := max(int64(w.maxPageSize)*64, 8<<20)
	cache, err := storeio.NewPageCache(w.file, storeio.PageCacheOptions{
		PageSize:      int(w.pageSize),
		MaxPageSize:   int(w.maxPageSize),
		ResidentBytes: residentBudget,
		StoreID:       w.storeID,
		Backend:       storeio.BackendPortable,
	})
	if err != nil {
		w.fail("free-log", 0, 0, "open free-set reader: %v", err)
		return
	}
	defer cache.Close()

	protected, _ := storeio.StateRootPageCatalogExtent(w.root)
	bounds := storeio.FreeLogBounds{
		FileEnd:         w.fileEnd,
		NextLogicalID:   w.root.NextLogicalID,
		ProtectedExtent: protected,
	}
	// A page-quantum extent is the smallest a free extent can be, so the number
	// of distinct free extents cannot exceed the file's page count. That is the
	// exact arena the replay API requires to be pre-sized.
	limit := int(w.fileEnd/uint64(w.pageSize)) + 1
	dst := make([]storeio.FreeExtent, 0, limit)
	extents, pages, err := storeio.ReplayInlineFreeLog(
		cache, inlineFree, bounds, dst, limit, math.MaxInt32,
	)
	if err != nil {
		w.fail("free-log", 0, 0, "replay free set: %v", err)
		return
	}
	w.report.FreeExtents = len(extents)

	slices.SortFunc(extents, func(a, b storeio.FreeExtent) int {
		return cmp.Compare(a.Offset, b.Offset)
	})
	w.free, w.freeReplayed = extents, true
	for _, ref := range pages.Index {
		w.freePages = append(w.freePages, storeio.FreeExtent{Offset: ref.Offset, Length: uint64(ref.Length)})
	}
	for _, ref := range pages.Delta {
		w.freePages = append(w.freePages, storeio.FreeExtent{Offset: ref.Offset, Length: uint64(ref.Length)})
	}
	for _, segment := range pages.Segments {
		w.freePages = append(w.freePages, storeio.FreeExtent{Offset: segment.Ref.Offset, Length: uint64(segment.Ref.Length)})
	}
	// w.reachable is already offset-sorted by checkReachableOverlap.
	at := 0
	for _, e := range extents {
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
}

// SalvageReport summarises one catalog-loss recovery. It is the salvage
// counterpart of VerifyReport: every counter is populated so a recovery can be
// audited even when it completed without error.
type SalvageReport struct {
	LeavesScanned    int
	BucketsKept      int
	Documents        int
	OverflowSkipped  int
	DuplicateSkipped int
	OutputFileEnd    int64
}

// salvageSelectingGeneration caps the leaf selecting-generation used while
// scanning by identity alone. It is the largest legal page generation, so every
// structurally valid leaf of any real generation opens against it.
const salvageSelectingGeneration = uint64(1)<<48 - 1

type salvageLeafHit struct {
	logicalID  uint64
	generation uint64
	offset     uint64
	length     uint64
	class      storeio.CommonPrimaryLeafClass
}

// Salvage realises the catalog-loss recovery property: it finds every valid
// PagePrimaryLeaf extent by checksum and self-describing identity alone —
// ignoring the routing graph entirely — extracts every live inline (key, value)
// across those leaves in lexical order, and writes a fresh valid store through
// the ordinary bulk primary path (CreateFromPrimary) to out. Because leaves are
// self-describing (BucketID plus complete keys), a store whose catalog and
// tablet roots are destroyed is fully recoverable from its surviving leaves.
//
// src is read-only. out must be an empty file. When several generations of one
// leaf bucket survive, the highest generation wins, which is the live version in
// a store without in-flight splits. Overflow (non-inline) values are counted and
// skipped: CreateFromPrimary is inline-only, so a salvage of an inline store is
// exact and a salvage of an overflow-bearing store is reported as partial.
func Salvage(src, out *os.File, options Options) (SalvageReport, error) {
	var report SalvageReport
	if src == nil || out == nil {
		return report, fmt.Errorf(
			"vibedb: salvage requires non-nil source and output files",
		)
	}
	bootstrap, err := storeio.DiscoverMutableInlineBootstrap(src)
	if err != nil {
		return report, fmt.Errorf("vibedb: salvage cannot read geometry: %w", err)
	}
	pageSize := bootstrap.PageSize
	info, err := src.Stat()
	if err != nil {
		return report, err
	}
	if info.Size() < 0 {
		return report, fmt.Errorf("vibedb: salvage source has no content")
	}
	fileSize := uint64(info.Size())
	// Bounds are physical: floor the file to the page quantum so a torn tail
	// cannot make an otherwise valid leaf appear to run past the end.
	fileEnd := fileSize - fileSize%uint64(pageSize)
	layout, err := storeio.MutableStoreLayout(pageSize)
	if err != nil {
		return report, err
	}

	// The overflow-reference bound needs a NextLogicalID ceiling. Leaf identities
	// live below PrimaryFirstDynamicLogicalID, so that floor is always sufficient;
	// a recoverable root only widens it.
	nextLogical := storeio.PrimaryFirstDynamicLogicalID
	scratch := make([]byte, bootstrap.MaxPageSize)
	if _, rootRec, _, _, rerr := storeio.RecoverInlineStateRootWithFallback(
		src, pageSize, scratch,
	); rerr == nil && rootRec.NextLogicalID > nextLogical {
		nextLogical = rootRec.NextLogicalID
	}
	leafBounds := storeio.CommonPrimaryLeafBounds{
		FileEnd:           fileEnd,
		NextLogicalID:     nextLogical,
		AllocationQuantum: pageSize,
	}

	best := map[uint64]salvageLeafHit{}
	scanBatch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(scanBatch)
	var (
		scanKeys     [][]byte
		scanKeyArena []byte
	)
	scanBuf := make([]byte, bootstrap.MaxPageSize)
	for offset := layout.DataStart; offset+uint64(pageSize) <= fileEnd; {
		readLen := uint64(bootstrap.MaxPageSize)
		if remaining := fileEnd - offset; remaining < readLen {
			readLen = remaining
		}
		buf := scanBuf[:readLen]
		n, rerr := src.ReadAt(buf, int64(offset))
		if rerr != nil && !errors.Is(rerr, io.EOF) {
			return report, rerr
		}
		header, _, err := storeio.OpenPage(buf[:n])
		if err != nil {
			// No valid page begins here; step one quantum and keep scanning.
			offset += uint64(pageSize)
			continue
		}
		extent := uint64(header.PageSize)
		if header.Kind != storeio.PagePrimaryLeaf ||
			header.LogicalID < storeio.PrimaryLeafLogicalIDBase ||
			header.LogicalID >= storeio.PrimaryLeafLogicalIDLimit {
			offset += extent
			continue
		}
		bucket := storeio.BucketID(header.LogicalID - storeio.PrimaryLeafLogicalIDBase)
		expected := storeio.PageRef{
			Offset: offset, LogicalID: header.LogicalID,
			Generation: header.Generation, Length: header.PageSize,
			Kind: storeio.PagePrimaryLeaf,
		}
		cls := storeio.PrimaryLeafClass(buf[:extent])
		leafValid := false
		switch cls {
		case storeio.CommonPrimaryLeafCompact:
			_, leafErr := storeio.OpenCompactPrimaryStripe(
				buf[:extent], bootstrap.StoreID, bucket, expected,
				salvageSelectingGeneration, leafBounds,
			)
			leafValid = leafErr == nil
		case storeio.CommonPrimaryLeafColumnar:
			view, leafErr := storeio.OpenColumnarPrimaryLeaf(
				buf[:extent], bootstrap.StoreID, bucket, expected,
				salvageSelectingGeneration, leafBounds,
			)
			if leafErr == nil && view.Len() > 0 {
				var kOK bool
				scanKeys, scanKeyArena, kOK = view.DecodeKeysInto(scanKeys[:0], scanKeyArena[:0])
				if !kOK {
					leafErr = storeio.ErrCommonPrimaryLeafCorrupt
				} else if err := view.DecodeInto(scanBatch); err != nil {
					leafErr = err
				}
			}
			leafValid = leafErr == nil
		}
		if !leafValid {
			// Checksum-valid page in the leaf identity band but not a valid leaf.
			offset += extent
			continue
		}
		report.LeavesScanned++
		prev, seen := best[header.LogicalID]
		if !seen || header.Generation > prev.generation ||
			(header.Generation == prev.generation && offset > prev.offset) {
			best[header.LogicalID] = salvageLeafHit{
				logicalID:  header.LogicalID,
				generation: header.Generation,
				offset:     offset,
				length:     extent,
				class:      cls,
			}
		}
		offset += extent
	}

	var compactHits []salvageLeafHit
	var columnarHits []salvageLeafHit
	for _, hit := range best {
		switch hit.class {
		case storeio.CommonPrimaryLeafCompact:
			compactHits = append(compactHits, hit)
		case storeio.CommonPrimaryLeafColumnar:
			columnarHits = append(columnarHits, hit)
		}
	}
	if len(columnarHits) > 0 {
		return salvageColumnarLeaves(
			src, out, options, bootstrap.StoreID, leafBounds,
			compactHits, columnarHits, report,
		)
	}

	type salvagedRecord struct{ key, value []byte }
	var records []salvagedRecord
	for _, hit := range compactHits {
		var stripe storeio.CompactPrimaryStripeView
		var err error
		stripe, scanBuf, err = salvageOpenCompactLeaf(
			src, scanBuf, bootstrap.StoreID, leafBounds, hit,
		)
		if err != nil {
			return report, err
		}
		report.BucketsKept++
		var keyScratch [storeio.CommonPrimaryLeafMaxKeyBytes]byte
		for rank := 0; rank < stripe.Len(); rank++ {
			key, keyOK := stripe.AppendKey(keyScratch[:0], rank)
			if _, overflow := stripe.OverflowRef(rank); overflow {
				if !keyOK {
					return report, fmt.Errorf(
						"vibedb: salvage compact overflow row %d", rank,
					)
				}
				report.OverflowSkipped++
				continue
			}
			value, valueOK := stripe.AppendValue(nil, rank)
			if !keyOK || !valueOK {
				return report, fmt.Errorf(
					"vibedb: salvage compact row %d", rank,
				)
			}
			records = append(records, salvagedRecord{
				key: append([]byte(nil), key...), value: value,
			})
		}
	}
	slices.SortFunc(records, func(a, b salvagedRecord) int {
		return bytes.Compare(a.key, b.key)
	})

	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		return report, err
	}
	for _, r := range records {
		if err := builder.Append(string(r.key), r.value); err != nil {
			if errors.Is(err, store.ErrDuplicateKey) {
				report.DuplicateSkipped++
				continue
			}
			return report, err
		}
		report.Documents++
	}
	built, err := builder.Build()
	if err != nil {
		return report, err
	}
	fileEndOut, err := CreateFromPrimary(built, out, options)
	if err != nil {
		return report, err
	}
	report.OutputFileEnd = fileEndOut
	return report, nil
}

func salvageReadLeaf(
	src *os.File, buf []byte, hit salvageLeafHit,
) ([]byte, storeio.BucketID, storeio.PageRef, error) {
	if uint64(cap(buf)) < hit.length {
		buf = make([]byte, hit.length)
	} else {
		buf = buf[:hit.length]
	}
	if _, err := src.ReadAt(buf, int64(hit.offset)); err != nil {
		return buf, 0, storeio.PageRef{}, err
	}
	bucket := storeio.BucketID(hit.logicalID - storeio.PrimaryLeafLogicalIDBase)
	expected := storeio.PageRef{
		Offset: hit.offset, LogicalID: hit.logicalID,
		Generation: hit.generation, Length: uint32(hit.length),
		Kind: storeio.PagePrimaryLeaf,
	}
	return buf, bucket, expected, nil
}

func salvageOpenCompactLeaf(
	src *os.File, buf []byte, storeID [16]byte,
	leafBounds storeio.CommonPrimaryLeafBounds, hit salvageLeafHit,
) (storeio.CompactPrimaryStripeView, []byte, error) {
	buf, bucket, expected, err := salvageReadLeaf(src, buf, hit)
	if err != nil {
		return storeio.CompactPrimaryStripeView{}, buf, err
	}
	stripe, err := storeio.OpenCompactPrimaryStripe(
		buf, storeID, bucket, expected, salvageSelectingGeneration, leafBounds,
	)
	if err != nil {
		return storeio.CompactPrimaryStripeView{}, buf, fmt.Errorf(
			"vibedb: salvage re-open compact leaf: %w", err,
		)
	}
	return stripe, buf, nil
}

// salvageColumnarLeaves rebuilds a clean "VCSB" columnar store from surviving
// validated columnar leaves in ascending (generation, offset) order so newer
// generations supersede older duplicates across overlapping split history.
func salvageColumnarLeaves(
	src, out *os.File,
	options Options,
	storeID [16]byte,
	leafBounds storeio.CommonPrimaryLeafBounds,
	compactHits []salvageLeafHit,
	columnarHits []salvageLeafHit,
	report SalvageReport,
) (SalvageReport, error) {
	var buf []byte
	// Reject mixed stores containing non-empty compact ("VCS1") leaves alongside
	// columnar ("VCSB") leaves; empty compact leaves from initial Create are ignored.
	for _, hit := range compactHits {
		var stripe storeio.CompactPrimaryStripeView
		var err error
		stripe, buf, err = salvageOpenCompactLeaf(src, buf, storeID, leafBounds, hit)
		if err != nil {
			return report, err
		}
		if stripe.Len() != 0 {
			return report, ErrColumnarLeafMismatch
		}
	}

	// Apply surviving columnar leaves in ascending (generation, offset) order so
	// last-write-wins overwrites older generations on duplicate keys.
	slices.SortFunc(columnarHits, func(a, b salvageLeafHit) int {
		return cmp.Or(cmp.Compare(a.generation, b.generation), cmp.Compare(a.offset, b.offset))
	})

	salvageOpts := options
	salvageOpts.Durability = DurabilityAsyncVisible
	col, err := Create(out, salvageOpts)
	if err != nil {
		return report, err
	}
	closed := false
	defer func() {
		if !closed {
			_ = col.Close()
		}
	}()

	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	var (
		keys     [][]byte
		keyArena []byte
	)
	for _, hit := range columnarHits {
		var bucket storeio.BucketID
		var expected storeio.PageRef
		buf, bucket, expected, err = salvageReadLeaf(src, buf, hit)
		if err != nil {
			return report, err
		}
		view, err := storeio.OpenColumnarPrimaryLeaf(
			buf, storeID, bucket, expected,
			salvageSelectingGeneration, leafBounds,
		)
		if err != nil {
			return report, fmt.Errorf("vibedb: salvage re-open columnar leaf: %w", err)
		}
		report.BucketsKept++
		if view.Len() == 0 {
			continue
		}
		var ok bool
		keys, keyArena, ok = view.DecodeKeysInto(keys[:0], keyArena[:0])
		if !ok {
			return report, fmt.Errorf("vibedb: salvage columnar keys")
		}
		if err := view.DecodeInto(batch); err != nil {
			return report, fmt.Errorf("vibedb: salvage columnar batch: %w", err)
		}
		before := col.Len()
		if err := col.PutColumnarBatch(keys, batch); err != nil {
			return report, fmt.Errorf("vibedb: salvage put columnar batch: %w", err)
		}
		inserted := int(col.Len() - before)
		if inserted < len(keys) {
			report.DuplicateSkipped += len(keys) - inserted
		}
	}

	report.Documents = int(col.Len())
	if err := col.Flush(); err != nil {
		return report, err
	}
	closed = true
	if err := col.Close(); err != nil {
		return report, err
	}
	outInfo, err := out.Stat()
	if err != nil {
		return report, err
	}
	report.OutputFileEnd = outInfo.Size()
	return report, nil
}
