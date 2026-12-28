package durable

import (
	"bytes"
	"fmt"
	"os"

	"github.com/thesyncim/vibedb/internal/storeio"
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
		w.idx = w.newIndexCheck()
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
