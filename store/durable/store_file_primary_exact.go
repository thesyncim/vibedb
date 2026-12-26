package durable

import (
	"bytes"
	"fmt"
	"math/bits"
	"slices"
	"sync/atomic"

	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// primaryExactLeaf is one resident spanned term leaf: a bounded slice of one
// physical index's ordered term sequence produced by the deterministic content-defined
// cutter. encoded is the canonical IndexTermLeaf byte stream; it is GC-owned
// and shared by reference across index epochs when a fold carries the leaf
// forward untouched, which is what makes the checkpoint fold O(dirty leaves).
// ref is the durable pack (or singleton leaf page) currently holding encoded
// (zero until staged); carrying it forward is what lets a checkpoint stage
// only dirty leaves and retire only packs with no live member. member is the
// ordinal inside that pack (zero for a singleton leaf page). firstKey/firstTile order the leaves —
// stripe pieces of one giant term share firstKey and ascend by firstTile —
// and piece marks a rule-2 stripe piece (always a single-term leaf).
type primaryExactLeaf struct {
	encoded     []byte
	view        storeio.IndexTermLeafView
	ref         storeio.PageRef
	member      uint16
	firstKey    []byte
	firstTile   uint32
	piece       bool
	runCut      bool
	writerOwned bool
}

// primaryExactResident is one physical exact index resident for reads: its
// ordered spanned leaves (the resident leaf router IS this slice — probes
// binary-search it) and the catalog pages currently describing them durably.
type primaryExactResident struct {
	leaves  []primaryExactLeaf
	catalog []storeio.PageRef
}

func (r *primaryExactResident) present() bool { return len(r.leaves) != 0 }

// primaryExactLeafAt returns the position of the last leaf whose
// (firstKey, firstTile) sorts at or before (term, tile), or -1 when the term
// sorts before every leaf. This is the resident router's probe: the returned
// leaf is the only packed leaf that can hold term, and pieces of a spanned
// term continue in the immediately following leaves.
func primaryExactLeafAt(
	leaves []primaryExactLeaf, term []byte, tile uint32,
) int {
	lo, hi := 0, len(leaves)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		leaf := &leaves[mid]
		cmp := bytes.Compare(leaf.firstKey, term)
		if cmp == 0 {
			if leaf.firstTile <= tile {
				cmp = -1
			} else {
				cmp = 1
			}
		}
		if cmp < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo - 1
}

// primaryExactRunHead reports whether leaf at starts a rule-1 run: its first
// term satisfies the content-defined cut predicate and the leaf is the first
// carrying that term (later stripe pieces of a cut giant term are interior).
// Position 0 always starts the index's leading run.
func primaryExactRunHead(leaves []primaryExactLeaf, at int) bool {
	if at == 0 {
		return true
	}
	leaf := &leaves[at]
	if !leaf.runCut {
		return false
	}
	return !bytes.Equal(leaves[at-1].firstKey, leaf.firstKey)
}

// primaryExactActive reports whether this table carries ordered-primary
// exact indexes.
func (c *Table) primaryExactActive() bool {
	return c.primaryEpoch != nil
}

// derivePrimaryLive rebuilds the posting live-slot map from the current resident
// primary graph: for every live row of every leaf, the tile ID is
// bucket<<2|(slot>>6) and the live bit is 1<<(slot&63) in chunk 0. It is the
// authority the read-side posting recheck validates against, so it is recomputed
// from the graph whenever the graph or the exact index is (re)opened.

func (c *Table) derivePrimaryLiveFromRouter(
	router *storeio.ResidentPrimaryRouter, state *fileStoreState,
) (map[uint32]uint64, error) {
	if router == nil {
		return nil, storeio.ErrPrimaryExactIndexCorrupt
	}
	routeCount := router.Len()
	live := make(map[uint32]uint64, routeCount*4)
	for rank := 0; rank < routeCount; rank++ {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			return nil, storeio.ErrPrimaryExactIndexCorrupt
		}
		lease, err := router.AcquireLeaf(c.cache, route)
		if err != nil {
			return nil, err
		}
		payload := lease.Payload()
		if storeio.PrimaryLeafClassPayload(payload) != storeio.CommonPrimaryLeafCompact {
			lease.Release()
			return nil, storeio.ErrPrimaryExactIndexCorrupt
		}
		stripe, admitted := storeio.AdmittedCachedCompactPrimaryStripe(
			lease.Header(), payload, state.root.StoreID, route.Bucket,
		)
		if !admitted || stripe.Len() > storeio.CommonPrimaryLeafWideSlots {
			lease.Release()
			return nil, storeio.ErrPrimaryExactIndexCorrupt
		}
		var bucketLive [4]uint64
		for row := 0; row < stripe.Len(); row++ {
			slot, slotOK := stripe.PostingSlot(row)
			if !slotOK {
				lease.Release()
				return nil, storeio.ErrPrimaryExactIndexCorrupt
			}
			bucketLive[slot>>6] |= uint64(1) << uint(slot&63)
		}
		lease.Release()
		for quadrant, bits := range bucketLive {
			if bits == 0 {
				continue
			}
			tileID := uint32(route.Bucket)<<2 | uint32(quadrant)
			live[tileID] |= bits
		}
	}
	return live, nil
}

// hydratePrimaryExactLeaves admits one physical index's catalog members.
// Consecutive catalog entries that share a pack decode that pack once.
func (c *Table) hydratePrimaryExactLeaves(
	indexID uint32,
	entries []storeio.PrimaryExactCatalogEntry,
	bounds storeio.PrimaryExactIndexBounds,
	live storeio.IndexTermLeafLiveLookup,
) ([]primaryExactLeaf, error) {
	leaves := make([]primaryExactLeaf, 0, len(entries))
	var decoder storeio.PrimaryExactPackDecoder
	if err := decoder.Prepare(
		storeio.PrimaryExactPackMaxPayloadBytes - storeio.PrimaryExactPackHeaderBytes,
	); err != nil {
		return nil, err
	}
	var packLease storeio.PageLease
	held := false
	current := storeio.PageRef{}
	release := func() {
		if held {
			packLease.Release()
			held = false
			current = storeio.PageRef{}
			decoder.Reset()
		}
	}
	defer release()
	for at := range entries {
		entry := entries[at]
		var encoded []byte
		switch entry.Leaf.Kind {
		case storeio.PagePrimaryExactPack:
			if entry.Leaf != current {
				release()
				lease, err := c.cache.Acquire(entry.Leaf)
				if err != nil {
					return nil, err
				}
				if err := storeio.OpenPrimaryExactPackPage(
					lease.Page(), entry.Leaf, bounds, &decoder,
				); err != nil {
					lease.Release()
					return nil, err
				}
				packLease, held, current = lease, true, entry.Leaf
			}
			// Online CREATE INDEX reuses existing immutable pack pages without
			// rewriting them even when a new index sorts before an existing one,
			// shifting the existing index's canonical ordinal upward (birthID <= indexID).
			memberID, idErr := decoder.MemberIndexID(int(entry.Member))
			if idErr != nil {
				return nil, idErr
			}
			if memberID > indexID {
				return nil, storeio.ErrPrimaryExactPackIndex
			}
			raw, err := decoder.Member(int(entry.Member), memberID)
			if err != nil {
				return nil, err
			}
			encoded = append([]byte(nil), raw...)
		default:
			release()
			lease, err := c.cache.Acquire(entry.Leaf)
			if err != nil {
				return nil, err
			}
			payload, openErr := storeio.OpenPrimaryExactLeafPage(
				lease.Page(), entry.Leaf, bounds,
			)
			if openErr == nil {
				encoded = append([]byte(nil), payload...)
			}
			lease.Release()
			if openErr != nil {
				return nil, openErr
			}
		}
		leaf, err := c.admitPrimaryExactEncodedLeaf(encoded, entry, live)
		if err != nil {
			return nil, err
		}
		if n := len(leaves); n != 0 {
			previous := &leaves[n-1]
			cmp := bytes.Compare(previous.firstKey, leaf.firstKey)
			if cmp > 0 || cmp == 0 && previous.firstTile >= leaf.firstTile {
				return nil, storeio.ErrPrimaryExactIndexCorrupt
			}
		}
		leaves = append(leaves, leaf)
	}
	return leaves, nil
}

func (c *Table) admitPrimaryExactEncodedLeaf(
	encoded []byte,
	entry storeio.PrimaryExactCatalogEntry,
	live storeio.IndexTermLeafLiveLookup,
) (primaryExactLeaf, error) {
	view, err := storeio.OpenIndexTermLeaf(encoded, c.storeID, live)
	if err != nil {
		return primaryExactLeaf{}, err
	}
	leaf, err := c.newPrimaryExactResidentLeaf(
		encoded, view, entry.Flags&storeio.PrimaryExactCatalogPiece != 0,
	)
	if err != nil {
		return primaryExactLeaf{}, err
	}
	leaf.ref = entry.Leaf
	leaf.member = entry.Member
	prefix := leaf.firstKey
	if len(prefix) > storeio.PrimaryExactCatalogPrefixBytes {
		prefix = prefix[:storeio.PrimaryExactCatalogPrefixBytes]
	}
	wantFlags := uint8(0)
	if leaf.piece {
		wantFlags |= storeio.PrimaryExactCatalogPiece
	}
	if storeio.CatalogRunCut(storeio.IndexTermRouteHash(c.storeID, leaf.firstKey), entry.LegacyCuts) {
		wantFlags |= storeio.PrimaryExactCatalogRunCut
	}
	if !bytes.Equal(entry.Prefix, prefix) ||
		entry.FirstTile != leaf.firstTile || entry.Flags != wantFlags ||
		leaf.piece && view.Len() != 1 {
		return primaryExactLeaf{}, storeio.ErrPrimaryExactIndexCorrupt
	}
	return leaf, nil
}

// newPrimaryExactResidentLeaf derives the resident router fields from an
// admitted view: the first term's canonical bytes (aliased from encoded —
// the leaf image is immutable after Open), its first posting tile, and the
// rule-1 predicate of the first term — a pure content function recomputed
// with the same route hash the cutter decided by.
func (c *Table) newPrimaryExactResidentLeaf(
	encoded []byte, view storeio.IndexTermLeafView, piece bool,
) (primaryExactLeaf, error) {
	firstKey := view.FirstCanonical()
	tileID, ok := view.FirstPostingTile()
	if len(firstKey) == 0 || !ok {
		return primaryExactLeaf{}, storeio.ErrPrimaryExactIndexCorrupt
	}
	return primaryExactLeaf{
		encoded:   encoded,
		view:      view,
		firstKey:  firstKey,
		firstTile: tileID,
		piece:     piece,
		runCut: storeio.IndexTermLeafRunCut(
			storeio.IndexTermRouteHash(c.storeID, firstKey),
		),
	}, nil
}

// openPrimaryExactIndexes validates ExactIndexRoot and its catalog pages
// eagerly during Open (O(catalog) I/O) and installs an unhydrated resident
// epoch whose live-slot table and spanned term leaves are hydrated on demand by
// ensurePrimaryExactHydrated on the first exact-index probe or indexed write.
func (c *Table) openPrimaryExactIndexes(state *fileStoreState) error {
	if state.root.ExactIndexRoot == (storeio.PageRef{}) {
		c.primaryExactReady.Store(true)
		return nil
	}
	epoch, err := c.openPrimaryExactEpochLazy(state, c.primaryRouter.Load())
	if err != nil {
		return err
	}
	c.primaryEpoch = epoch
	c.primaryExactReady.Store(epoch.hydrated.Load())
	// Retire/pool lists are bounded by fold cadence against the reclaim
	// floor; pre-sizing them keeps the publish-gate append allocation-free.
	c.primaryEpochRetired = make([]retiredPrimaryExactEpoch, 0, 8)
	c.primaryEpochPool = make([]*primaryExactEpoch, 0, primaryEpochPoolMaxSlabRetained)
	return nil
}

// openPrimaryExactEpochLazy validates ExactIndexRoot and every index catalog
// page (level, bounds, entry count), retaining the catalog PageRefs for future
// retirement while deferring primary leaf scans (derivePrimaryLiveFromRouter)
// and term-leaf decompression/admission (hydratePrimaryExactLeaves) to
// ensureHydrated.
func (c *Table) openPrimaryExactEpochLazy(
	state *fileStoreState, router *storeio.ResidentPrimaryRouter,
) (*primaryExactEpoch, error) {
	if router == nil {
		return nil, storeio.ErrPrimaryExactIndexCorrupt
	}
	bounds := storeio.PrimaryExactIndexBounds{
		StoreID: state.root.StoreID, Generation: state.root.Generation,
		FileEnd: state.fileEnd, NextLogicalID: state.root.NextLogicalID,
		AllocationQuantum: state.root.PageSize,
		MaxPageSize:       state.root.MaxPageSize, IndexCount: state.root.IndexCount,
	}
	rootLease, err := c.cache.Acquire(state.root.ExactIndexRoot)
	if err != nil {
		return nil, err
	}
	root, err := storeio.OpenPrimaryExactRootPage(
		rootLease.Page(), state.root.ExactIndexRoot, bounds,
	)
	rootLease.Release()
	if err != nil {
		return nil, err
	}
	epoch := newPrimaryExactEpoch(root.Len())
	epoch.recordLimit = exactWindowLimit(c.options.ResidentBytes)
	epoch.baseGen = state.root.Generation
	var entries []storeio.PrimaryExactCatalogEntry
	var prefixArena []byte
	for indexID := 0; indexID < root.Len(); indexID++ {
		rootEntry, ok := root.Entry(uint32(indexID))
		if !ok {
			return nil, storeio.ErrPrimaryExactIndexCorrupt
		}
		if rootEntry.LeafCount == 0 {
			continue
		}
		entries, prefixArena, err = c.collectPrimaryExactCatalog(
			rootEntry.Catalog, bounds, entries[:0], prefixArena[:0],
			&epoch.exact[indexID].catalog,
		)
		if err != nil {
			return nil, err
		}
		if uint32(len(entries)) != rootEntry.LeafCount {
			return nil, storeio.ErrPrimaryExactIndexCorrupt
		}
	}
	epoch.lazy = &primaryExactLazyInit{
		state:  state,
		router: router,
		bounds: bounds,
	}
	epoch.hydrated.Store(false)
	return epoch, nil
}

// ensureHydrated materializes an opened lazy epoch's flat live-slot table and
// spanned term leaves exactly once. Concurrent readers and writers serialize on
// e.hydrateMu; once e.hydrated transitions to true, all subsequent probes pay
// only a single atomic.Bool load. On failure, the epoch remains unhydrated and
// fails closed without exposing partially admitted state.
func (e *primaryExactEpoch) ensureHydrated(c *Table) error {
	if e == nil || e.hydrated.Load() {
		return nil
	}
	e.hydrateMu.Lock()
	defer e.hydrateMu.Unlock()
	if e.hydrated.Load() {
		return nil
	}
	lazy := e.lazy
	if c == nil || lazy == nil {
		return storeio.ErrPrimaryExactIndexCorrupt
	}
	live, err := c.derivePrimaryLiveFromRouter(lazy.router, lazy.state)
	if err != nil {
		return err
	}
	rootLease, err := c.cache.Acquire(lazy.state.root.ExactIndexRoot)
	if err != nil {
		return err
	}
	root, err := storeio.OpenPrimaryExactRootPage(
		rootLease.Page(), lazy.state.root.ExactIndexRoot, lazy.bounds,
	)
	rootLease.Release()
	if err != nil {
		return err
	}
	if root.Len() != len(e.exact) {
		return storeio.ErrPrimaryExactIndexCorrupt
	}
	liveTable := newPrimaryLiveTableWords(live)
	var admitTile [storeio.TermPostingTileChunks]uint64
	admitLookup := liveTable.admitLookup(&admitTile)
	liveLookup := liveTable.lookup
	leavesByIndex := make([][]primaryExactLeaf, root.Len())
	var entries []storeio.PrimaryExactCatalogEntry
	var prefixArena []byte
	var discardCatalog []storeio.PageRef
	for indexID := 0; indexID < root.Len(); indexID++ {
		rootEntry, ok := root.Entry(uint32(indexID))
		if !ok {
			return storeio.ErrPrimaryExactIndexCorrupt
		}
		if rootEntry.LeafCount == 0 {
			continue
		}
		entries, prefixArena, err = c.collectPrimaryExactCatalog(
			rootEntry.Catalog, lazy.bounds, entries[:0], prefixArena[:0],
			&discardCatalog,
		)
		discardCatalog = discardCatalog[:0]
		if err != nil {
			return err
		}
		if uint32(len(entries)) != rootEntry.LeafCount {
			return storeio.ErrPrimaryExactIndexCorrupt
		}
		leaves, leafErr := c.hydratePrimaryExactLeaves(
			uint32(indexID), entries, lazy.bounds, admitLookup,
		)
		if leafErr != nil {
			return leafErr
		}
		for at := range leaves {
			leaves[at].view = leaves[at].view.WithLive(liveLookup)
		}
		leavesByIndex[indexID] = leaves
	}
	e.live = liveTable
	for indexID := range leavesByIndex {
		e.exact[indexID].leaves = leavesByIndex[indexID]
	}
	e.lazy = nil
	e.hydrated.Store(true)
	c.primaryExactReady.Store(true)
	return nil
}

// ensurePrimaryExactHydrated hydrates the table's opened exact-index epoch
// if it is still lazy. Thread-safe; once hydrated it executes only a single
// atomic load.
func (c *Table) ensurePrimaryExactHydrated() error {
	if c == nil || c.primaryExactReady.Load() {
		return nil
	}
	c.snapshotGate.RLock()
	epoch := c.primaryEpoch
	c.snapshotGate.RUnlock()
	if epoch == nil || epoch.hydrated.Load() {
		c.primaryExactReady.Store(true)
		return nil
	}
	return epoch.ensureHydrated(c)
}

// ensurePrimaryExactHydratedLocked is ensurePrimaryExactHydrated for callers
// already holding c.writer.
func (c *Table) ensurePrimaryExactHydratedLocked() error {
	if c == nil || c.primaryExactReady.Load() {
		return nil
	}
	epoch := c.primaryEpoch
	if epoch == nil || epoch.hydrated.Load() {
		c.primaryExactReady.Store(true)
		return nil
	}
	return epoch.ensureHydrated(c)
}

func (c *Table) buildPrimaryExactEpoch(
	state *fileStoreState, router *storeio.ResidentPrimaryRouter,
) (*primaryExactEpoch, error) {
	bounds := storeio.PrimaryExactIndexBounds{
		StoreID: state.root.StoreID, Generation: state.root.Generation,
		FileEnd: state.fileEnd, NextLogicalID: state.root.NextLogicalID,
		AllocationQuantum: state.root.PageSize,
		MaxPageSize:       state.root.MaxPageSize, IndexCount: state.root.IndexCount,
	}
	live, err := c.derivePrimaryLiveFromRouter(router, state)
	if err != nil {
		return nil, err
	}
	rootLease, err := c.cache.Acquire(state.root.ExactIndexRoot)
	if err != nil {
		return nil, err
	}
	root, err := storeio.OpenPrimaryExactRootPage(
		rootLease.Page(), state.root.ExactIndexRoot, bounds,
	)
	rootLease.Release()
	if err != nil {
		return nil, err
	}
	epoch := newPrimaryExactEpoch(root.Len())
	epoch.recordLimit = exactWindowLimit(c.options.ResidentBytes)
	epoch.live = newPrimaryLiveTableWords(live)
	epoch.baseGen = state.root.Generation
	// Views close over this epoch's flat table, not the table field: a
	// fold installs a fresh epoch by swapping the pointer, and a snapshot
	// that captured this one must keep reading the table its views were
	// admitted against. Use a zero-allocation scratch lookup during initial
	// OpenIndexTermLeaf admission, then rebind each admitted view to the
	// race-free table.lookup before publishing.
	var admitTile [storeio.TermPostingTileChunks]uint64
	admitLookup := epoch.live.admitLookup(&admitTile)
	liveLookup := epoch.live.lookup
	var entries []storeio.PrimaryExactCatalogEntry
	var prefixArena []byte
	for indexID := 0; indexID < root.Len(); indexID++ {
		rootEntry, ok := root.Entry(uint32(indexID))
		if !ok {
			return nil, storeio.ErrPrimaryExactIndexCorrupt
		}
		if rootEntry.LeafCount == 0 {
			continue
		}
		entries, prefixArena, err = c.collectPrimaryExactCatalog(
			rootEntry.Catalog, bounds, entries[:0], prefixArena[:0],
			&epoch.exact[indexID].catalog,
		)
		if err != nil {
			return nil, err
		}
		if uint32(len(entries)) != rootEntry.LeafCount {
			return nil, storeio.ErrPrimaryExactIndexCorrupt
		}
		resident := &epoch.exact[indexID]
		leaves, leafErr := c.hydratePrimaryExactLeaves(
			uint32(indexID), entries, bounds, admitLookup,
		)
		if leafErr != nil {
			return nil, leafErr
		}
		for at := range leaves {
			leaves[at].view = leaves[at].view.WithLive(liveLookup)
		}
		resident.leaves = leaves
	}
	return epoch, nil
}

// collectPrimaryExactCatalog walks one physical index's catalog (depth ≤ 2)
// and returns its ordered leaf entries with prefixes copied into arena (the
// source pages are released before return). catalogRefs collects every
// catalog page reached, in walk order, for the epoch's retirement tracking.
func (c *Table) collectPrimaryExactCatalog(
	ref storeio.PageRef,
	bounds storeio.PrimaryExactIndexBounds,
	entries []storeio.PrimaryExactCatalogEntry,
	arena []byte,
	catalogRefs *[]storeio.PageRef,
) ([]storeio.PrimaryExactCatalogEntry, []byte, error) {
	lease, err := c.cache.Acquire(ref)
	if err != nil {
		return entries, arena, err
	}
	view, err := storeio.OpenPrimaryExactCatalogPage(lease.Page(), ref, bounds)
	if err != nil {
		lease.Release()
		return entries, arena, err
	}
	*catalogRefs = append(*catalogRefs, ref)
	if view.Level() == 1 {
		children := make([]storeio.PageRef, 0, view.Len())
		for i := 0; i < view.Len(); i++ {
			child, ok := view.Child(uint32(i))
			if !ok {
				lease.Release()
				return entries, arena, storeio.ErrPrimaryExactIndexCorrupt
			}
			children = append(children, child)
		}
		lease.Release()
		for _, child := range children {
			var childErr error
			entries, arena, childErr = c.collectPrimaryExactCatalogLeafPage(
				child, bounds, entries, arena, catalogRefs,
			)
			if childErr != nil {
				return entries, arena, childErr
			}
		}
		return entries, arena, nil
	}
	entries, arena, err = appendPrimaryExactCatalogEntries(view, entries, arena)
	lease.Release()
	return entries, arena, err
}

func (c *Table) collectPrimaryExactCatalogLeafPage(
	ref storeio.PageRef,
	bounds storeio.PrimaryExactIndexBounds,
	entries []storeio.PrimaryExactCatalogEntry,
	arena []byte,
	catalogRefs *[]storeio.PageRef,
) ([]storeio.PrimaryExactCatalogEntry, []byte, error) {
	lease, err := c.cache.Acquire(ref)
	if err != nil {
		return entries, arena, err
	}
	view, err := storeio.OpenPrimaryExactCatalogPage(lease.Page(), ref, bounds)
	if err == nil && view.Level() != 0 {
		err = storeio.ErrPrimaryExactIndexCorrupt
	}
	if err != nil {
		lease.Release()
		return entries, arena, err
	}
	*catalogRefs = append(*catalogRefs, ref)
	entries, arena, err = appendPrimaryExactCatalogEntries(view, entries, arena)
	lease.Release()
	return entries, arena, err
}

// appendPrimaryExactCatalogEntries copies a level-0 page's entries out of the
// borrowed page: prefixes land in arena so the lease can be released. Arena
// growth may rebind earlier prefixes, so offsets are recorded and rebased.
func appendPrimaryExactCatalogEntries(
	view storeio.PrimaryExactCatalogView,
	entries []storeio.PrimaryExactCatalogEntry,
	arena []byte,
) ([]storeio.PrimaryExactCatalogEntry, []byte, error) {
	type span struct{ off, n int }
	base := len(entries)
	spans := make([]span, 0, view.Len())
	err := view.ForEachEntry(func(e storeio.PrimaryExactCatalogEntry) error {
		off := len(arena)
		arena = append(arena, e.Prefix...)
		spans = append(spans, span{off: off, n: len(e.Prefix)})
		e.Prefix = nil
		entries = append(entries, e)
		return nil
	})
	if err != nil {
		return entries, arena, err
	}
	for i := range spans {
		entries[base+i].Prefix = arena[spans[i].off : spans[i].off+spans[i].n]
	}
	return entries, arena, nil
}

// appendPrimaryExactMasks is the exact-match read path for an ordered-primary
// index: it canonicalizes the needle term and resolves it through the pinned
// index epoch's read rule at the snapshot's generation G — the newest overlay
// term record ≤ G per tile,
// else the fold base unless a rebase ≤ G voided it — and appends one
// (tile, mask) per live posting in ascending tile order. The base is spanned
// across bounded leaves: the probe binary-searches the resident leaf router once, opens the
// admitted view it lands on, and streams; while the following leaves continue
// the same term (stripe pieces of a giant term) it advances and repeats —
// sequential leaf views, no per-leaf search, zero allocations. Every posting
// bit is rechecked against the resolved liveness so a stale or grafted
// posting fails closed. Post-fold (both overlay counters zero) this is the
// pre-overlay probe plus one router binary search.
func (s *Snapshot) appendPrimaryExactMasks(
	dst []store.Mask, workspace *IndexWorkspace,
	name string, values []vibejson.Index,
) ([]store.Mask, error) {
	// LastProbeStats describes this call even when validation fails before any
	// posting work. Clear it before every early return so a caller never
	// mistakes the preceding successful probe's counters for the failed one.
	if workspace != nil {
		workspace.lastProbe = IndexProbeStats{}
	}
	indexID, ok := s.indexNameIDs[name]
	if !ok {
		return dst, store.ErrIndexNotFound
	}
	exact := s.indexes[indexID]
	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	// The needle canonicalization scratch comes from the workspace: a stack
	// array of IndexTermMaxKeyBytes would be re-zeroed on every probe (a
	// measured ~2% of the mid-window gate), and the workspace already exists
	// to retain exactly this kind of high-water storage.
	needle := []byte(nil)
	if workspace != nil {
		needle = workspace.needle[:0]
	}
	key, err := appendPrimaryExactNeedleTerm(
		needle, components[:], exact, values,
	)
	if workspace != nil && cap(key) > cap(workspace.needle) {
		workspace.needle = key
	}
	if err != nil {
		return dst, err
	}
	return s.appendPrimaryExactMasksKey(dst, workspace, indexID, key)
}

// appendPrimaryExactMasksKey is the canonical-term core shared by equality
// and ordered range probes. key is already a validated single- or compound-
// index term owned by the caller for this call.
func (s *Snapshot) appendPrimaryExactMasksKey(
	dst []store.Mask,
	workspace *IndexWorkspace,
	indexID uint32,
	key []byte,
) ([]store.Mask, error) {
	epoch := s.epoch
	if epoch == nil {
		return dst, nil
	}
	if !epoch.hydrated.Load() {
		if err := epoch.ensureHydrated(s.collection); err != nil {
			return dst, err
		}
	}
	if int(indexID) >= len(epoch.exact) {
		return dst, nil
	}
	atGen := s.state.root.Generation
	keyRecord := storeio.IndexTermKeyRecord{
		RouteHash: storeio.IndexTermRouteHash(s.collection.storeID, key),
		Canonical: key,
	}
	var entryIdx uint32
	if epoch.termRecordCount.Load() != 0 {
		entryIdx = epoch.lookupTermEntry(
			primaryExactTermChainHash(keyRecord.RouteHash, uint32(indexID)),
			uint32(indexID), key,
		)
	}
	overlayTiles := epoch.tileRecordCount.Load() != 0
	resident := &epoch.exact[indexID]
	leaves := resident.leaves
	// Route to the first leaf that can hold the term. The predecessor search
	// on (term, 0) lands one leaf early when the term's own first leaf starts
	// at a non-zero tile — a stripe piece, or a packed leaf whose first term
	// is the needle — so a miss on the routed leaf falls through to the next
	// leaf exactly when that leaf's first term IS the needle.
	leafAt := -1
	if len(leaves) != 0 {
		leafAt = primaryExactLeafAt(leaves, key, 0)
		if leafAt < 0 && !bytes.Equal(leaves[0].firstKey, key) {
			leafAt = len(leaves) // sorts before every leaf: absent
		}
		if leafAt < 0 {
			leafAt = 0
		}
	} else {
		leafAt = 0
	}

	if entryIdx == primaryExactNilIdx && !overlayTiles {
		// Post-fold fast path: no record can affect this probe, so the base
		// is the whole answer and the only overlay cost was the two counter
		// loads and one empty table probe above.
		pages := 0
		for at := leafAt; at < len(leaves); at++ {
			leaf := &leaves[at]
			if at != leafAt && !bytes.Equal(leaf.firstKey, key) {
				break // the term's stripe pieces, if any, are consecutive
			}
			match, found := leaf.view.LookupRecord(keyRecord)
			if !found {
				if at == leafAt && at+1 < len(leaves) &&
					bytes.Equal(leaves[at+1].firstKey, key) {
					continue // the term begins at the next leaf
				}
				break
			}
			pages++
			iterator := match.MaskIterator()
			for {
				tileID, mask, next := iterator.Next()
				if !next {
					break
				}
				if mask.Chunk != 0 || mask.Bits == 0 ||
					mask.Bits&^epoch.live.word(tileID) != 0 {
					return dst, storeio.ErrPrimaryExactIndexCorrupt
				}
				dst = append(dst, store.Mask{Chunk: tileID, Bits: mask.Bits})
				if workspace != nil {
					rows := uint64(bits.OnesCount64(mask.Bits))
					workspace.lastProbe.CandidateRows += rows
					workspace.lastProbe.CertificateRows += rows
					workspace.lastProbe.MatchedRows += rows
					workspace.lastProbe.CandidateChunks++
				}
			}
		}
		if workspace != nil {
			workspace.lastProbe.PostingPages = pages
		}
		return dst, nil
	}

	// Stable-slot writes update liveness without invalidating older
	// postings. Avoid walking every tile chain twice in that case.
	checkRebase := overlayTiles && epoch.mayHaveRebase.Load()
	// Mid-window merged path. Overlay contributions collect into workspace
	// scratch, one for each posting of the term: the newest record ≤ G wins, and
	// a record older than the tile's newest rebase ≤ G contributes "no bits". The
	// sorted set then merges with the
	// base's ascending mask stream so the output tile order matches the
	// post-fold path exactly.
	var overlay []primaryExactProbeTile
	if workspace != nil {
		overlay = workspace.overlayTiles[:0]
	}
	if entryIdx != primaryExactNilIdx {
		for id := epoch.termEntries.at(entryIdx).newest.Load(); id != primaryExactNilIdx; {
			posting := epoch.postings.at(id)
			id = posting.next
			record := epoch.recordAt(posting.head.Load(), atGen)
			if record == nil {
				continue
			}
			recordBits := record.bits
			if checkRebase &&
				record.gen < epoch.rebaseFloor(posting.tileID, atGen) {
				recordBits = 0 // pre-rebase record: superseded slot assignment
			}
			overlay = append(overlay, primaryExactProbeTile{
				tileID: posting.tileID, bits: recordBits,
			})
		}
		sortProbeTiles(overlay)
	}
	// Decode the base postings into the second workspace scratch, applying
	// the rebase-void rule, so the emission below is one fused two-array
	// merge with a single inlined emission site and register-local stats —
	// the shape that keeps the 64-mutation worst case inside the mid-window
	// gate. The spanned base streams pieces in leaf order, so tiles stay
	// ascending.
	var base []primaryExactProbeTile
	if workspace != nil {
		base = workspace.baseTiles[:0]
	}
	{
		for at := leafAt; at < len(leaves); at++ {
			leaf := &leaves[at]
			if at != leafAt && !bytes.Equal(leaf.firstKey, key) {
				break
			}
			match, found := leaf.view.LookupRecord(keyRecord)
			if !found {
				if at == leafAt && at+1 < len(leaves) &&
					bytes.Equal(leaves[at+1].firstKey, key) {
					continue // the term begins at the next leaf
				}
				break
			}
			iterator := match.MaskIterator()
			for {
				tileID, mask, next := iterator.Next()
				if !next {
					break
				}
				if mask.Chunk != 0 || mask.Bits == 0 {
					return dst, storeio.ErrPrimaryExactIndexCorrupt
				}
				if checkRebase && epoch.rebaseFloor(tileID, atGen) != 0 {
					// Rebased bucket: base postings void; the rebase group's
					// absolute records are the only truth for its tiles.
					continue
				}
				base = append(base, primaryExactProbeTile{
					tileID: tileID, bits: mask.Bits,
				})
			}
		}
	}
	// Sentinel-terminated two-array merge: both sides end on an impossible
	// tile id, so the hot loop carries no bounds checks, and the flat-table
	// liveness probe is inlined (hoisted slot array + mask). The scratch
	// write-back happens after the sentinels so their grown capacity is what the
	// workspace retains. BenchmarkPrimaryExactProbe owns the measured gate.
	overlay = append(overlay, primaryExactProbeTile{tileID: ^uint32(0)})
	base = append(base, primaryExactProbeTile{tileID: ^uint32(0)})
	if workspace != nil {
		workspace.overlayTiles = overlay
		workspace.baseTiles = base
	}
	liveSlots := epoch.live.slots
	liveMask := uint32(len(liveSlots) - 1)
	var candidateRows uint64
	var candidateChunks int
	at, bt := 0, 0
	for {
		tileID := overlay[at].tileID
		var maskBits uint64
		if tileID <= base[bt].tileID {
			if tileID == ^uint32(0) {
				break
			}
			// An overlay record ≤ G owns its tile absolutely; a base posting
			// for the same tile is superseded whether the record adds,
			// moves, or clears bits.
			maskBits = overlay[at].bits
			if base[bt].tileID == tileID {
				bt++
			}
			at++
			if maskBits == 0 {
				continue
			}
		} else {
			tileID, maskBits = base[bt].tileID, base[bt].bits
			bt++
		}
		var live uint64
		h := tileID
		h ^= h >> 16
		h *= 0x45d9f3b
		h ^= h >> 16
		for slot := h & liveMask; ; slot = (slot + 1) & liveMask {
			entry := &liveSlots[slot]
			if !entry.occupied {
				break
			}
			if entry.tileID == tileID {
				live = entry.word
				break
			}
		}
		if overlayTiles {
			if tileEntryIdx := epoch.lookupTileEntry(tileID); tileEntryIdx != primaryExactNilIdx {
				for recIdx := epoch.tileEntries.at(tileEntryIdx).head.Load(); recIdx != primaryExactNilIdx; {
					record := epoch.tileRecords.at(recIdx)
					recIdx = record.next
					if record.gen <= atGen {
						live = record.live
						break
					}
				}
			}
		}
		if maskBits&^live != 0 {
			return dst, storeio.ErrPrimaryExactIndexCorrupt
		}
		dst = append(dst, store.Mask{Chunk: tileID, Bits: maskBits})
		candidateRows += uint64(bits.OnesCount64(maskBits))
		candidateChunks++
	}
	if workspace != nil && candidateChunks != 0 {
		workspace.lastProbe.CandidateRows += candidateRows
		workspace.lastProbe.CertificateRows += candidateRows
		workspace.lastProbe.MatchedRows += candidateRows
		workspace.lastProbe.CandidateChunks += candidateChunks
		workspace.lastProbe.PostingPages = 1
	}
	return dst, nil
}

// primaryExactRangeMaxTerms bounds the number of distinct ordered terms a
// candidate range will union before declining to the ordinary scan. It is a
// latency guard, not a correctness limit: declining exposes no partial masks.
const (
	primaryExactRangeMaxTerms         = 4096
	primaryExactRangeMaxMaskMergeWork = 1 << 20
)

// primaryExactCountedTerms is the most terms whose rows an estimate counts.
const primaryExactCountedTerms = 16

// EstimateIndexRows returns about how many rows an ordered exact index holds
// for a prefix of its columns and a range of the next one. It counts the rows
// of a few terms, and otherwise takes each term for an average one.
func (s *Snapshot) EstimateIndexRows(
	workspace *IndexWorkspace, name string, prefix []vibejson.Index, span store.IndexRange,
) (uint64, error) {
	workspace.estimating, workspace.terms = true, 0
	masks, _, err := s.AppendIndexPrefixRangeCandidateMasksInto(workspace.estimate[:0], workspace, name, prefix, span)
	workspace.estimating, workspace.estimate = false, masks
	if err != nil {
		return 0, err
	}
	if workspace.terms == 0 {
		rows := uint64(0)
		for _, m := range masks {
			rows += uint64(bits.OnesCount64(m.Bits))
		}
		return rows, nil
	}
	total := 0
	leaves := s.epoch.exact[s.indexNameIDs[name]].leaves
	for i := range leaves {
		total += leaves[i].view.Len()
	}
	return uint64(float64(s.Len()) * float64(workspace.terms) / float64(max(total, workspace.terms))), nil
}

// AppendIndexPrefixCandidateMasks probes an ordered exact index using a
// 1..N-component equality prefix. Returned masks are a candidate superset; a
// false bound result leaves dst unchanged and requests a scan.
func (s *Snapshot) AppendIndexPrefixCandidateMasks(
	dst []store.Mask,
	name string,
	prefix ...vibejson.Index,
) ([]store.Mask, bool, error) {
	var workspace IndexWorkspace
	return s.AppendIndexPrefixCandidateMasksInto(dst, &workspace, name, prefix...)
}

// AppendIndexPrefixCandidateMasksInto is the reusable-workspace form of
// AppendIndexPrefixCandidateMasks.
func (s *Snapshot) AppendIndexPrefixCandidateMasksInto(
	dst []store.Mask,
	workspace *IndexWorkspace,
	name string,
	prefix ...vibejson.Index,
) ([]store.Mask, bool, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return dst, false, ErrClosed
	}
	if workspace == nil {
		var local IndexWorkspace
		workspace = &local
	}
	return s.appendPrimaryExactPrefixRangeMasks(
		dst, workspace, name, prefix, store.IndexRange{},
	)
}

// AppendIndexPrefixRangeCandidateMasks probes an ordered exact index using an
// optional equality prefix (0..N-1 components) plus an optional scalar range on
// the next column. Returned masks are a candidate superset; a false bound
// result leaves dst unchanged and requests a scan.
func (s *Snapshot) AppendIndexPrefixRangeCandidateMasks(
	dst []store.Mask,
	name string,
	prefix []vibejson.Index,
	span store.IndexRange,
) ([]store.Mask, bool, error) {
	var workspace IndexWorkspace
	return s.AppendIndexPrefixRangeCandidateMasksInto(
		dst, &workspace, name, prefix, span,
	)
}

// AppendIndexPrefixRangeCandidateMasksInto is the reusable-workspace form of
// AppendIndexPrefixRangeCandidateMasks.
func (s *Snapshot) AppendIndexPrefixRangeCandidateMasksInto(
	dst []store.Mask,
	workspace *IndexWorkspace,
	name string,
	prefix []vibejson.Index,
	span store.IndexRange,
) ([]store.Mask, bool, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return dst, false, ErrClosed
	}
	if workspace == nil {
		var local IndexWorkspace
		workspace = &local
	}
	return s.appendPrimaryExactPrefixRangeMasks(
		dst, workspace, name, prefix, span,
	)
}

// AppendIndexPrefixCandidateMasks unions the ordered exact terms matching a
// 1..N-component equality prefix with retained private scratch.
func (s *IndexSession) AppendIndexPrefixCandidateMasks(
	dst []store.Mask,
	name string,
	prefix ...vibejson.Index,
) ([]store.Mask, bool, error) {
	if s == nil || s.snapshot == nil {
		return dst, false, ErrClosed
	}
	out, bounded, err := s.snapshot.AppendIndexPrefixCandidateMasksInto(
		dst, &s.workspace, name, prefix...,
	)
	s.accumulate()
	return out, bounded, err
}

// AppendIndexPrefixRangeCandidateMasks unions the ordered exact terms matching
// an optional equality prefix plus trailing scalar range with retained private
// scratch.
func (s *IndexSession) AppendIndexPrefixRangeCandidateMasks(
	dst []store.Mask,
	name string,
	prefix []vibejson.Index,
	span store.IndexRange,
) ([]store.Mask, bool, error) {
	if s == nil || s.snapshot == nil {
		return dst, false, ErrClosed
	}
	out, bounded, err := s.snapshot.AppendIndexPrefixRangeCandidateMasksInto(
		dst, &s.workspace, name, prefix, span,
	)
	s.accumulate()
	return out, bounded, err
}

// appendPrimaryExactRangeMasks walks only canonical terms in [lower, upper) on
// the leading column of a single-column or compound ordered exact index.
func (s *Snapshot) appendPrimaryExactRangeMasks(
	dst []store.Mask,
	workspace *IndexWorkspace,
	name string,
	span store.IndexRange,
) ([]store.Mask, bool, error) {
	return s.appendPrimaryExactPrefixRangeMasks(dst, workspace, name, nil, span)
}

// appendPrimaryExactPrefixRangeMasks walks only canonical terms matching an
// optional equality prefix (0..N-1 components) and optional trailing scalar
// range [lower, upper) on the next component, resolves every term through the
// same snapshot-generation overlay rule as an equality probe, and unions its
// ordered posting masks. The resident exact leaves already persist
// prefix-compressed ordered keys, so this adds no second index copy or leaf
// grammar.
func (s *Snapshot) appendPrimaryExactPrefixRangeMasks(
	dst []store.Mask,
	workspace *IndexWorkspace,
	name string,
	prefix []vibejson.Index,
	span store.IndexRange,
) ([]store.Mask, bool, error) {
	workspace.lastProbe = IndexProbeStats{}
	hasRange := span.HasLower || span.HasUpper
	if len(prefix) == 0 && !hasRange {
		return dst, false, nil
	}
	indexID, ok := s.indexNameIDs[name]
	if !ok {
		return dst, false, store.ErrIndexNotFound
	}
	if int(indexID) >= len(s.indexes) || s.indexes[indexID].N == 0 {
		return dst, false, store.ErrIndexArity
	}
	exact := s.indexes[indexID]
	prefixLen := len(prefix)
	if hasRange {
		if prefixLen >= int(exact.N) {
			return dst, false, store.ErrIndexArity
		}
	} else if prefixLen > int(exact.N) {
		return dst, false, store.ErrIndexArity
	}

	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	for i := range prefix {
		component, ok := primaryExactComponent(prefix[i].Root().Raw())
		if !ok {
			return dst, false, store.ErrIndexScalar
		}
		components[i] = component
	}

	// Full-arity pure prefix equality resolves directly to one exact term lookup.
	if !hasRange && prefixLen == int(exact.N) {
		key, ok := storeio.AppendIndexTermKey(
			workspace.needle[:0], components[:prefixLen],
		)
		if cap(key) > cap(workspace.needle) {
			workspace.needle = key
		}
		if !ok {
			return dst, false, store.ErrIndexScalar
		}
		out, err := s.appendPrimaryExactMasksKey(dst, workspace, indexID, key)
		if err != nil {
			return dst, false, err
		}
		return out, true, nil
	}

	var lower, upper []byte
	if span.HasLower {
		component, ok := primaryExactComponent(span.Lower.Root().Raw())
		if !ok {
			return dst, false, store.ErrIndexScalar
		}
		components[prefixLen] = component
		var key []byte
		if span.LowerInclusive {
			key, ok = storeio.AppendIndexTermPrefixLower(
				workspace.rangeLower[:0], components[:prefixLen+1],
			)
		} else {
			key, ok = storeio.AppendIndexTermPrefixUpper(
				workspace.rangeLower[:0], components[:prefixLen+1],
			)
		}
		if !ok {
			return dst, false, store.ErrIndexScalar
		}
		workspace.rangeLower = key
		lower = key
	} else if prefixLen > 0 {
		key, ok := storeio.AppendIndexTermPrefixLower(
			workspace.rangeLower[:0], components[:prefixLen],
		)
		if !ok {
			return dst, false, store.ErrIndexScalar
		}
		workspace.rangeLower = key
		lower = key
	}

	if span.HasUpper {
		component, ok := primaryExactComponent(span.Upper.Root().Raw())
		if !ok {
			return dst, false, store.ErrIndexScalar
		}
		components[prefixLen] = component
		var key []byte
		if span.UpperInclusive {
			key, ok = storeio.AppendIndexTermPrefixUpper(
				workspace.rangeUpper[:0], components[:prefixLen+1],
			)
		} else {
			key, ok = storeio.AppendIndexTermPrefixLower(
				workspace.rangeUpper[:0], components[:prefixLen+1],
			)
		}
		if !ok {
			return dst, false, store.ErrIndexScalar
		}
		workspace.rangeUpper = key
		upper = key
	} else if prefixLen > 0 {
		key, ok := storeio.AppendIndexTermPrefixUpper(
			workspace.rangeUpper[:0], components[:prefixLen],
		)
		if !ok {
			return dst, false, store.ErrIndexScalar
		}
		workspace.rangeUpper = key
		upper = key
	}

	if len(lower) != 0 && len(upper) != 0 && bytes.Compare(lower, upper) >= 0 {
		return dst, true, nil
	}

	epoch := s.epoch
	if epoch == nil {
		return dst, true, nil
	}
	if !epoch.hydrated.Load() {
		if err := epoch.ensureHydrated(s.collection); err != nil {
			return dst, false, err
		}
	}
	if int(indexID) >= len(epoch.exact) {
		return dst, true, nil
	}
	resident := &epoch.exact[indexID]
	acc := workspace.rangeAcc[:0]
	merge := workspace.rangeMerge[:0]
	probe := workspace.rangeProbe[:0]
	last := workspace.rangeLast[:0]
	terms := 0
	mergeWork := 0
	postingPages := 0

	// Start at the predecessor leaf because it may contain lower after a first
	// term smaller than lower. Upper terminates the leaf walk before any later
	// prefix-compressed key is reconstructed.
	start := 0
	if len(lower) != 0 && len(resident.leaves) != 0 {
		start = primaryExactLeafAt(resident.leaves, lower, 0)
		if start < 0 {
			start = 0
		}
	}

	if workspace.estimating {
		covered := 0
		for at := start; at < len(resident.leaves); at++ {
			leaf := &resident.leaves[at]
			if len(upper) != 0 && bytes.Compare(leaf.firstKey, upper) >= 0 {
				break
			}
			terms := leaf.view.Range(lower, upper)
			covered += terms.Len()
		}
		if covered > primaryExactCountedTerms {
			workspace.terms = covered
			return dst, false, nil
		}
	}

	// O(T + C) flat chunk-bitset accumulator avoids O(T * C) repeated
	// unionPrimaryExactRangeMasks merges across many distinct index terms.
	bs, bsSlot := acquireExactRangeBitset()
	useBitset := true
	releaseBS := func() {
		releaseExactRangeBitset(bs, bsSlot)
	}

	flushBitset := func() {
		if !useBitset {
			return
		}
		acc, _ = bs.drain(acc[:0])
		useBitset = false
	}

	noOverlay := epoch.termRecordCount.Load() == 0 && epoch.tileRecordCount.Load() == 0
	if noOverlay {
		// Post-fold fast path: visit masks directly across [startIdx, endIdx)
		// without reconstructing interior keys or copying the 460-byte
		// IndexTermLeafAggregateIterator per term. Concurrent overlay
		// publications strictly carry gen > atGen and remain invisible here.
		fallbackAt := -1
		for at := start; at < len(resident.leaves); at++ {
			leaf := &resident.leaves[at]
			if len(upper) != 0 && bytes.Compare(leaf.firstKey, upper) >= 0 {
				break
			}
			if !useBitset {
				fallbackAt = at
				break
			}
			startIdx, endIdx := leaf.view.RangeBounds(lower, upper)
			if endIdx <= startIdx {
				continue
			}
			prevTerms := terms
			newTerms := endIdx - startIdx
			if startIdx == 0 && len(last) != 0 && bytes.Equal(last, leaf.firstKey) {
				newTerms--
			}
			if newTerms > primaryExactRangeMaxTerms-terms {
				workspace.rangeProbe = probe
				workspace.rangeAcc = acc
				workspace.rangeMerge = merge
				workspace.rangeLast = last
				workspace.lastProbe = IndexProbeStats{}
				releaseBS()
				return dst, false, nil
			}
			terms += newTerms
			var (
				corrupt    bool
				workLimit  bool
				bitsetFull bool
			)
			leaf.view.VisitRangeMasks(startIdx, endIdx, func(tileID uint32, chunk uint8, bits uint64) bool {
				if chunk != 0 || bits == 0 || bits&^epoch.live.word(tileID) != 0 {
					corrupt = true
					return false
				}
				if mergeWork >= primaryExactRangeMaxMaskMergeWork {
					workLimit = true
					return false
				}
				mergeWork++
				if !bs.add(tileID, bits) {
					bitsetFull = true
					return false
				}
				return true
			})
			if corrupt {
				releaseBS()
				return dst, false, storeio.ErrPrimaryExactIndexCorrupt
			}
			if workLimit {
				workspace.rangeProbe = probe
				workspace.rangeAcc = acc
				workspace.rangeMerge = merge
				workspace.rangeLast = last
				workspace.lastProbe = IndexProbeStats{}
				releaseBS()
				return dst, false, nil
			}
			if bitsetFull {
				terms = prevTerms
				flushBitset()
				fallbackAt = at
				break
			}
			// Only reconstruct the leaf's trailing key when another leaf in
			// range could repeat it (spanned giant term split across leaves).
			if at+1 < len(resident.leaves) &&
				(len(upper) == 0 || bytes.Compare(resident.leaves[at+1].firstKey, upper) < 0) {
				last, _ = leaf.view.AppendKeyAt(endIdx-1, last[:0])
			} else {
				last = last[:0]
			}
			postingPages++
		}
		if fallbackAt >= 0 {
			for at := fallbackAt; at < len(resident.leaves); at++ {
				leaf := &resident.leaves[at]
				if len(upper) != 0 && bytes.Compare(leaf.firstKey, upper) >= 0 {
					break
				}
				iterator := leaf.view.Range(lower, upper)
				leafHit := false
				firstInLeaf := true
				var lastInLeaf []byte
				for {
					key, match, next := iterator.Next()
					if !next {
						break
					}
					leafHit = true
					lastInLeaf = key
					if !firstInLeaf || !bytes.Equal(last, key) {
						if terms == primaryExactRangeMaxTerms {
							workspace.rangeProbe = probe
							workspace.rangeAcc = acc
							workspace.rangeMerge = merge
							workspace.rangeLast = last
							workspace.lastProbe = IndexProbeStats{}
							releaseBS()
							return dst, false, nil
						}
						terms++
					}
					firstInLeaf = false
					maskIt := match.MaskIterator()
					probe = probe[:0]
					for {
						tileID, mask, ok := maskIt.Next()
						if !ok {
							break
						}
						if mask.Chunk != 0 || mask.Bits == 0 ||
							mask.Bits&^epoch.live.word(tileID) != 0 {
							releaseBS()
							return dst, false, storeio.ErrPrimaryExactIndexCorrupt
						}
						probe = append(probe, store.Mask{Chunk: tileID, Bits: mask.Bits})
					}
					if len(probe) == 0 {
						continue
					}
					remainingWork := primaryExactRangeMaxMaskMergeWork - mergeWork
					if len(acc) > remainingWork || len(probe) > remainingWork-len(acc) {
						workspace.rangeProbe = probe
						workspace.rangeAcc = acc
						workspace.rangeMerge = merge
						workspace.rangeLast = last
						workspace.lastProbe = IndexProbeStats{}
						releaseBS()
						return dst, false, nil
					}
					mergeWork += len(acc) + len(probe)
					if len(acc) == 0 {
						acc, probe = probe, acc[:0]
					} else {
						merge = unionPrimaryExactRangeMasks(merge[:0], acc, probe)
						acc, merge = merge, acc[:0]
					}
				}
				if leafHit {
					last = append(last[:0], lastInLeaf...)
					postingPages++
				}
			}
		}
	} else {
		appendTerm := func(key []byte) (bool, error) {
			if bytes.Equal(last, key) {
				return true, nil
			}
			if terms == primaryExactRangeMaxTerms {
				return false, nil
			}
			last = append(last[:0], key...)
			workspace.lastProbe = IndexProbeStats{}
			var err error
			probe, err = s.appendPrimaryExactMasksKey(
				probe[:0], workspace, indexID, key,
			)
			if err != nil {
				return false, err
			}
			postingPages += workspace.lastProbe.PostingPages
			if useBitset {
				for _, m := range probe {
					if mergeWork >= primaryExactRangeMaxMaskMergeWork {
						return false, nil
					}
					mergeWork++
					if !bs.add(m.Chunk, m.Bits) {
						flushBitset()
						remainingWork := primaryExactRangeMaxMaskMergeWork - mergeWork
						if len(acc) > remainingWork || len(probe) > remainingWork-len(acc) {
							return false, nil
						}
						mergeWork += len(acc) + len(probe)
						if len(acc) == 0 {
							acc, probe = probe, acc[:0]
						} else {
							merge = unionPrimaryExactRangeMasks(merge[:0], acc, probe)
							acc, merge = merge, acc[:0]
						}
						break
					}
				}
				terms++
				return true, nil
			}
			remainingWork := primaryExactRangeMaxMaskMergeWork - mergeWork
			if len(acc) > remainingWork || len(probe) > remainingWork-len(acc) {
				return false, nil
			}
			stepWork := len(acc) + len(probe)
			mergeWork += stepWork
			if len(acc) == 0 {
				acc, probe = probe, acc[:0]
			} else {
				merge = unionPrimaryExactRangeMasks(merge[:0], acc, probe)
				acc, merge = merge, acc[:0]
			}
			terms++
			return true, nil
		}

		for at := start; at < len(resident.leaves); at++ {
			leaf := &resident.leaves[at]
			if len(upper) != 0 && bytes.Compare(leaf.firstKey, upper) >= 0 {
				break
			}
			iterator := leaf.view.Range(lower, upper)
			for {
				key, _, next := iterator.Next()
				if !next {
					break
				}
				bounded, err := appendTerm(key)
				if err != nil {
					releaseBS()
					return dst, false, err
				}
				if !bounded {
					workspace.rangeProbe = probe
					workspace.rangeAcc = acc
					workspace.rangeMerge = merge
					workspace.rangeLast = last
					workspace.lastProbe = IndexProbeStats{}
					return dst, false, nil
				}
			}
		}

		// A term created after the fold base is absent from the resident leaf
		// walk, and the window keeps its terms in order. Base-backed entries were already resolved
		// above and are skipped to avoid duplicate physical work.
		if epoch.termRecordCount.Load() != 0 {
			for id := epoch.firstTerm(indexID, lower); id != primaryExactNilIdx; id = epoch.nextTerm(id) {
				entry := epoch.termEntries.at(id)
				key := epoch.termBytesFor(entry)
				if len(upper) != 0 && bytes.Compare(key, upper) >= 0 {
					break
				}
				if primaryExactResidentHasTerm(
					resident, s.collection.storeID, key,
				) ||
					!primaryExactEntryVisible(epoch, entry, s.state.root.Generation) {
					continue
				}
				bounded, err := appendTerm(key)
				if err != nil {
					releaseBS()
					return dst, false, err
				}
				if !bounded {
					workspace.rangeProbe = probe
					workspace.rangeAcc = acc
					workspace.rangeMerge = merge
					workspace.rangeLast = last
					workspace.lastProbe = IndexProbeStats{}
					return dst, false, nil
				}
			}
		}
	}

	// Open-upper-bound soundness on compound prefix+range (e.g. a = ? AND b > ?):
	// JSON containers (arrays/objects) sort above all scalars under evalCmp, so
	// documents with matching leading scalar prefix components[:prefixLen] and a
	// container at column prefixLen are stored at the truncated prefix key
	// [ver][c_0]...[c_{prefixLen-1}][0x00] which sorts strictly before lower.
	// Union that single exact term so container values are never dropped.
	if prefixLen > 0 && span.HasLower && !span.HasUpper {
		truncKey, truncOK := storeio.AppendIndexTermKey(
			workspace.needle[:0], components[:prefixLen],
		)
		if cap(truncKey) > cap(workspace.needle) {
			workspace.needle = truncKey
		}
		if truncOK {
			workspace.lastProbe = IndexProbeStats{}
			var err error
			probe, err = s.appendPrimaryExactMasksKey(
				probe[:0], workspace, indexID, truncKey,
			)
			if err != nil {
				releaseBS()
				return dst, false, err
			}
			if len(probe) != 0 {
				if terms == primaryExactRangeMaxTerms {
					workspace.rangeProbe = probe
					workspace.rangeAcc = acc
					workspace.rangeMerge = merge
					workspace.rangeLast = last
					workspace.lastProbe = IndexProbeStats{}
					return dst, false, nil
				}
				postingPages += workspace.lastProbe.PostingPages
				if useBitset {
					for _, m := range probe {
						if mergeWork >= primaryExactRangeMaxMaskMergeWork {
							workspace.rangeProbe = probe
							workspace.rangeAcc = acc
							workspace.rangeMerge = merge
							workspace.rangeLast = last
							workspace.lastProbe = IndexProbeStats{}
							return dst, false, nil
						}
						mergeWork++
						if !bs.add(m.Chunk, m.Bits) {
							flushBitset()
							remainingWork := primaryExactRangeMaxMaskMergeWork - mergeWork
							if len(acc) > remainingWork || len(probe) > remainingWork-len(acc) {
								workspace.rangeProbe = probe
								workspace.rangeAcc = acc
								workspace.rangeMerge = merge
								workspace.rangeLast = last
								workspace.lastProbe = IndexProbeStats{}
								return dst, false, nil
							}
							mergeWork += len(acc) + len(probe)
							if len(acc) == 0 {
								acc, probe = probe, acc[:0]
							} else {
								merge = unionPrimaryExactRangeMasks(merge[:0], acc, probe)
								acc, merge = merge, acc[:0]
							}
							break
						}
					}
				} else {
					remainingWork := primaryExactRangeMaxMaskMergeWork - mergeWork
					if len(acc) > remainingWork || len(probe) > remainingWork-len(acc) {
						workspace.rangeProbe = probe
						workspace.rangeAcc = acc
						workspace.rangeMerge = merge
						workspace.rangeLast = last
						workspace.lastProbe = IndexProbeStats{}
						releaseBS()
						return dst, false, nil
					}
					mergeWork += len(acc) + len(probe)
					if len(acc) == 0 {
						acc, probe = probe, acc[:0]
					} else {
						merge = unionPrimaryExactRangeMasks(merge[:0], acc, probe)
						acc, merge = merge, acc[:0]
					}
				}
				terms++
			}
		}
	}

	workspace.rangeProbe = probe
	workspace.rangeAcc = acc
	workspace.rangeMerge = merge
	workspace.rangeLast = last
	if useBitset {
		out, stats := bs.drain(dst)
		stats.PostingPages = postingPages
		workspace.lastProbe = stats
		releaseBS()
		return out, true, nil
	}
	stats := IndexProbeStats{PostingPages: postingPages}
	for _, mask := range acc {
		if mask.Bits == 0 {
			continue
		}
		stats.CandidateRows += uint64(bits.OnesCount64(mask.Bits))
		stats.CandidateChunks++
	}
	workspace.lastProbe = stats
	releaseBS()
	return append(dst, acc...), true, nil
}

// ExactPrefixBitsetScratch owns a reusable flat chunk-bitset accumulator for
// O(T + C) unbounded ordered-index prefix mask unioning with zero per-term
// slice copying and zero heap allocations when warm.
type ExactPrefixBitsetScratch struct {
	bits    []uint64
	touched []uint32
	ws      IndexWorkspace
}

const exactPrefixBitsetMaxTiles = 65536

const exactRangeBitsetSlotsCount = 16

var exactRangeBitsetSlots [exactRangeBitsetSlotsCount]atomic.Pointer[ExactPrefixBitsetScratch]

func acquireExactRangeBitset() (*ExactPrefixBitsetScratch, int) {
	for i := range exactRangeBitsetSlots {
		if bs := exactRangeBitsetSlots[i].Swap(nil); bs != nil {
			bs.reset()
			return bs, i
		}
	}
	return &ExactPrefixBitsetScratch{}, -1
}

func releaseExactRangeBitset(bs *ExactPrefixBitsetScratch, slot int) {
	if bs == nil {
		return
	}
	bs.reset()
	if slot >= 0 && slot < exactRangeBitsetSlotsCount && exactRangeBitsetSlots[slot].CompareAndSwap(nil, bs) {
		return
	}
	for i := range exactRangeBitsetSlots {
		if exactRangeBitsetSlots[i].CompareAndSwap(nil, bs) {
			return
		}
	}
}

func (sc *ExactPrefixBitsetScratch) reset() {
	for _, id := range sc.touched {
		if int(id) < len(sc.bits) {
			sc.bits[id] = 0
		}
	}
	sc.touched = sc.touched[:0]
}

func (sc *ExactPrefixBitsetScratch) add(tileID uint32, maskBits uint64) bool {
	if maskBits == 0 {
		return true
	}
	if int(tileID) >= exactPrefixBitsetMaxTiles {
		return false
	}
	if int(tileID) >= len(sc.bits) {
		grow := max(int(tileID)+1, len(sc.bits)*2)
		if grow < 256 {
			grow = 256
		}
		if grow > exactPrefixBitsetMaxTiles {
			grow = exactPrefixBitsetMaxTiles
		}
		next := make([]uint64, grow)
		copy(next, sc.bits)
		sc.bits = next
	}
	if sc.bits[tileID] == 0 {
		sc.touched = append(sc.touched, tileID)
	}
	sc.bits[tileID] |= maskBits
	return true
}

func (sc *ExactPrefixBitsetScratch) drain(dst []store.Mask) ([]store.Mask, IndexProbeStats) {
	if len(sc.touched) == 0 {
		return dst, IndexProbeStats{}
	}
	sorted := true
	for i := 1; i < len(sc.touched); i++ {
		if sc.touched[i] < sc.touched[i-1] {
			sorted = false
			break
		}
	}
	if !sorted {
		slices.Sort(sc.touched)
	}
	var stats IndexProbeStats
	for _, id := range sc.touched {
		bitsWord := sc.bits[id]
		sc.bits[id] = 0
		if bitsWord == 0 {
			continue
		}
		dst = append(dst, store.Mask{Chunk: id, Bits: bitsWord})
		stats.CandidateRows += uint64(bits.OnesCount64(bitsWord))
		stats.CandidateChunks++
	}
	sc.touched = sc.touched[:0]
	return dst, stats
}

// AppendIndexPrefixCandidateMasksUnboundedInto unions ALL canonical ordered
// index terms matching a 1..N-component equality prefix using an O(T + C) flat
// chunk-bitset accumulator without hitting primaryExactRangeMaxTerms. It falls
// back cleanly (bounded=false) only if a tile ID exceeds
// exactPrefixBitsetMaxTiles (> 4M rows).
func (s *Snapshot) AppendIndexPrefixCandidateMasksUnboundedInto(
	dst []store.Mask,
	sc *ExactPrefixBitsetScratch,
	name string,
	prefix ...vibejson.Index,
) ([]store.Mask, bool, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return dst, false, ErrClosed
	}
	if sc == nil {
		var local ExactPrefixBitsetScratch
		sc = &local
	}
	sc.ws.lastProbe = IndexProbeStats{}
	if len(prefix) == 0 {
		return dst, false, nil
	}
	indexID, ok := s.indexNameIDs[name]
	if !ok {
		return dst, false, store.ErrIndexNotFound
	}
	if int(indexID) >= len(s.indexes) || s.indexes[indexID].N == 0 {
		return dst, false, store.ErrIndexArity
	}
	exact := s.indexes[indexID]
	prefixLen := len(prefix)
	if prefixLen > int(exact.N) {
		return dst, false, store.ErrIndexArity
	}
	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	for i := range prefix {
		component, cok := primaryExactComponent(prefix[i].Root().Raw())
		if !cok {
			return dst, false, store.ErrIndexScalar
		}
		components[i] = component
	}
	// Full-arity equality resolves directly to one exact term lookup.
	if prefixLen == int(exact.N) {
		key, kok := storeio.AppendIndexTermKey(sc.ws.needle[:0], components[:prefixLen])
		if cap(key) > cap(sc.ws.needle) {
			sc.ws.needle = key
		}
		if !kok {
			return dst, false, store.ErrIndexScalar
		}
		out, err := s.appendPrimaryExactMasksKey(dst, &sc.ws, indexID, key)
		if err != nil {
			return dst, false, err
		}
		return out, true, nil
	}

	lower, lok := storeio.AppendIndexTermPrefixLower(sc.ws.rangeLower[:0], components[:prefixLen])
	if !lok {
		return dst, false, store.ErrIndexScalar
	}
	sc.ws.rangeLower = lower
	upper, uok := storeio.AppendIndexTermPrefixUpper(sc.ws.rangeUpper[:0], components[:prefixLen])
	if !uok {
		return dst, false, store.ErrIndexScalar
	}
	sc.ws.rangeUpper = upper
	if bytes.Compare(lower, upper) >= 0 {
		return dst, true, nil
	}

	epoch := s.epoch
	if epoch == nil {
		return dst, true, nil
	}
	if !epoch.hydrated.Load() {
		if err := epoch.ensureHydrated(s.collection); err != nil {
			return dst, false, err
		}
	}
	if int(indexID) >= len(epoch.exact) {
		return dst, true, nil
	}
	resident := &epoch.exact[indexID]
	start := 0
	if len(resident.leaves) != 0 {
		start = primaryExactLeafAt(resident.leaves, lower, 0)
		if start < 0 {
			start = 0
		}
	}

	sc.reset()
	postingPages := 0
	noOverlay := epoch.termRecordCount.Load() == 0 && epoch.tileRecordCount.Load() == 0
	if noOverlay {
		for at := start; at < len(resident.leaves); at++ {
			leaf := &resident.leaves[at]
			if bytes.Compare(leaf.firstKey, upper) >= 0 {
				break
			}
			iterator := leaf.view.Range(lower, upper)
			leafHit := false
			for {
				_, match, next := iterator.Next()
				if !next {
					break
				}
				leafHit = true
				maskIt := match.MaskIterator()
				for {
					tileID, mask, mok := maskIt.Next()
					if !mok {
						break
					}
					if mask.Chunk != 0 || mask.Bits == 0 ||
						mask.Bits&^epoch.live.word(tileID) != 0 {
						sc.reset()
						return dst, false, storeio.ErrPrimaryExactIndexCorrupt
					}
					if !sc.add(tileID, mask.Bits) {
						sc.reset()
						return dst, false, nil
					}
				}
			}
			if leafHit {
				postingPages++
			}
		}
	} else {
		probe := sc.ws.rangeProbe[:0]
		last := sc.ws.rangeLast[:0]
		addKey := func(key []byte) (bool, error) {
			if bytes.Equal(last, key) {
				return true, nil
			}
			last = append(last[:0], key...)
			sc.ws.lastProbe = IndexProbeStats{}
			var err error
			probe, err = s.appendPrimaryExactMasksKey(probe[:0], &sc.ws, indexID, key)
			if err != nil {
				return false, err
			}
			postingPages += sc.ws.lastProbe.PostingPages
			for _, m := range probe {
				if !sc.add(m.Chunk, m.Bits) {
					return false, nil
				}
			}
			return true, nil
		}
		for at := start; at < len(resident.leaves); at++ {
			leaf := &resident.leaves[at]
			if bytes.Compare(leaf.firstKey, upper) >= 0 {
				break
			}
			iterator := leaf.view.Range(lower, upper)
			for {
				key, _, next := iterator.Next()
				if !next {
					break
				}
				bounded, err := addKey(key)
				if err != nil {
					sc.reset()
					sc.ws.rangeProbe = probe
					sc.ws.rangeLast = last
					return dst, false, err
				}
				if !bounded {
					sc.reset()
					sc.ws.rangeProbe = probe
					sc.ws.rangeLast = last
					return dst, false, nil
				}
			}
		}
		if epoch.termRecordCount.Load() != 0 {
			for id := epoch.firstTerm(indexID, lower); id != primaryExactNilIdx; id = epoch.nextTerm(id) {
				entry := epoch.termEntries.at(id)
				key := epoch.termBytesFor(entry)
				if len(upper) != 0 && bytes.Compare(key, upper) >= 0 {
					break
				}
				if primaryExactResidentHasTerm(resident, s.collection.storeID, key) ||
					!primaryExactEntryVisible(epoch, entry, s.state.root.Generation) {
					continue
				}
				bounded, err := addKey(key)
				if err != nil {
					sc.reset()
					sc.ws.rangeProbe = probe
					sc.ws.rangeLast = last
					return dst, false, err
				}
				if !bounded {
					sc.reset()
					sc.ws.rangeProbe = probe
					sc.ws.rangeLast = last
					return dst, false, nil
				}
			}
		}
		sc.ws.rangeProbe = probe
		sc.ws.rangeLast = last
	}

	out, stats := sc.drain(dst)
	stats.PostingPages = postingPages
	sc.ws.lastProbe = stats
	return out, true, nil
}

func primaryExactResidentHasTerm(
	resident *primaryExactResident,
	storeID [16]byte,
	key []byte,
) bool {
	if resident == nil || len(resident.leaves) == 0 {
		return false
	}
	at := primaryExactLeafAt(resident.leaves, key, 0)
	if at < 0 {
		at = 0
	}
	record := storeio.IndexTermKeyRecord{
		Canonical: key,
		RouteHash: storeio.IndexTermRouteHash(storeID, key),
	}
	for ; at < len(resident.leaves); at++ {
		leaf := &resident.leaves[at]
		if bytes.Compare(leaf.firstKey, key) > 0 {
			break
		}
		if _, ok := leaf.view.LookupRecord(record); ok {
			return true
		}
	}
	return false
}

func unionPrimaryExactRangeMasks(
	dst, left, right []store.Mask,
) []store.Mask {
	i, j := 0, 0
	for i < len(left) && j < len(right) {
		switch {
		case left[i].Chunk < right[j].Chunk:
			dst = append(dst, left[i])
			i++
		case left[i].Chunk > right[j].Chunk:
			dst = append(dst, right[j])
			j++
		default:
			dst = append(dst, store.Mask{
				Chunk: left[i].Chunk,
				Bits:  left[i].Bits | right[j].Bits,
			})
			i++
			j++
		}
	}
	dst = append(dst, left[i:]...)
	return append(dst, right[j:]...)
}

// primaryExactStagedLeaf is one leaf staged durable by the bulk build or a
// checkpoint: its page ref plus the catalog entry fields derived from its
// content.
type primaryExactStagedLeaf struct {
	ref       storeio.PageRef
	member    uint16
	firstKey  []byte
	firstTile uint32
	piece     bool
	runCut    bool
}

// stagePrimaryExactCatalog writes the ordered catalog for one physical
// index's staged leaves: one level-0 page when the entries fit a single
// MaxPageSize extent, else level-0 children under one level-1 page (catalog
// tree depth ≤ 2). It returns the root-entry reference and appends every
// written catalog page to pages.
func stagePrimaryExactCatalog(
	sink storeio.PrimaryGraphBuildSink,
	pageSize, maxPageSize uint32,
	staged []primaryExactStagedLeaf,
	pages []storeio.PageRef,
) (storeio.PageRef, []storeio.PageRef, error) {
	var local [96]storeio.PrimaryExactCatalogEntry
	entries := local[:0]
	if len(staged) > cap(entries) {
		entries = make([]storeio.PrimaryExactCatalogEntry, len(staged))
	}
	entries = entries[:len(staged)]
	budget := int(maxPageSize) - storeio.PageHeaderSize - storeio.PageTrailerSize
	entryBytes := 0
	for i := range staged {
		prefix := staged[i].firstKey
		if len(prefix) > storeio.PrimaryExactCatalogPrefixBytes {
			prefix = prefix[:storeio.PrimaryExactCatalogPrefixBytes]
		}
		flags := uint8(0)
		if staged[i].piece {
			flags |= storeio.PrimaryExactCatalogPiece
		}
		if staged[i].runCut {
			flags |= storeio.PrimaryExactCatalogRunCut
		}
		entries[i] = storeio.PrimaryExactCatalogEntry{
			Leaf: staged[i].ref, Member: staged[i].member, FirstTile: staged[i].firstTile,
			Flags: flags, Prefix: prefix,
		}
		entryBytes += storeio.PrimaryExactCatalogEntryBytes(len(prefix))
		if i > 0 && entries[i].Leaf.Kind == storeio.PagePrimaryExactPack && entries[i].Leaf == entries[i-1].Leaf {
			entryBytes -= storeio.PageRefSize
		}
	}
	stagePage := func(
		fill func(dst []byte, logicalID uint64) ([]byte, error),
		payloadBytes int,
	) (storeio.PageRef, error) {
		extent, ok := primaryExactExtent(
			payloadBytes+storeio.PageHeaderSize+storeio.PageTrailerSize,
			pageSize, maxPageSize,
		)
		if !ok {
			return storeio.PageRef{}, storeio.ErrPrimaryExactIndexCorrupt
		}
		return stageExactPage(sink, storeio.PagePrimaryExactCatalog, extent, fill)
	}
	single := primaryExactCatalogHeaderReserve + entryBytes
	if single+storeio.PageHeaderSize+storeio.PageTrailerSize <= int(maxPageSize) {
		ref, err := stagePage(func(dst []byte, logicalID uint64) ([]byte, error) {
			return storeio.EncodePrimaryExactCatalogLeafPage(
				dst, sink.StoreIdentity(), sink.BuildGeneration(), logicalID, entries,
			)
		}, single)
		if err != nil {
			return storeio.PageRef{}, pages, err
		}
		return ref, append(pages, ref), nil
	}
	// Two-level spill: fill level-0 children to the extent budget, then one
	// level-1 page naming them in order.
	var children []storeio.PageRef
	for start := 0; start < len(entries); {
		bytesUsed := primaryExactCatalogHeaderReserve
		end := start
		for end < len(entries) {
			next := storeio.PrimaryExactCatalogEntryBytes(
				len(entries[end].Prefix),
			)
			if bytesUsed+next > budget {
				break
			}
			bytesUsed += next
			end++
		}
		if end == start {
			return storeio.PageRef{}, pages, storeio.ErrPrimaryExactIndexCorrupt
		}
		child := entries[start:end]
		ref, err := stagePage(func(dst []byte, logicalID uint64) ([]byte, error) {
			return storeio.EncodePrimaryExactCatalogLeafPage(
				dst, sink.StoreIdentity(), sink.BuildGeneration(), logicalID, child,
			)
		}, bytesUsed)
		if err != nil {
			return storeio.PageRef{}, pages, err
		}
		children = append(children, ref)
		pages = append(pages, ref)
		start = end
	}
	indexBytes := primaryExactCatalogHeaderReserve +
		len(children)*storeio.PageRefSize
	if indexBytes+storeio.PageHeaderSize+storeio.PageTrailerSize >
		int(maxPageSize) {
		return storeio.PageRef{}, pages, fmt.Errorf(
			"%w: exact catalog exceeds depth-2 bound",
			storeio.ErrPrimaryExactIndexCorrupt,
		)
	}
	ref, err := stagePage(func(dst []byte, logicalID uint64) ([]byte, error) {
		return storeio.EncodePrimaryExactCatalogIndexPage(
			dst, sink.StoreIdentity(), sink.BuildGeneration(), logicalID, children,
		)
	}, indexBytes)
	if err != nil {
		return storeio.PageRef{}, pages, err
	}
	return ref, append(pages, ref), nil
}

// primaryExactCatalogHeaderReserve mirrors the storeio catalog header size
// for staging arithmetic.
const primaryExactCatalogHeaderReserve = 16

// buildPrimaryExactTerms materializes one physical index's sorted canonical
// term slice from the (term → tile → bits) map, in the exact input shape the
// cutter and leaf builder consume. Chunk-0-only postings encode through the
// leaf's direct representations; the synthetic (tile, rows) record plus the
// mask is the builder's complete input (see encode paths).
func buildPrimaryExactTerms(
	storeID [16]byte,
	terms map[string]map[uint32]uint64,
	live map[uint32]*[storeio.TermPostingTileChunks]uint64,
) ([]storeio.IndexTermLeafTerm, error) {
	if len(terms) == 0 {
		return nil, nil
	}
	keys := make([]string, 0, len(terms))
	totalPostings := 0
	maxTiles := 0
	for key, tileMap := range terms {
		keys = append(keys, key)
		totalPostings += len(tileMap)
		if len(tileMap) > maxTiles {
			maxTiles = len(tileMap)
		}
	}
	slices.Sort(keys)
	out := make([]storeio.IndexTermLeafTerm, len(keys))
	postingSlab := make([]storeio.IndexTermLeafPosting, totalPostings)
	tiles := make([]uint32, 0, maxTiles)
	slabAt := 0
	for termAt, key := range keys {
		record, ok := storeio.OpenIndexTermKeyRecord(storeID, byteview.Bytes(key))
		if !ok {
			return nil, fmt.Errorf(
				"%w: canonical exact term", storeio.ErrInvalidWrite,
			)
		}
		tileMap := terms[key]
		tiles = tiles[:0]
		for tileID := range tileMap {
			tiles = append(tiles, tileID)
		}
		slices.Sort(tiles)
		postings := postingSlab[slabAt : slabAt+len(tiles) : slabAt+len(tiles)]
		slabAt += len(tiles)
		for postingAt, tileID := range tiles {
			maskBits := tileMap[tileID]
			liveMask := live[tileID]
			if liveMask == nil {
				return nil, storeio.ErrPrimaryExactIndexCorrupt
			}
			postings[postingAt] = storeio.IndexTermLeafPosting{
				Posting: storeio.TermPosting{
					TileID: tileID,
					Rows:   uint16(bits.OnesCount64(maskBits)),
				},
				Live:       liveMask,
				Chunk0Bits: maskBits, Chunk0Only: true,
			}
		}
		out[termAt] = storeio.IndexTermLeafTerm{Key: record, Postings: postings}
	}
	return out, nil
}

type primaryExactTermKeySpan struct {
	off uint32
	len uint32
}

type primaryExactTermTile struct {
	tileID uint32
	bits   uint64
}

type primaryExactTermTiles struct {
	singleTile uint32
	singleBits uint64
	hasSingle  bool
	small      []primaryExactTermTile
	big        map[uint32]uint64
}

func (t *primaryExactTermTiles) len() int {
	if t.big != nil {
		return len(t.big)
	}
	n := len(t.small)
	if t.hasSingle {
		n++
	}
	return n
}

func (t *primaryExactTermTiles) set(tileID uint32, mask uint64) {
	if t.big != nil {
		t.big[tileID] = mask
		return
	}
	if t.hasSingle {
		if t.singleTile == tileID {
			t.singleBits = mask
			return
		}
	} else if len(t.small) == 0 {
		t.singleTile = tileID
		t.singleBits = mask
		t.hasSingle = true
		return
	}
	for i := range t.small {
		if t.small[i].tileID == tileID {
			t.small[i].bits = mask
			return
		}
	}
	if len(t.small) < 7 {
		t.small = append(t.small, primaryExactTermTile{tileID: tileID, bits: mask})
		return
	}
	m := make(map[uint32]uint64, len(t.small)+2)
	if t.hasSingle {
		m[t.singleTile] = t.singleBits
		t.hasSingle = false
	}
	for _, p := range t.small {
		m[p.tileID] = p.bits
	}
	t.small = nil
	m[tileID] = mask
	t.big = m
}

func (t *primaryExactTermTiles) orTile(tileID uint32, mask uint64) {
	if t.big != nil {
		t.big[tileID] |= mask
		return
	}
	if t.hasSingle {
		if t.singleTile == tileID {
			t.singleBits |= mask
			return
		}
	} else if len(t.small) == 0 {
		t.singleTile = tileID
		t.singleBits = mask
		t.hasSingle = true
		return
	}
	for i := range t.small {
		if t.small[i].tileID == tileID {
			t.small[i].bits |= mask
			return
		}
	}
	if len(t.small) < 7 {
		t.small = append(t.small, primaryExactTermTile{tileID: tileID, bits: mask})
		return
	}
	m := make(map[uint32]uint64, len(t.small)+2)
	if t.hasSingle {
		m[t.singleTile] = t.singleBits
		t.hasSingle = false
	}
	for _, p := range t.small {
		m[p.tileID] = p.bits
	}
	t.small = nil
	m[tileID] = mask
	t.big = m
}

func (t *primaryExactTermTiles) delete(tileID uint32) {
	if t.big != nil {
		delete(t.big, tileID)
		return
	}
	if t.hasSingle && t.singleTile == tileID {
		t.hasSingle = false
		t.singleTile = 0
		t.singleBits = 0
		return
	}
	for i := range t.small {
		if t.small[i].tileID == tileID {
			last := len(t.small) - 1
			t.small[i] = t.small[last]
			t.small = t.small[:last]
			return
		}
	}
}

func (t *primaryExactTermTiles) appendTo(dst []primaryExactTermTile) []primaryExactTermTile {
	if t.big != nil {
		for tileID, mask := range t.big {
			dst = append(dst, primaryExactTermTile{tileID: tileID, bits: mask})
		}
		return dst
	}
	if t.hasSingle {
		dst = append(dst, primaryExactTermTile{tileID: t.singleTile, bits: t.singleBits})
	}
	return append(dst, t.small...)
}

// primaryExactTermSet stores one physical index's canonical (term -> tile -> bits)
// mapping without Go string maps or per-key Go string allocations.
type primaryExactTermSet struct {
	index *bytemap.Table[uint32]
	arena []byte
	spans []primaryExactTermKeySpan
	terms []primaryExactTermTiles
}

func newPrimaryExactTermSet() primaryExactTermSet {
	return primaryExactTermSet{
		index: bytemap.NewTable[uint32](0),
	}
}

func (s *primaryExactTermSet) get(key []byte) (int, bool) {
	if s.index == nil {
		return 0, false
	}
	id, ok := s.index.Get(key)
	if !ok {
		return 0, false
	}
	return int(id), true
}

func (s *primaryExactTermSet) getOrAdd(key []byte) int {
	if s.index == nil {
		s.index = bytemap.NewTable[uint32](0)
	}
	if id, ok := s.index.Get(key); ok {
		return int(id)
	}
	id := len(s.spans)
	off := uint32(len(s.arena))
	s.arena = append(s.arena, key...)
	s.spans = append(s.spans, primaryExactTermKeySpan{off: off, len: uint32(len(key))})
	s.terms = append(s.terms, primaryExactTermTiles{})
	s.index.Put(key, uint32(id))
	return id
}

func (s *primaryExactTermSet) keyAt(id int) []byte {
	sp := s.spans[id]
	return s.arena[sp.off : sp.off+sp.len]
}

func buildPrimaryExactTermsWords(
	storeID [16]byte,
	terms *primaryExactTermSet,
	live map[uint32]uint64,
) ([]storeio.IndexTermLeafTerm, error) {
	if terms == nil || len(terms.spans) == 0 {
		return nil, nil
	}
	order := make([]uint32, 0, len(terms.spans))
	totalPostings := 0
	maxTiles := 0
	for id := range terms.spans {
		n := terms.terms[id].len()
		if n == 0 {
			continue
		}
		order = append(order, uint32(id))
		totalPostings += n
		if n > maxTiles {
			maxTiles = n
		}
	}
	if len(order) == 0 {
		return nil, nil
	}
	slices.SortFunc(order, func(a, b uint32) int {
		return bytes.Compare(terms.keyAt(int(a)), terms.keyAt(int(b)))
	})
	out := make([]storeio.IndexTermLeafTerm, len(order))
	postingSlab := make([]storeio.IndexTermLeafPosting, totalPostings)
	tilePairs := make([]primaryExactTermTile, 0, maxTiles)
	slabAt := 0
	for termAt, id := range order {
		record, ok := storeio.OpenIndexTermKeyRecord(storeID, terms.keyAt(int(id)))
		if !ok {
			return nil, fmt.Errorf(
				"%w: canonical exact term", storeio.ErrInvalidWrite,
			)
		}
		tilePairs = terms.terms[id].appendTo(tilePairs[:0])
		slices.SortFunc(tilePairs, func(a, b primaryExactTermTile) int {
			if a.tileID < b.tileID {
				return -1
			}
			if a.tileID > b.tileID {
				return 1
			}
			return 0
		})
		postings := postingSlab[slabAt : slabAt+len(tilePairs) : slabAt+len(tilePairs)]
		slabAt += len(tilePairs)
		for postingAt, tp := range tilePairs {
			if _, ok := live[tp.tileID]; !ok {
				return nil, storeio.ErrPrimaryExactIndexCorrupt
			}
			postings[postingAt] = storeio.IndexTermLeafPosting{
				Posting: storeio.TermPosting{
					TileID: tp.tileID,
					Rows:   uint16(bits.OnesCount64(tp.bits)),
				},
				Live:       &primaryExactChunk0LiveSentinel,
				Chunk0Bits: tp.bits, Chunk0Only: true,
			}
		}
		out[termAt] = storeio.IndexTermLeafTerm{Key: record, Postings: postings}
	}
	return out, nil
}

func (c *Table) encodePrimaryExactLeavesWords(
	terms *primaryExactTermSet,
	live map[uint32]uint64,
	table *primaryLiveTable,
) ([]primaryExactLeaf, error) {
	ordered, err := buildPrimaryExactTermsWords(c.storeID, terms, live)
	if err != nil || len(ordered) == 0 {
		return nil, err
	}
	budget := storeio.IndexTermLeafPackCutBudget(uint32(c.options.MaxPageSize))
	var admitTile [storeio.TermPostingTileChunks]uint64
	admitLookup := table.admitLookup(&admitTile)
	liveLookup := table.lookup
	var leaves []primaryExactLeaf
	var builder storeio.IndexTermLeafBuilder
	err = storeio.CutIndexTermLeaves(
		ordered, budget,
		func(leafTerms []storeio.IndexTermLeafTerm, piece bool) error {
			encoded, encErr := builder.Append(
				nil, c.storeID, leafTerms,
			)
			if encErr != nil {
				return encErr
			}
			view, viewErr := storeio.OpenIndexTermLeaf(
				encoded, c.storeID, admitLookup,
			)
			if viewErr != nil {
				return viewErr
			}
			view = view.WithLive(liveLookup)
			leaf, leafErr := c.newPrimaryExactResidentLeaf(encoded, view, piece)
			if leafErr != nil {
				return leafErr
			}
			leaves = append(leaves, leaf)
			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	return leaves, nil
}

// encodePrimaryExactLeaves cuts and encodes one physical index's full term
// sequence into the resident spanned leaf set: the shared cutter decides the
// boundaries and AppendIndexTermLeaf encodes each leaf, so the output is
// byte-identical to a bulk build of the same postings — the invariant-4
// identity anchor, now spanning leaves.
func (c *Table) encodePrimaryExactLeaves(
	terms map[string]map[uint32]uint64,
	live map[uint32]*[storeio.TermPostingTileChunks]uint64,
	liveLookup storeio.IndexTermLeafLiveLookup,
) ([]primaryExactLeaf, error) {
	ordered, err := buildPrimaryExactTerms(c.storeID, terms, live)
	if err != nil || len(ordered) == 0 {
		return nil, err
	}
	budget := storeio.IndexTermLeafPackCutBudget(uint32(c.options.MaxPageSize))
	var leaves []primaryExactLeaf
	var builder storeio.IndexTermLeafBuilder
	err = storeio.CutIndexTermLeaves(
		ordered, budget,
		func(leafTerms []storeio.IndexTermLeafTerm, piece bool) error {
			encoded, encErr := builder.Append(
				nil, c.storeID, leafTerms,
			)
			if encErr != nil {
				return encErr
			}
			view, viewErr := storeio.OpenIndexTermLeaf(
				encoded, c.storeID, liveLookup,
			)
			if viewErr != nil {
				return viewErr
			}
			leaf, leafErr := c.newPrimaryExactResidentLeaf(encoded, view, piece)
			if leafErr != nil {
				return leafErr
			}
			leaves = append(leaves, leaf)
			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	return leaves, nil
}

// primaryExactIndexPageBound returns a safe upper bound on the pages
// buildPrimaryExactIndexes will stage for records, computed before the build
// transaction opens so the single bulk commit can reserve exactly one
// bounded batch. It consumes the primary build's already planned leaf spans
// and simulates each term's posting tiles — exact for ordinal-slot leaf
// classes, bounded by min(rows, 4) bucket quadrants for hash-directory
// classes — and runs the
// REAL cutter over the simulated content. Simulated per-term sizes dominate
// the actual ones tile-for-stripe, greedy cut counts are monotone in item
// sizes, and a term the simulation splits into stripe pieces costs at least
// the one leaf it would otherwise occupy, so the simulated leaf count never
// undercounts the staged one; catalog pages are bounded with the maximum
// entry width.
func primaryExactIndexPageBound(
	storeID [16]byte,
	records []storeio.PrimaryGraphRecord,
	spans []storeio.PrimaryGraphLeafSpan,
	indexes []*store.ExactIndex,
	maxPageSize uint32,
) (int, error) {
	if len(indexes) == 0 {
		return 0, nil
	}
	if len(spans) == 0 {
		return 0, storeio.ErrInvalidWrite
	}
	budget := storeio.IndexTermLeafPackCutBudget(maxPageSize)
	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	var canonical [storeio.IndexTermMaxKeyBytes]byte
	total := 1 + 4 // the root page plus arithmetic headroom
	var (
		keyArena   []byte
		termKeys   []string
		pairs      []uint64
		order      []uint32
		termStarts []int
		termEnds   []int
	)
	termIndex := bytemap.NewTable[uint32](0)
	defer termIndex.Close()
	bucketRows := make(map[uint32]int)
	for _, exact := range indexes {
		termIndex.Reset()
		keyArena = keyArena[:0]
		termKeys = termKeys[:0]
		pairs = pairs[:0]
		intern := func(key []byte) uint32 {
			if id, exists := termIndex.Get(key); exists {
				return id
			}
			id := uint32(len(termKeys))
			start := len(keyArena)
			keyArena = append(keyArena, key...)
			stored := byteview.String(keyArena[start:len(keyArena):len(keyArena)])
			termIndex.Put(key, id)
			termKeys = append(termKeys, stored)
			return id
		}
		for _, span := range spans {
			if span.Ordinal {
				for row := span.First; row < span.Last; row++ {
					key, present, termErr := appendPrimaryExactDocumentTerm(
						canonical[:0], components[:], exact,
						byteview.Bytes(records[row].Value),
					)
					if termErr != nil {
						return 0, termErr
					}
					if !present {
						continue
					}
					termID := intern(key)
					tileID := uint32(span.Bucket)<<2 |
						uint32(row-span.First)>>6
					pairs = append(pairs, uint64(termID)<<32|uint64(tileID))
				}
				continue
			}
			clear(bucketRows)
			for row := span.First; row < span.Last; row++ {
				key, present, termErr := appendPrimaryExactDocumentTerm(
					canonical[:0], components[:], exact,
					byteview.Bytes(records[row].Value),
				)
				if termErr != nil {
					return 0, termErr
				}
				if !present {
					continue
				}
				bucketRows[intern(key)]++
			}
			for termID, rows := range bucketRows {
				for q := uint32(0); q < uint32(min(rows, 4)); q++ {
					tileID := uint32(span.Bucket)<<2 | q
					pairs = append(pairs, uint64(termID)<<32|uint64(tileID))
				}
			}
		}
		if len(termKeys) == 0 {
			continue
		}
		slices.Sort(pairs)
		// Deduplicate (termID, tileID) pairs in place.
		uniquePairs := pairs[:0]
		for i, pair := range pairs {
			if i == 0 || pair != pairs[i-1] {
				uniquePairs = append(uniquePairs, pair)
			}
		}
		pairs = uniquePairs

		if cap(termStarts) < len(termKeys) {
			termStarts = make([]int, len(termKeys))
			termEnds = make([]int, len(termKeys))
		} else {
			termStarts = termStarts[:len(termKeys)]
			termEnds = termEnds[:len(termKeys)]
		}
		for i := 0; i < len(pairs); {
			termID := uint32(pairs[i] >> 32)
			start := i
			for i < len(pairs) && uint32(pairs[i]>>32) == termID {
				i++
			}
			termStarts[termID] = start
			termEnds[termID] = i
		}

		order = order[:0]
		for id := range termKeys {
			order = append(order, uint32(id))
		}
		slices.SortFunc(order, func(a, b uint32) int {
			if termKeys[a] < termKeys[b] {
				return -1
			}
			if termKeys[a] > termKeys[b] {
				return 1
			}
			return 0
		})
		terms := make([]storeio.IndexTermLeafTerm, len(order))
		postingArena := make([]storeio.IndexTermLeafPosting, 0, len(pairs))
		var live [storeio.TermPostingTileChunks]uint64
		live[0] = 1
		for at, termID := range order {
			record, ok := storeio.OpenIndexTermKeyRecord(
				storeID, byteview.Bytes(termKeys[termID]),
			)
			if !ok {
				return 0, fmt.Errorf(
					"%w: canonical exact term", storeio.ErrInvalidWrite,
				)
			}
			start := len(postingArena)
			for _, pair := range pairs[termStarts[termID]:termEnds[termID]] {
				postingArena = append(postingArena, storeio.IndexTermLeafPosting{
					Posting:    storeio.TermPosting{TileID: uint32(pair), Rows: 1},
					Live:       &live,
					Chunk0Bits: 1, Chunk0Only: true,
				})
			}
			terms[at] = storeio.IndexTermLeafTerm{
				Key: record, Postings: postingArena[start:len(postingArena):len(postingArena)],
			}
		}
		leaves := 0
		if err := storeio.CutIndexTermLeaves(
			terms, budget,
			func([]storeio.IndexTermLeafTerm, bool) error {
				leaves++
				return nil
			},
		); err != nil {
			return 0, err
		}
		entryMax := storeio.PrimaryExactCatalogEntryBytes(
			storeio.PrimaryExactCatalogPrefixBytes,
		)
		capacity := int(maxPageSize) - storeio.PageHeaderSize -
			storeio.PageTrailerSize - primaryExactCatalogHeaderReserve
		catalogPages := (leaves*entryMax + capacity - 1) / capacity
		if catalogPages == 0 {
			catalogPages = 1
		}
		if catalogPages > 1 {
			catalogPages++ // the level-1 page naming the children
		}
		total += leaves + catalogPages
	}
	return total, nil
}

type exactBulkTermMeta struct {
	off    uint32
	length uint32
}

type exactBulkTermSlot struct {
	hash   uint64
	termID uint32 // 1-based; 0 means empty slot
	_      uint32
}

type exactBulkPostingSlot struct {
	key  uint64 // uint64(termID)<<32 | uint64(tileID); 0 means empty slot
	bits uint64
}

// exactBulkTermCollector accumulates (term, tileID, bit) postings in flat,
// pointer-free open-addressed tables, avoiding per-term heap-allocated Go maps
// during bulk exact-index builds.
type exactBulkTermCollector struct {
	termArena    []byte
	termMeta     []exactBulkTermMeta
	termSlots    []exactBulkTermSlot
	postingSlots []exactBulkPostingSlot
	postingCount int
}

func exactBulkMix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func (c *exactBulkTermCollector) termBytes(termID uint32) []byte {
	meta := c.termMeta[termID-1]
	return c.termArena[meta.off : meta.off+meta.length]
}

func (c *exactBulkTermCollector) growTerms() {
	nextSize := len(c.termSlots) * 2
	if nextSize < 16 {
		nextSize = 16
	}
	next := make([]exactBulkTermSlot, nextSize)
	mask := uint64(nextSize - 1)
	for _, slot := range c.termSlots {
		if slot.termID == 0 {
			continue
		}
		idx := slot.hash & mask
		for next[idx].termID != 0 {
			idx = (idx + 1) & mask
		}
		next[idx] = slot
	}
	c.termSlots = next
}

func (c *exactBulkTermCollector) growPostings() {
	nextSize := len(c.postingSlots) * 2
	if nextSize < 16 {
		nextSize = 16
	}
	next := make([]exactBulkPostingSlot, nextSize)
	mask := uint64(nextSize - 1)
	for _, slot := range c.postingSlots {
		if slot.key == 0 {
			continue
		}
		idx := exactBulkMix64(slot.key) & mask
		for next[idx].key != 0 {
			idx = (idx + 1) & mask
		}
		next[idx] = slot
	}
	c.postingSlots = next
}

func (c *exactBulkTermCollector) internTerm(key []byte) (uint32, error) {
	if (len(c.termMeta)+1)*10 > len(c.termSlots)*7 {
		c.growTerms()
	}
	h := exactContribHash(key)
	mask := uint64(len(c.termSlots) - 1)
	idx := h & mask
	for {
		slot := c.termSlots[idx]
		if slot.termID == 0 {
			if uint64(len(c.termMeta)) >= uint64(^uint32(0)) ||
				uint64(len(c.termArena))+uint64(len(key)) > uint64(^uint32(0)) {
				return 0, storeio.ErrInvalidWrite
			}
			off := uint32(len(c.termArena))
			c.termArena = append(c.termArena, key...)
			c.termMeta = append(c.termMeta, exactBulkTermMeta{
				off:    off,
				length: uint32(len(key)),
			})
			termID := uint32(len(c.termMeta))
			c.termSlots[idx] = exactBulkTermSlot{hash: h, termID: termID}
			return termID, nil
		}
		if slot.hash == h && bytes.Equal(c.termBytes(slot.termID), key) {
			return slot.termID, nil
		}
		idx = (idx + 1) & mask
	}
}

func (c *exactBulkTermCollector) add(key []byte, tileID uint32, bit uint64) error {
	termID, err := c.internTerm(key)
	if err != nil {
		return err
	}
	if (c.postingCount+1)*10 > len(c.postingSlots)*7 {
		c.growPostings()
	}
	pkey := uint64(termID)<<32 | uint64(tileID)
	mask := uint64(len(c.postingSlots) - 1)
	idx := exactBulkMix64(pkey) & mask
	for {
		slot := &c.postingSlots[idx]
		if slot.key == 0 {
			slot.key = pkey
			slot.bits = bit
			c.postingCount++
			return nil
		}
		if slot.key == pkey {
			slot.bits |= bit
			return nil
		}
		idx = (idx + 1) & mask
	}
}

func (c *exactBulkTermCollector) buildTerms(storeID [16]byte) ([]storeio.IndexTermLeafTerm, error) {
	termCount := len(c.termMeta)
	if termCount == 0 {
		return nil, nil
	}
	order := make([]uint32, termCount)
	for i := range order {
		order[i] = uint32(i + 1)
	}
	slices.SortFunc(order, func(a, b uint32) int {
		return bytes.Compare(c.termBytes(a), c.termBytes(b))
	})
	ranks := make([]uint32, termCount)
	for rank, termID := range order {
		ranks[termID-1] = uint32(rank)
	}
	offsets := make([]int, termCount+1)
	for _, slot := range c.postingSlots {
		if slot.key == 0 {
			continue
		}
		termID := uint32(slot.key >> 32)
		offsets[ranks[termID-1]+1]++
	}
	for i := 1; i <= termCount; i++ {
		offsets[i] += offsets[i-1]
	}
	cursors := make([]int, termCount)
	copy(cursors, offsets[:termCount])
	postingSlab := make([]storeio.IndexTermLeafPosting, c.postingCount)
	for _, slot := range c.postingSlots {
		if slot.key == 0 {
			continue
		}
		termID := uint32(slot.key >> 32)
		tileID := uint32(slot.key)
		rank := ranks[termID-1]
		pos := cursors[rank]
		cursors[rank] = pos + 1
		postingSlab[pos] = storeio.IndexTermLeafPosting{
			Posting: storeio.TermPosting{
				TileID: tileID,
				Rows:   uint16(bits.OnesCount64(slot.bits)),
			},
			Live:       &primaryExactChunk0LiveSentinel,
			Chunk0Bits: slot.bits,
			Chunk0Only: true,
		}
	}
	out := make([]storeio.IndexTermLeafTerm, termCount)
	for rank, termID := range order {
		record, ok := storeio.OpenIndexTermKeyRecord(storeID, c.termBytes(termID))
		if !ok {
			return nil, fmt.Errorf(
				"%w: canonical exact term", storeio.ErrInvalidWrite,
			)
		}
		start, end := offsets[rank], offsets[rank+1]
		postings := postingSlab[start:end:end]
		if len(postings) > 1 {
			if len(postings) <= 16 {
				for i := 1; i < len(postings); i++ {
					p := postings[i]
					j := i - 1
					for j >= 0 && postings[j].Posting.TileID > p.Posting.TileID {
						postings[j+1] = postings[j]
						j--
					}
					postings[j+1] = p
				}
			} else {
				slices.SortFunc(postings, func(a, b storeio.IndexTermLeafPosting) int {
					if a.Posting.TileID < b.Posting.TileID {
						return -1
					}
					if a.Posting.TileID > b.Posting.TileID {
						return 1
					}
					return 0
				})
			}
		}
		out[rank] = storeio.IndexTermLeafTerm{Key: record, Postings: postings}
	}
	return out, nil
}

// buildPrimaryExactIndexes derives every physical index's posting tiles from
// the placements the primary build assigned each row, cuts each index's term
// sequence into spanned leaves through the shared content-defined cutter,
// stages the leaves and their ordered catalogs, and returns the exact-index
// root. Bulk build, checkpoint fold, and journal replay share the cutter, so
// identical final graphs produce byte-identical leaf sets regardless of path.
func buildPrimaryExactIndexes(
	sink storeio.PrimaryGraphBuildSink,
	records []storeio.PrimaryGraphRecord,
	placements []storeio.PrimaryGraphPlacement,
	indexes []*store.ExactIndex,
	pageSize, maxPageSize uint32,
) (storeio.PageRef, error) {
	if len(indexes) == 0 {
		return storeio.PageRef{}, nil
	}
	byIndex := make([]exactBulkTermCollector, len(indexes))
	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	var canonical [storeio.IndexTermMaxKeyBytes]byte
	for row, record := range records {
		placement := placements[row]
		tileID := uint32(placement.Bucket)<<2 | uint32(placement.Slot>>6)
		bit := uint64(1) << uint(placement.Slot&63)
		for indexID, exact := range indexes {
			key, present, err := appendPrimaryExactDocumentTerm(
				canonical[:0], components[:], exact,
				byteview.Bytes(record.Value),
			)
			if err != nil {
				return storeio.PageRef{}, err
			}
			if !present {
				continue
			}
			if err := byIndex[indexID].add(key, tileID, bit); err != nil {
				return storeio.PageRef{}, err
			}
		}
	}

	budget := storeio.IndexTermLeafPackCutBudget(maxPageSize)
	rootEntries := make([]storeio.PrimaryExactRootEntry, len(indexes))
	var catalogPages []storeio.PageRef
	var builder storeio.IndexTermLeafBuilder
	for indexID := range indexes {
		ordered, err := byIndex[indexID].buildTerms(sink.StoreIdentity())
		if err != nil {
			return storeio.PageRef{}, err
		}
		if len(ordered) == 0 {
			byIndex[indexID] = exactBulkTermCollector{}
			continue
		}
		pack, packErr := newPrimaryExactPackBuilder(
			sink, pageSize, maxPageSize, uint32(indexID),
		)
		if packErr != nil {
			return storeio.PageRef{}, packErr
		}
		err = storeio.CutIndexTermLeaves(
			ordered, budget,
			func(leafTerms []storeio.IndexTermLeafTerm, piece bool) error {
				encoded, encErr := builder.Append(
					nil, sink.StoreIdentity(), leafTerms,
				)
				if encErr != nil {
					return fmt.Errorf(
						"%w: ordered-primary exact index %d: %v",
						ErrPrimaryCutoverUnsupported, indexID, encErr,
					)
				}
				firstTile := leafTerms[0].Postings[0].Posting.TileID
				return pack.AddEncoded(
					encoded, leafTerms[0].Key.Canonical, firstTile, piece,
					storeio.IndexTermLeafRunCut(leafTerms[0].Key.RouteHash),
				)
			},
		)
		if err != nil {
			return storeio.PageRef{}, err
		}
		if err := pack.Finish(); err != nil {
			return storeio.PageRef{}, err
		}
		staged := pack.staged
		catalogRef, pages, err := stagePrimaryExactCatalog(
			sink, pageSize, maxPageSize, staged, catalogPages,
		)
		if err != nil {
			return storeio.PageRef{}, err
		}
		catalogPages = pages
		rootEntries[indexID] = storeio.PrimaryExactRootEntry{
			Catalog: catalogRef, LeafCount: uint32(len(staged)),
		}
		byIndex[indexID] = exactBulkTermCollector{}
	}
	rootPage, err := sink.AllocatePage(storeio.PagePrimaryExactRoot, pageSize, 0)
	if err != nil {
		return storeio.PageRef{}, fmt.Errorf(
			"vibedb: allocate ordered-primary exact root: %w", err,
		)
	}
	if _, err := storeio.EncodePrimaryExactRootPage(
		rootPage.Bytes(), sink.StoreIdentity(), sink.BuildGeneration(),
		rootPage.Ref().LogicalID, rootEntries,
	); err != nil {
		return storeio.PageRef{}, err
	}
	if err := rootPage.Stage(); err != nil {
		return storeio.PageRef{}, err
	}
	return rootPage.Ref(), nil
}

// stagePrimaryExactLeafPage wraps one cutter-emitted canonical leaf in a
// singleton leaf envelope. Production exact indexes stage packs instead;
// this remains for tests and Open of unreleased singleton-leaf images.

// appendPrimaryExactDocumentTerm canonicalizes one document's exact index term.
// For a compound index (c_0, ..., c_{N-1}), it indexes the longest contiguous
// leading scalar prefix (1..N components): full-arity rows emit the exact N-ary
// canonical key (zero space overhead), while documents whose trailing column k
// (k >= 1) is missing or non-scalar emit the truncated k-component canonical
// tuple [ver][c_0]...[c_{k-1}][0x00]. Because orderedkey ascending component tags
// are all >= 0x10 and the tuple terminator is 0x00, truncated prefix keys sort
// strictly inside [PrefixLower(c_0..c_{p-1}), PrefixUpper(c_0..c_{p-1})) for
// every prefix length p <= k and never collide with full-arity keys, making
// arbitrary leftmost-prefix equality and prefix+range scans sound without extra
// index copies. present is false only when column 0 is missing or non-scalar.
func appendPrimaryExactDocumentTerm(
	dst []byte,
	components []storeio.IndexTermComponent,
	exact *store.ExactIndex,
	raw []byte,
) ([]byte, bool, error) {
	n := 0
	for i := 0; i < int(exact.N); i++ {
		value, found, err := exact.Paths[i].GetRawTrusted(raw)
		if err != nil {
			return dst, false, err
		}
		if !found {
			break
		}
		component, ok := primaryExactComponent(value)
		if !ok {
			break
		}
		components[i] = component
		n = i + 1
	}
	if n == 0 {
		return dst, false, nil
	}
	key, ok := storeio.AppendIndexTermKey(dst, components[:n])
	if !ok {
		return dst, false, fmt.Errorf(
			"%w: exact term exceeds ordered-primary bound",
			ErrPrimaryCutoverUnsupported,
		)
	}
	return key, true, nil
}

// primaryExactTermArityAndNull validates a canonical exact term and returns
// its component count and whether any component is NULL. Unique constraints
// only enforce full-arity (count == exact.N) non-NULL tuples; truncated
// leading-prefix terms emitted for missing trailing columns never conflict.
func primaryExactTermArityAndNull(term []byte) (count int, containsNull bool, valid bool) {
	return storeio.IndexTermKeyArity(term)
}

// appendPrimaryExactNeedleTerm canonicalizes a lookup needle from the caller's
// index values, matching the document-side canonicalization exactly.
func appendPrimaryExactNeedleTerm(
	dst []byte,
	components []storeio.IndexTermComponent,
	exact *store.ExactIndex,
	values []vibejson.Index,
) ([]byte, error) {
	if len(values) != int(exact.N) {
		return dst, store.ErrIndexArity
	}
	for i := range values {
		component, ok := primaryExactComponent(values[i].Root().Raw())
		if !ok {
			return dst, store.ErrIndexScalar
		}
		components[i] = component
	}
	key, ok := storeio.AppendIndexTermKey(dst, components[:exact.N])
	if !ok {
		return dst, store.ErrIndexScalar
	}
	return key, nil
}

func primaryExactComponent(raw vibejson.RawValue) (storeio.IndexTermComponent, bool) {
	kind := storeio.IndexTermInvalid
	switch raw.Kind() {
	case document.Null:
		kind = storeio.IndexTermNull
	case document.Bool:
		kind = storeio.IndexTermBool
	case document.Number:
		kind = storeio.IndexTermNumber
	case document.String:
		kind = storeio.IndexTermString
	default:
		return storeio.IndexTermComponent{}, false
	}
	return storeio.IndexTermComponent{
		Kind: kind, Direction: storeio.IndexTermAscending, JSON: raw.Bytes(),
	}, true
}

// primaryExactExtent rounds a byte need up to the smallest power-of-two page
// extent within [pageSize, maxPageSize].
func primaryExactExtent(
	need int, pageSize, maxPageSize uint32,
) (uint32, bool) {
	extent := pageSize
	for uint64(extent) < uint64(need) && extent < maxPageSize {
		extent <<= 1
	}
	return extent, uint64(extent) >= uint64(need) &&
		extent <= maxPageSize && bits.OnesCount32(extent) == 1
}

// TypedTupleSchema returns the compiled VRT1 schema attached to s's table, or nil.
func (s *Snapshot) TypedTupleSchema() *TypedTupleSchema {
	if s == nil || s.collection == nil {
		return nil
	}
	return s.collection.TypedTupleSchema()
}
