package durable

import (
	"bytes"

	"github.com/thesyncim/vibedb/internal/storeio"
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

// TypedTupleSchema returns the compiled VRT1 schema attached to s's table, or nil.
func (s *Snapshot) TypedTupleSchema() *TypedTupleSchema {
	if s == nil || s.collection == nil {
		return nil
	}
	return s.collection.TypedTupleSchema()
}
