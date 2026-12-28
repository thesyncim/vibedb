package durable

import (
	"slices"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/scratchlease"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// structuralBucketContribution is one leaf's exact-index contribution captured
// while a structural transaction re-encodes it: the bucket's new live tile masks
// and, per physical index, its new canonical term -> tile -> bits.
type structuralBucketContribution struct {
	live    [4]uint64
	byIndex []exactBucketIndexContribution
}

// A common split reads one source and builds two leaves. Retain at most
// three index workspaces in total, regardless of split fanout or schema size.
// Only the writer uses these buffers. Term bytes may outlive the fold.
type structuralPostingScratch struct {
	row  []byte
	free [3][]exactBucketIndexContribution
	used int
}

func (w *structuralPostingScratch) take(n int) []exactBucketIndexContribution {
	if w != nil && w.used > 0 {
		i := w.used - 1
		if len(w.free[i]) == n {
			out := w.free[i]
			w.free[i] = nil
			w.used--
			return out
		}
		// An index was added or dropped.
		clear(w.free[:])
		w.used = 0
	}
	return make([]exactBucketIndexContribution, n)
}

func (w *structuralPostingScratch) recycle(buckets map[storeio.BucketID]*structuralBucketContribution) {
	for _, b := range buckets {
		if !w.put(b.byIndex) {
			break
		}
	}
}

// put keeps byIndex for the next take, or reports that it holds enough.
// Allow at least one workspace for any schema size and up to 24 total
// index workspaces (e.g. 3 splits x 8 indexes) so multi-index leaf
// derivation and splits stay allocation-free when warm.
func (w *structuralPostingScratch) put(byIndex []exactBucketIndexContribution) bool {
	if len(byIndex) == 0 || w.used >= len(w.free) {
		return false
	}
	if w.used > 0 && (w.used+1)*len(byIndex) > 24 {
		return false
	}
	for i := range byIndex {
		byIndex[i].reset()
	}
	w.free[w.used] = byIndex
	w.used++
	return true
}

func (c *Table) resetStructuralExactLocked() {
	if w := c.structuralScratch; w != nil {
		w.recycle(c.structuralExactOld)
		w.recycle(c.structuralExactReencoded)
	}
	if len(c.structuralExactReencoded) <= 64 {
		clear(c.structuralExactReencoded)
	} else {
		c.structuralExactReencoded = nil
	}
	c.structuralExactRemoved = c.structuralExactRemoved[:0]
	if len(c.structuralExactOld) <= 64 {
		clear(c.structuralExactOld)
	} else {
		c.structuralExactOld = nil
	}
	c.structuralExactOldReady = false
}

func (c *Table) captureStructuralContribution(
	dst *map[storeio.BucketID]*structuralBucketContribution,
	bucket storeio.BucketID, page []byte, bounds storeio.CommonPrimaryLeafBounds,
	rows []storeio.CommonPrimaryLeafRecord,
) error {
	if !c.primaryExactActive() {
		return nil
	}
	if c.structuralScratch == nil {
		c.structuralScratch = new(structuralPostingScratch)
	}
	live, byIndex, err := c.derivePublishedContribution(page, bucket, bounds, rows, c.structuralScratch)
	if err != nil {
		return err
	}
	if *dst == nil {
		*dst = make(map[storeio.BucketID]*structuralBucketContribution)
	}
	(*dst)[bucket] = &structuralBucketContribution{live: live, byIndex: byIndex}
	return nil
}

// captureStructuralOldLocked records one affected bucket's pre-transaction
// exact-index contribution from its published leaf image, so the structural
// commit can diff old against new instead of re-resolving the index. The
// image must be the bucket's whole published state: stagers capture from the
// routing or enumeration lease they already hold, after the row overlay has
// been folded into it. A pending overlay row has published exact records at
// its overlay slot that the image does not contain, so a diff taken across an
// unfolded overlay would leave those records in place; batch topology
// therefore never absorbs the overlay of an exact-indexed table.
func (c *Table) captureStructuralOldLocked(
	bucket storeio.BucketID, leafPage []byte,
	bounds storeio.CommonPrimaryLeafBounds,
) error {
	return c.captureStructuralContribution(&c.structuralExactOld, bucket, leafPage, bounds, nil)
}

// accumulateStructuralLeafLocked records one re-encoded leaf's exact-index
// contribution so prepareStructuralExactLocked can rebuild the affected postings
// atomically with the tablet. leafPage is the freshly encoded leaf image.
func (c *Table) accumulateStructuralLeafLocked(
	bucket storeio.BucketID, leafPage []byte,
	bounds storeio.CommonPrimaryLeafBounds,
) error {
	return c.captureStructuralContribution(&c.structuralExactReencoded, bucket, leafPage, bounds, nil)
}

// recordStructuralRemovedBucketLocked marks a bucket removed by a structural
// transaction (a merged-away or emptied leaf), so its postings are dropped.
func (c *Table) recordStructuralRemovedBucketLocked(
	bucket storeio.BucketID,
) {
	c.structuralExactRemoved = append(c.structuralExactRemoved, bucket)
}

// A structural fold over a clean base has no published overlay to
// consult. Stage its differences privately instead of allocating a full
// write window on the epoch that is about to retire. The common two-leaf
// split fits here. Larger diffs keep the ordinary admission path.
type structuralExactSlabs struct {
	termTable   [1024]atomic.Uint32
	tileTable   [32]atomic.Uint32
	termEntries [512]primaryExactTermEntry
	postings    [512]primaryExactPosting
	tileEntries [16]primaryExactTileEntry
	termRecords [512]primaryExactTermRecord
	tileRecords [16]primaryExactTileRecord
	towers      [512]atomic.Uint32
	terms       [primaryExactInitialTermBytes]byte
}

var structuralEpochs scratchlease.Pool[primaryExactEpoch]

func (base *primaryExactEpoch) structuralEpoch(cost exactDiffCost) *primaryExactEpoch {
	if base.overlayAllocated() || !base.overlayEmpty() {
		return nil
	}
	var size *structuralExactSlabs
	if !cost.fitsExactWindowRoom(exactDiffCost{
		terms: len(size.termEntries), tiles: len(size.tileEntries),
		termRecords: len(size.termRecords), tileRecords: len(size.tileRecords), termBytes: len(size.terms),
	}) {
		return nil
	}
	e := structuralEpochs.Get()
	if e == nil {
		slab := new(structuralExactSlabs)
		e = &primaryExactEpoch{
			termEntries:  exactChunks[primaryExactTermEntry]{first: slab.termEntries[:], limit: len(slab.termEntries)},
			postings:     exactChunks[primaryExactPosting]{first: slab.postings[:], limit: len(slab.postings)},
			tileEntries:  exactChunks[primaryExactTileEntry]{first: slab.tileEntries[:], limit: len(slab.tileEntries)},
			termRecords:  exactChunks[primaryExactTermRecord]{first: slab.termRecords[:], limit: len(slab.termRecords)},
			tileRecords:  exactChunks[primaryExactTileRecord]{first: slab.tileRecords[:], limit: len(slab.tileRecords)},
			towers:       exactChunks[atomic.Uint32]{first: slab.towers[:], limit: len(slab.towers)},
			initialTerms: slab.terms[:],
		}
		e.termTable.init(slab.termTable[:])
		e.tileTable.init(slab.tileTable[:])
		e.termBytes.Store(&e.initialTerms)
		e.hydrated.Store(true)
	}
	e.exact, e.live, e.baseGen = base.exact, base.live, base.baseGen
	e.order = slices.Grow(e.order[:0], len(e.exact))[:len(e.exact)]
	return e
}

func (e *primaryExactEpoch) releaseStructural() {
	// Detach borrowed immutable leaves before reset clears owned slices.
	e.exact = nil
	e.reset()
	structuralEpochs.Put(e)
}

// prepareStructuralExactDirtyLocked folds a structural transaction whose
// stager captured every affected bucket's old contribution: it publishes
// absolute overlay records for the old→new diff of every affected bucket and
// folds them with the checkpoint dirty fold, which re-encodes only the dirty
// term runs and carries every other leaf forward by reference. Staging then
// persists only the re-encoded leaves, so a split costs O(affected rows),
// never O(index).
//
// ok=false asks the caller to keep the full structural rebuild: the diff does
// not fit the current overlay window (no checkpoint can run mid-transaction).
// Every record is absolute and non-rebased, so the resolved index is identical
// to the rebuild output and the fold stays escalation-free.
func (c *Table) prepareStructuralExactDirtyLocked(
	generation uint64,
) (prepared primaryExactPrepared, ok bool, err error) {
	epoch := c.primaryEpoch
	var buckets [8]storeio.BucketID
	affected := slices.Grow(buckets[:0], len(c.structuralExactReencoded)+len(c.structuralExactRemoved))
	for bucket := range c.structuralExactReencoded {
		affected = append(affected, bucket)
	}
	for _, bucket := range c.structuralExactRemoved {
		if _, ok := c.structuralExactReencoded[bucket]; !ok {
			affected = append(affected, bucket)
		}
	}
	slices.Sort(affected)
	var cost exactDiffCost
	for _, bucket := range affected {
		var oldLive [4]uint64
		var oldByIndex []exactBucketIndexContribution
		if old := c.structuralExactOld[bucket]; old != nil {
			oldLive, oldByIndex = old.live, old.byIndex
		} else if _, reencoded := c.structuralExactReencoded[bucket]; reencoded {
			// A re-encoded bucket without a captured old is a fresh tile
			// set with no base state to retract: diff against empty.
		} else {
			// A removed bucket without a captured old may still hold
			// postings the diff cannot see: keep the full rebuild.
			return primaryExactPrepared{}, false, nil
		}
		var newLive [4]uint64
		var newByIndex []exactBucketIndexContribution
		if new := c.structuralExactReencoded[bucket]; new != nil {
			newLive, newByIndex = new.live, new.byIndex
		}
		cost.add(countExactContributionDiff(
			oldLive, newLive, oldByIndex, newByIndex,
		))
	}
	// A tail partition can leave the entire old key set in the source
	// bucket with identical slots. The existing root and immutable epoch
	// already describe that cut. A pending overlay still needs folding.
	if cost == (exactDiffCost{}) && epoch.overlayEmpty() && c.state.Load().root.ExactIndexRoot != (storeio.PageRef{}) {
		return primaryExactPrepared{}, true, nil
	}
	prepared = primaryExactPrepared{
		active:         true,
		gen:            generation,
		termLinks:      c.exactTermLinkScratch[:0],
		tileLinks:      c.exactTileLinkScratch[:0],
		termRecordMark: epoch.termRecordN,
		tileRecordMark: epoch.tileRecordN,
	}
	if !cost.fitsExactWindowRoom(epoch.windowRoom()) {
		return primaryExactPrepared{}, false, nil
	}
	if scratch := epoch.structuralEpoch(cost); scratch != nil {
		defer scratch.releaseStructural()
		epoch = scratch
	}
	for _, bucket := range affected {
		var oldLive [4]uint64
		var oldByIndex []exactBucketIndexContribution
		if old := c.structuralExactOld[bucket]; old != nil {
			oldLive, oldByIndex = old.live, old.byIndex
		}
		var newLive [4]uint64
		var newByIndex []exactBucketIndexContribution
		if new := c.structuralExactReencoded[bucket]; new != nil {
			newLive, newByIndex = new.live, new.byIndex
		}
		if !c.emitExactContributionDiff(
			epoch, &prepared, oldLive, oldByIndex,
			newLive, newByIndex, bucket, generation,
		) {
			c.unwindPrimaryExactPrepared(&prepared)
			return primaryExactPrepared{}, false, nil
		}
	}
	folded, err := c.prepareDirtyPrimaryExactFoldOf(
		epoch, generation, generation, &prepared,
	)
	if err != nil {
		c.unwindPrimaryExactPrepared(&prepared)
		return primaryExactPrepared{}, false, err
	}
	return folded, true, nil
}

// prepareStructuralExactLocked folds the structural accumulators into a
// fresh epoch. When the stager captured every affected bucket's old
// contribution it publishes overlay diff records and folds them with the
// bounded dirty fold; otherwise it drops the tiles of every re-encoded or
// removed bucket, resolves every untouched tile through the read rule, and
// merges the re-encoded contributions, so it is correct whether a tablet
// rebuild reassigned slots, added a leaf, or removed one. Structural
// transactions fold first (flushPendingForStructural checkpoints the deferred
// lanes), so the overlay it resolves is empty in practice. Returns
// active=false for a table without exact indexes.
func (c *Table) prepareStructuralExactLocked(
	generation uint64,
) (primaryExactPrepared, error) {
	if !c.primaryExactActive() {
		return primaryExactPrepared{}, nil
	}
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		return primaryExactPrepared{}, err
	}
	if c.structuralExactOldReady {
		if prepared, ok, err := c.prepareStructuralExactDirtyLocked(
			generation,
		); err != nil {
			return primaryExactPrepared{}, err
		} else if ok {
			return prepared, nil
		}
		// Too large for the overlay window: splice the captured diff
		// straight into the fold.
		if prepared, ok, err := c.prepareStructuralExactStreamLocked(
			generation,
		); err != nil {
			return primaryExactPrepared{}, err
		} else if ok {
			return prepared, nil
		}
	}
	c.primaryExactStructuralRebuilds.Add(1)
	if len(c.structuralExactReencoded)+len(c.structuralExactRemoved) <= 16 {
		var affectedBuf [16]storeio.BucketID
		n := 0
		for bucket := range c.structuralExactReencoded {
			affectedBuf[n] = bucket
			n++
		}
		for _, bucket := range c.structuralExactRemoved {
			affectedBuf[n] = bucket
			n++
		}
		affected := affectedBuf[:n]
		return c.prepareFoldedPrimaryExact(
			^uint64(0), generation,
			func(b storeio.BucketID) bool {
				for _, cand := range affected {
					if cand == b {
						return true
					}
				}
				return false
			},
			nil,
			c.structuralExactReencoded,
			nil,
		)
	}
	affected := make([]storeio.BucketID, 0, len(c.structuralExactReencoded)+len(c.structuralExactRemoved))
	for bucket := range c.structuralExactReencoded {
		affected = append(affected, bucket)
	}
	affected = append(affected, c.structuralExactRemoved...)
	slices.Sort(affected)
	affected = slices.Compact(affected)
	return c.prepareFoldedPrimaryExact(
		^uint64(0), generation,
		func(b storeio.BucketID) bool {
			_, ok := slices.BinarySearch(affected, b)
			return ok
		},
		nil,
		c.structuralExactReencoded,
		nil,
	)
}

// lowExactSink selects low-offset placement for rewritten exact pages.
// Primary leaf relocation cannot move an index page pinning the file tail.
// The embedded transaction still owns every allocation and retirement.
type lowExactSink struct{ *storeio.WriteTransaction }

func (s lowExactSink) Allocate(kind storeio.PageKind, length uint32, logicalID uint64) (storeio.TransactionPage, error) {
	return s.AllocateLow(kind, length, logicalID)
}

// stagePrimaryExactPagesLocked persists the exact indexes inside tx and
// returns the new PagePrimaryExactRoot ref: it writes packs for consecutive
// dirty leaves (carried leaves keep the pack their ref names — the O(dirty
// leaves) half of the fold), rebuilds each index's ordered catalog and root
// (both small), and retires exactly the superseded pages: the old root, the
// old catalog pages, and unique packs that no live member still names. It
// stages nothing and returns a zero ref for a table without exact indexes.
//
// exact is the resident term-leaf set to persist: a freshly folded epoch's
// base for a per-mutation transaction, structural transaction, or dirty
// checkpoint, or the current epoch's base for a quiet checkpoint (whose
// leaves all carry refs, so only root+catalog pages are written). Encoded
// bytes are already canonical; this only wraps dirty leaves in packs.
// Fresh page refs are recorded on the staged leaves, so the epoch installed
// at publish carries the durable identity of every leaf.
type pageRefSeenSlot struct {
	ref   storeio.PageRef
	epoch uint32
}

type pageRefSeenSet struct {
	slots []pageRefSeenSlot
	epoch uint32
	count int
}

func hashPageRef(ref storeio.PageRef) uint64 {
	h := ref.Offset ^ (ref.LogicalID * 0x9e3779b97f4a7c15) ^ (ref.Generation * 0xbf58476d1ce4e5b9)
	h ^= uint64(ref.Length)<<16 | uint64(ref.Kind)
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

func (s *pageRefSeenSet) reset() {
	s.count = 0
	s.epoch++
	if s.epoch == 0 {
		clear(s.slots)
		s.epoch = 1
	}
}

func (s *pageRefSeenSet) grow(nextCap int) {
	old := s.slots
	oldEpoch := s.epoch
	slots := make([]pageRefSeenSlot, nextCap)
	mask := uint64(nextCap - 1)
	for i := range old {
		if old[i].epoch != oldEpoch {
			continue
		}
		for pos := hashPageRef(old[i].ref) & mask; ; pos = (pos + 1) & mask {
			if slots[pos].epoch != oldEpoch {
				slots[pos] = old[i]
				break
			}
		}
	}
	s.slots = slots
}

// add inserts ref and reports whether ref was already present.
func (s *pageRefSeenSet) add(ref storeio.PageRef) bool {
	if len(s.slots) == 0 {
		s.epoch = 1
		s.slots = make([]pageRefSeenSlot, 32)
	}
	mask := uint64(len(s.slots) - 1)
	for pos := hashPageRef(ref) & mask; ; pos = (pos + 1) & mask {
		slot := &s.slots[pos]
		if slot.epoch != s.epoch {
			if (s.count+1)*2 > len(s.slots) {
				s.grow(len(s.slots) * 2)
				return s.add(ref)
			}
			*slot = pageRefSeenSlot{ref: ref, epoch: s.epoch}
			s.count++
			return false
		}
		if slot.ref == ref {
			return true
		}
	}
}

type exactStageScratch struct {
	live   map[storeio.PageRef]int
	seen   pageRefSeenSet
	staged []primaryExactStagedLeaf
}

var exactStageScratchPool scratchlease.Pool[exactStageScratch]

func getExactStageScratch() *exactStageScratch {
	if ws := exactStageScratchPool.Get(); ws != nil {
		return ws
	}
	return &exactStageScratch{
		live:   make(map[storeio.PageRef]int),
		staged: make([]primaryExactStagedLeaf, 0, 96),
	}
}

func (ws *exactStageScratch) release() {
	clear(ws.live)
	ws.seen.reset()
	clear(ws.staged)
	ws.staged = ws.staged[:0]
	exactStageScratchPool.Put(ws)
}

func (c *Table) stagePrimaryExactPagesLocked(
	tx *storeio.WriteTransaction,
	state *fileStoreState,
	generation uint64,
	exact []primaryExactResident,
) (storeio.PageRef, error) {
	if len(exact) == 0 {
		return storeio.PageRef{}, nil
	}
	pageSize := uint32(c.options.PageSize)
	maxPageSize := uint32(c.options.MaxPageSize)

	for i := range exact {
		extendExactTail(exact[i].leaves, maxPageSize)
	}

	ws := getExactStageScratch()
	defer ws.release()

	// Retire superseded packs against the currently installed epoch (the
	// fold's input). A pack survives while any staged leaf still names it;
	// dirty leaves still carry a zero ref, so they do not keep a pack alive.
	if state.root.ExactIndexRoot != (storeio.PageRef{}) {
		old := c.primaryEpoch.exact
		for indexID := range old {
			clear(ws.live)
			if indexID < len(exact) {
				retainExactPacks(exact[indexID].leaves, ws.live)
			}
			ws.seen.reset()
			for at := range old[indexID].leaves {
				ref := old[indexID].leaves[at].ref
				if ref == (storeio.PageRef{}) {
					continue
				}
				if _, kept := ws.live[ref]; kept {
					continue
				}
				if ws.seen.add(ref) {
					continue
				}
				if err := c.appendPrimaryRetirement(state, ref); err != nil {
					return storeio.PageRef{}, err
				}
			}
			for _, ref := range old[indexID].catalog {
				if err := c.appendPrimaryRetirement(state, ref); err != nil {
					return storeio.PageRef{}, err
				}
			}
		}
		for _, ref := range c.primaryEpoch.superseded {
			if err := c.appendPrimaryRetirement(state, ref); err != nil {
				return storeio.PageRef{}, err
			}
		}
		if err := c.appendPrimaryRetirement(
			state, state.root.ExactIndexRoot,
		); err != nil {
			return storeio.PageRef{}, err
		}
	}

	// Match the allocator's bounded best-fit search. Do not scan a large
	// free list or change placement for capacity-sealed stores.
	var sink exactTransactionSink = tx
	if c.options.PhysicalCapacityBytes == 0 && state.fileEnd >= tailReclaimMinFileBytes && len(c.reusable) <= 64 &&
		tailRelocateThresholdMet(c.totalReusableBytesLocked(), state.fileEnd) {
		sink = lowExactSink{tx}
	}
	var localRoots [8]storeio.PrimaryExactRootEntry
	rootEntries := localRoots[:0]
	if len(exact) > cap(rootEntries) {
		rootEntries = make([]storeio.PrimaryExactRootEntry, len(exact))
	}
	rootEntries = rootEntries[:len(exact)]
	stagedScratch := ws.staged[:0]
	for indexID := range exact {
		resident := &exact[indexID]
		if !resident.present() {
			resident.catalog = resident.catalog[:0]
			continue
		}
		staged, err := stagePackedExactLeaves(
			sink, pageSize, maxPageSize, uint32(indexID),
			resident.leaves, stagedScratch[:0], &c.exactPackEncoder,
			&c.exactPackWire,
		)
		if err != nil {
			return storeio.PageRef{}, err
		}
		stagedScratch = staged[:0]
		ws.staged = stagedScratch
		catalogRef, pages, err := stagePrimaryExactCatalog(
			sink, pageSize, maxPageSize, staged, resident.catalog[:0],
		)
		if err != nil {
			return storeio.PageRef{}, err
		}
		resident.catalog = pages
		rootEntries[indexID] = storeio.PrimaryExactRootEntry{
			Catalog: catalogRef, LeafCount: uint32(len(staged)),
		}
	}
	rootPage, err := sink.Allocate(storeio.PagePrimaryExactRoot, pageSize, 0)
	if err != nil {
		return storeio.PageRef{}, err
	}
	if _, err := storeio.EncodePrimaryExactRootPage(
		rootPage.Bytes(), c.storeID, generation, rootPage.Ref().LogicalID,
		rootEntries,
	); err != nil {
		return storeio.PageRef{}, err
	}
	if err := rootPage.Stage(); err != nil {
		return storeio.PageRef{}, err
	}
	return rootPage.Ref(), nil
}

// clonePrimaryExactResidentsForStaging makes a metadata-private copy of an
// installed epoch's fold base. Encoded bytes, admitted views, and first keys
// remain immutable and may be shared; leaf refs and catalog slices must not be
// shared because staging replaces them before publication can still fail.
func clonePrimaryExactResidentsForStaging(
	dst, src []primaryExactResident,
) []primaryExactResident {
	out := slices.Grow(dst[:0], len(src))[:len(src)]
	for indexID := range src {
		resident := &out[indexID]
		resident.leaves = append(resident.leaves[:0], src[indexID].leaves...)
		resident.catalog = append(resident.catalog[:0], src[indexID].catalog...)
	}
	return out
}

// Keep the small checkpoint workspace, but never pin borrowed images, live
// lookup closures or an unbounded copy of a large resident routing table.
func (c *Table) releaseQuietExactScratch(work []primaryExactResident) {
	for i := range work {
		if cap(work[i].leaves) > 16 {
			work[i] = primaryExactResident{}
			continue
		}
		clear(work[i].leaves)
		work[i].leaves = work[i].leaves[:0]
		work[i].catalog = work[i].catalog[:0]
	}
	c.quietExactScratch = work[:0]
}

// installPrimaryExactDurableMetadata copies page identities from a successfully
// published staging copy into the installed epoch. Readers use only the
// immutable encoded/view routing fields, so this writer-gated update changes no
// query-visible state.
func installPrimaryExactDurableMetadata(
	dst, src []primaryExactResident,
) {
	if len(dst) != len(src) {
		return
	}
	for indexID := range src {
		if len(dst[indexID].leaves) != len(src[indexID].leaves) {
			return
		}
		for leafAt := range src[indexID].leaves {
			dst[indexID].leaves[leafAt].ref =
				src[indexID].leaves[leafAt].ref
			dst[indexID].leaves[leafAt].member =
				src[indexID].leaves[leafAt].member
		}
		dst[indexID].catalog = append(
			dst[indexID].catalog[:0], src[indexID].catalog...,
		)
	}
}
