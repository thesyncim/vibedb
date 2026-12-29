package durable

import (
	"bytes"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibekit/bytemap"
)

func sortedRouterBuckets(router *storeio.ResidentPrimaryRouter) ([]storeio.BucketID, bool) {
	present := make([]storeio.BucketID, 0, router.Len())
	for rank := 0; rank < router.Len(); rank++ {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			return nil, false
		}
		present = append(present, route.Bucket)
	}
	slices.Sort(present)
	return present, true
}

func carryPrimaryExactLeaves(
	dst, src *primaryExactResident, lookup storeio.IndexTermLeafLiveLookup, copyCatalog bool,
) {
	clear(dst.leaves)
	dst.leaves = dst.leaves[:0]
	dst.catalog = dst.catalog[:0]
	if copyCatalog {
		dst.catalog = append(dst.catalog, src.catalog...)
	}
	for at := range src.leaves {
		carried := src.leaves[at]
		carried.view = carried.view.WithLive(lookup)
		dst.leaves = append(dst.leaves, carried)
	}
}

func bucketIDSliceContains(sorted []storeio.BucketID, id storeio.BucketID) bool {
	_, ok := slices.BinarySearch(sorted, id)
	return ok
}

// The online index build closes under the writer in time proportional to what
// changed since its base was prepared, never to the table or index size, so it
// terminates at any write rate.
//
// The expensive work (the full scan, the unique check and the cut of the new
// index's leaves) runs without the writer against an immutable base epoch E0
// prepared at generation G0. The closing step then, under the writer:
//
//  1. folds pending primary state into real pages (flushPendingForStructural);
//  2. rescans only the buckets whose leaf reference or overlay version moved
//     since their last scan;
//  3. builds E1 from the current epoch's existing indexes (carried by reference)
//     and E0's new-index leaves, both bound to the current live-slot table;
//  4. writes the new index's moved (term, tile) postings into E1's overlay as
//     absolute records, folding E1 whenever its fixed overlay window fills;
//  5. folds the remainder, so the published epoch is a complete base.
//
// Absolute records make the delta idempotent: a pair written twice resolves to
// its newest value, so a fold mid-bucket and a resumed emission are exact. A
// fold re-cuts only the dirty leaf runs, so the step costs O(changed buckets'
// rows + their terms' leaf runs) plus a pointer carry per leaf.

// Test hooks. onlineIndexAfterValidateHook runs without the writer after the
// off-lock unique check; onlineIndexAfterPrepareHook runs without the writer after the
// base epoch is prepared and before the closing step; onlineIndexCloseHook
// reports the closing step's moved buckets, overlay-window folds and buckets
// written across windows.
var (
	onlineIndexAfterValidateHook func()
	onlineIndexAfterPrepareHook  func()
	onlineIndexCloseHook         func(changedBuckets, folds, spanning int)
)

// errOnlineIndexWideBucket reports a stripe wider than the posting geometry;
// b.scratch.splitKey holds its median key.
var errOnlineIndexWideBucket = errors.New("vibedb: online index bucket needs a split")

// onlineIndexBucketChange is one bucket whose rows moved after the bucket's
// previous scan. A zero before is a new bucket; a zero after is a removed one.
type onlineIndexBucketChange struct {
	bucket storeio.BucketID
	before onlineIndexBucket
	after  onlineIndexBucket
}

// reconcileChangedLocked brings b.buckets to the current router under the
// writer and appends every moved bucket to changes. Unchanged buckets cost one
// reference and version comparison each.
func (b *onlineIndexBuild) reconcileChangedLocked(
	c *Table, changes []onlineIndexBucketChange,
) ([]onlineIndexBucketChange, error) {
	if c.closed {
		return changes, ErrClosed
	}
	state := c.state.Load()
	router := c.primaryRouter.Load()
	if router == nil {
		return changes, storeio.ErrSegmentedTabletRouterCorrupt
	}
	entry, retained := len(b.buckets), 0
	for rank := 0; rank < router.Len(); rank++ {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			return changes, storeio.ErrSegmentedTabletRouterCorrupt
		}
		previous, exists := b.buckets[route.Bucket]
		if exists {
			retained++
			if previous.ref == route.Ref &&
				previous.overlayVersion == c.overlay().bucketVersion(
					route.Bucket, state.root.Generation,
				) {
				continue
			}
		}
		next, err := b.scanBucket(c, state, router, route)
		if err == errOnlineIndexWideBucket {
			// Split under the writer and restart over the new vector: only
			// buckets written since their last scan can be wide, so the
			// restarts are bounded by the writes, and none interleave here.
			if err := c.partitionPrimaryLeafForIndex(b.scratch.splitKey); err != nil {
				return changes, err
			}
			return b.reconcileChangedLocked(c, changes)
		}
		if err != nil {
			return changes, err
		}
		b.buckets[route.Bucket], b.order = next, nil
		changes = append(changes, onlineIndexBucketChange{
			bucket: route.Bucket, before: previous, after: next,
		})
	}
	// Every bucket the map held at entry and the router still routes was
	// retained; anything short of that was removed.
	if retained == entry {
		return changes, nil
	}
	b.order = nil
	present, _ := sortedRouterBuckets(router)
	for bucketID, previous := range b.buckets {
		if bucketIDSliceContains(present, bucketID) {
			continue
		}
		delete(b.buckets, bucketID)
		changes = append(changes, onlineIndexBucketChange{
			bucket: bucketID, before: previous,
		})
	}
	return changes, nil
}

// validateUniqueDelta extends a successful validateUnique over the buckets the
// closing step rescanned. Every non-exempt term held at most one row when the
// owners map was built; a term's row count now is its rows in the changed
// buckets plus one when its previous owner is an unchanged bucket.
func (b *onlineIndexBuild) validateUniqueDelta(
	changes []onlineIndexBucketChange,
) error {
	if len(changes) == 0 {
		return nil
	}
	changed := make([]storeio.BucketID, len(changes))
	for i := range changes {
		changed[i] = changes[i].bucket
	}
	slices.Sort(changed)
	type onlineUniqueTermDelta struct {
		rows   int
		holder storeio.BucketID
	}
	var deltas bytemap.Table[onlineUniqueTermDelta]
	for i := range changes {
		after := &changes[i].after
		bucket := changes[i].bucket
		for walk := after.walk(); walk.Next(); {
			if d, ok := deltas.GetPtr(walk.Key()); ok {
				d.rows += walk.Rows()
				d.holder = bucket
			} else {
				deltas.Put(walk.Key(), onlineUniqueTermDelta{rows: walk.Rows(), holder: bucket})
			}
		}
	}
	var deltaErr error
	deltas.Iterate(func(term []byte, d onlineUniqueTermDelta) bool {
		arity, containsNull, valid := primaryExactTermArityAndNull(term)
		if !valid {
			deltaErr = storeio.ErrInvalidWrite
			return false
		}
		if containsNull || arity != int(b.exact.N) {
			return true
		}
		count := d.rows
		if owner, ok := b.owners.get(term); ok {
			if !bucketIDSliceContains(changed, owner) {
				count++
			}
		}
		if count > 1 {
			deltaErr = store.ErrUniqueIndexViolation
			return false
		}
		return true
	})
	if deltaErr != nil {
		return deltaErr
	}
	// The moved buckets' terms now name their owners, so a later delta is
	// checked against the state this one accepted.
	for i := range changes {
		for walk := changes[i].before.walk(); walk.Next(); {
			tb := walk.Key()
			if owner, ok := b.owners.get(tb); ok && owner == changes[i].bucket {
				b.owners.set(tb, onlineUniqueNoOwner)
			}
		}
	}
	deltas.Iterate(func(term []byte, d onlineUniqueTermDelta) bool {
		arity, containsNull, _ := primaryExactTermArityAndNull(term)
		if containsNull || arity != int(b.exact.N) {
			return true
		}
		b.owners.set(term, d.holder)
		return true
	})
	return nil
}

// closeLocked returns the complete epoch to publish with the new index at
// targetID. base is E0, prepared off-lock from the buckets as of their previous
// scan; it is consumed (returned to the pool) on success and on failure.
// The writer must be held and pending primary state already folded.
func (b *onlineIndexBuild) closeLocked(
	c *Table,
	base *primaryExactEpoch,
	candidate normalizedFileStoreOptions,
	targetID uint32,
) (primaryExactPrepared, error) {
	defer c.returnPrimaryExactEpochLocked(base)
	changes, err := b.reconcileChangedLocked(c, nil)
	if err != nil {
		return primaryExactPrepared{}, err
	}
	if b.unique {
		if err := b.validateUniqueDelta(changes); err != nil {
			return primaryExactPrepared{}, err
		}
	}
	current := c.primaryEpoch
	if current != nil && !current.overlayEmpty() {
		return primaryExactPrepared{}, storeio.ErrPrimaryExactIndexCorrupt
	}
	if current != nil {
		// The current epoch's live table is the folded truth; the rescanned
		// buckets must agree with it.
		for i := range changes {
			for quadrant, bits := range changes[i].after.live {
				tileID := uint32(changes[i].bucket)<<2 | uint32(quadrant)
				if word, _ := current.live.lookupWord(tileID); word != bits {
					return primaryExactPrepared{}, storeio.ErrPrimaryExactIndexCorrupt
				}
			}
		}
	}
	// E1 starts from the base's own live table, so every base posting stays
	// admissible. Each moved bucket's liveness and postings then move together
	// in one overlay window, and the folds converge on the current live table.
	epoch := c.takePrimaryExactEpochLocked(len(candidate.indexes))
	epoch.baseGen = 0
	c.installPatchedLiveTable(base.live, epoch, nil)
	lookup := epoch.live.lookup
	for candidateID, index := range candidate.indexes {
		if uint32(candidateID) == targetID {
			carryPrimaryExactLeaves(&epoch.exact[candidateID], &base.exact[targetID], lookup, false)
			continue
		}
		oldID := exactIndexID(c.options.indexes, index)
		if oldID < 0 || current == nil || oldID >= len(current.exact) {
			resident := &epoch.exact[candidateID]
			clear(resident.leaves)
			resident.leaves = resident.leaves[:0]
			resident.catalog = resident.catalog[:0]
			continue
		}
		carryPrimaryExactLeaves(&epoch.exact[candidateID], &current.exact[oldID], lookup, true)
	}

	emit := onlineIndexDeltaEmitter{
		c: c, indexID: targetID,
		generation: c.state.Load().root.Generation,
	}
	byIndex := make([]exactBucketIndexContribution, 2*(int(targetID)+1))
	beforeByIndex, afterByIndex := byIndex[:targetID+1], byIndex[targetID+1:]
	for i := range changes {
		change := &changes[i]
		change.before.fillContribution(&beforeByIndex[targetID])
		change.after.fillContribution(&afterByIndex[targetID])
		cost := countExactContributionDiff(
			change.before.live, change.after.live, beforeByIndex, afterByIndex,
		)
		if !cost.fitsExactWindowRoom(epoch.windowRoom()) {
			// A bucket holds at most 256 rows and each row contributes at
			// most one term per index, so one bucket's records and entries
			// always fit a drained window; only its interned term bytes (up
			// to 512 terms of IndexTermMaxKeyBytes) can exceed one.
			if !cost.fitsDrainedExactWindow(epoch) {
				if epoch, err = emit.bucketSpanning(epoch, change); err != nil {
					c.returnPrimaryExactEpochLocked(epoch)
					return primaryExactPrepared{}, err
				}
				continue
			}
			if epoch, err = emit.fold(epoch); err != nil {
				c.returnPrimaryExactEpochLocked(epoch)
				return primaryExactPrepared{}, err
			}
		}
		if !emit.bucket(epoch, change) {
			c.returnPrimaryExactEpochLocked(epoch)
			return primaryExactPrepared{}, storeio.ErrPrimaryExactIndexCorrupt
		}
	}
	if epoch.termRecordN != 0 || epoch.tileRecordN != 0 {
		if epoch, err = emit.fold(epoch); err != nil {
			c.returnPrimaryExactEpochLocked(epoch)
			return primaryExactPrepared{}, err
		}
	}
	if onlineIndexCloseHook != nil {
		onlineIndexCloseHook(len(changes), emit.folds, emit.spanning)
	}
	return primaryExactPrepared{active: true, epoch: epoch}, nil
}

// onlineIndexDeltaEmitter writes absolute postings of one index into a private
// epoch's overlay. The epoch is never visible to readers, so records link
// directly into their chains.
type onlineIndexDeltaEmitter struct {
	c          *Table
	indexID    uint32
	generation uint64
	folds      int
	spanning   int
	// cursor counts the postings of a spanning bucket already written.
	cursor int
}

// bucket writes one moved bucket's absolute postings and live words into
// epoch's overlay. The caller has checked that they fit the window, so a
// bucket never straddles a fold.
func (e *onlineIndexDeltaEmitter) bucket(
	epoch *primaryExactEpoch, change *onlineIndexBucketChange,
) bool {
	if !e.terms(epoch, change, false) {
		return false
	}
	for quadrant := uint32(0); quadrant < 4; quadrant++ {
		if change.before.live[quadrant] != change.after.live[quadrant] &&
			!e.tile(epoch, change.bucket, quadrant, change.after.live[quadrant]) {
			return false
		}
	}
	return true
}

// bucketSpanning writes a bucket whose interned terms exceed one overlay
// window. Every intermediate fold must admit every posting, so liveness moves
// in two steps: first to the union of the old and new live words, which admits
// both the stale and the new postings; then, once every posting is written
// across as many windows as it needs, to the new words.
func (e *onlineIndexDeltaEmitter) bucketSpanning(
	epoch *primaryExactEpoch, change *onlineIndexBucketChange,
) (*primaryExactEpoch, error) {
	e.spanning++
	var err error
	if epoch, err = e.liveWords(epoch, change, true); err != nil {
		return epoch, err
	}
	e.cursor = 0
	for !e.terms(epoch, change, true) {
		if epoch, err = e.foldOnce(epoch); err != nil {
			return epoch, err
		}
	}
	return e.liveWords(epoch, change, false)
}

// liveWords moves the bucket's changed tiles to before|after (union) or from
// there to after.
func (e *onlineIndexDeltaEmitter) liveWords(
	epoch *primaryExactEpoch, change *onlineIndexBucketChange, union bool,
) (*primaryExactEpoch, error) {
	var err error
	for quadrant := uint32(0); quadrant < 4; quadrant++ {
		before, after := change.before.live[quadrant], change.after.live[quadrant]
		word, previous := before|after, before
		if !union {
			word, previous = after, before|after
		}
		if before == after || word == previous {
			continue
		}
		for !e.tile(epoch, change.bucket, quadrant, word) {
			if epoch, err = e.foldOnce(epoch); err != nil {
				return epoch, err
			}
		}
	}
	return epoch, nil
}

// foldOnce folds a window that refused a record; a drained window that still
// refuses one is corrupt.
func (e *onlineIndexDeltaEmitter) foldOnce(
	epoch *primaryExactEpoch,
) (*primaryExactEpoch, error) {
	if epoch.termEntryN == 0 && epoch.tileEntryN == 0 {
		return epoch, storeio.ErrPrimaryExactIndexCorrupt
	}
	return e.fold(epoch)
}

// terms writes the bucket's moved (term, tile) postings. With resume set it
// skips the first e.cursor postings and advances e.cursor, so a refused
// posting is retried after a fold without rewriting those already folded.
// records progress in e.cursor, so a refused record is retried after a fold
// without rewriting the ones already folded.
func (e *onlineIndexDeltaEmitter) terms(
	epoch *primaryExactEpoch, change *onlineIndexBucketChange, resume bool,
) bool {
	at := 0
	old, fresh := change.before.walk(), change.after.walk()
	hasOld, hasFresh := old.Next(), fresh.Next()
	for hasOld || hasFresh {
		var before, after [4]uint64
		var termBytes []byte
		order := 0
		if !hasOld {
			order = 1
		} else if !hasFresh {
			order = -1
		} else {
			order = bytes.Compare(old.Key(), fresh.Key())
		}
		if order <= 0 {
			termBytes, before = old.Key(), old.Masks()
			hasOld = old.Next()
		}
		if order >= 0 {
			termBytes, after = fresh.Key(), fresh.Masks()
			hasFresh = fresh.Next()
		}
		chainHash := primaryExactTermChainHash(
			storeio.IndexTermRouteHash(e.c.storeID, termBytes), e.indexID,
		)
		for quadrant := uint32(0); quadrant < 4; quadrant++ {
			if before[quadrant] == after[quadrant] {
				continue
			}
			at++
			if resume && at <= e.cursor {
				continue
			}
			entryIdx, ok := epoch.reserveTermEntry(chainHash, e.indexID, termBytes)
			if !ok {
				return false
			}
			postingID, ok := epoch.reservePosting(entryIdx, uint32(change.bucket)<<2|quadrant)
			if !ok {
				return false
			}
			recIdx, ok := epoch.allocTermRecord()
			if !ok {
				return false
			}
			posting := epoch.postings.at(postingID)
			*epoch.termRecords.at(recIdx) = primaryExactTermRecord{
				next: posting.head.Load(), gen: e.generation, bits: after[quadrant],
			}
			posting.head.Store(recIdx)
			epoch.termRecordCount.Add(1)
			if resume {
				e.cursor = at
			}
		}
	}
	return true
}

func (e *onlineIndexDeltaEmitter) tile(
	epoch *primaryExactEpoch, bucket storeio.BucketID, quadrant uint32, live uint64,
) bool {
	tileID := uint32(bucket)<<2 | quadrant
	entryIdx, ok := epoch.reserveTileEntry(tileID)
	if !ok {
		return false
	}
	recIdx, ok := epoch.allocTileRecord()
	if !ok {
		return false
	}
	entry := epoch.tileEntries.at(entryIdx)
	*epoch.tileRecords.at(recIdx) = primaryExactTileRecord{
		next: entry.head.Load(), gen: e.generation, live: live,
	}
	entry.head.Store(recIdx)
	epoch.tileRecordCount.Add(1)
	return true
}

// fold replaces epoch by its fold at the emitter's generation and returns the
// source epoch to the pool. On failure the source epoch is returned unchanged.
func (e *onlineIndexDeltaEmitter) fold(
	epoch *primaryExactEpoch,
) (*primaryExactEpoch, error) {
	folded, err := e.c.prepareDirtyPrimaryExactFoldOf(
		epoch, e.generation, 0, nil,
	)
	if err != nil {
		return epoch, err
	}
	e.folds++
	// The fold copies carried leaves by value and re-encodes the dirty runs
	// into fresh buffers; no reader ever saw the source epoch.
	e.c.returnPrimaryExactEpochLocked(epoch)
	return folded.epoch, nil
}

func (b *onlineIndexBuild) recordDuplicate(term string) {
	b.uniqueDuplicate = term
	b.uniqueDuplicateRows = b.uniqueDuplicateRows[:0]
	for bucketID := range b.buckets {
		bucket := b.buckets[bucketID]
		if rows := bucket.termRows(term); rows != 0 {
			b.uniqueDuplicateRows = append(b.uniqueDuplicateRows, onlineIndexBucketCount{
				bucket: bucketID, rows: rows,
			})
		}
	}
}

// duplicateCurrent reports whether the duplicate a failed validateUnique
// recorded still holds after changes, counting the unchanged holders as
// recorded and the moved buckets as rescanned.
func (b *onlineIndexBuild) duplicateCurrent(
	changes []onlineIndexBucketChange,
) bool {
	rows := 0
	for _, holder := range b.uniqueDuplicateRows {
		moved := false
		for i := range changes {
			if changes[i].bucket == holder.bucket {
				moved = true
				break
			}
		}
		if !moved {
			rows += holder.rows
		}
	}
	for i := range changes {
		rows += changes[i].after.termRows(b.uniqueDuplicate)
	}
	return rows > 1
}
