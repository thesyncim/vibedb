package durable

import (
	"errors"
	"sync"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tin"
)

// buildTinSnapshotIncremental derives snap's tin build from base by diffing
// immutable primary leaf PageRefs on snap.primaryRouter. Only leaves whose
// PageRef changed (or buckets added/removed) are read and re-indexed. A
// disk-backed base (a sidecar reader or a layered build) derives a layered
// build: postings stay on disk, every row of a changed leaf is tombstoned
// in the base and re-added to the delta under its ordinal, and nothing
// hydrates. A heap base shares its untouched sealed posting lists through
// tin.Index.Clone.
//
// Soundness: router.Generation() must equal snap.Generation() both before
// collecting routes and after reading every changed leaf. Any concurrent
// router advance, overflow value, leaf read error, bulk change (>50% leaves),
// or ordinal bloat declines cleanly with (nil, false, nil) so the caller
// falls back to a full rooted RangeRaw scan; a layered delta past
// tinLayeredDeclineRows declines with errTinLayeredTooLarge, which the
// caller records against base (deriveTinBuildLocked).
func buildTinSnapshotIncremental(
	snap *Snapshot,
	base *tinSnapshotBuild,
	paths []tinDefSpec,
) (*tinSnapshotBuild, bool, error) {
	if snap == nil || snap.state == nil || base == nil ||
		base.leafRefs == nil || base.slots == nil || len(paths) == 0 {
		return nil, false, nil
	}
	// Periodically compact the ordinal table if churn left >50% dead slots.
	if base.numOrdinals() > 2*base.liveRows+1024 {
		return nil, false, nil
	}
	diff, ok := diffTinLeaves(snap, base)
	if !ok {
		return nil, false, nil
	}
	defer releaseTinNewKeySet(diff.newKeySet)
	generation := snap.Generation()
	if len(diff.changedRoutes) == 0 && len(diff.removedBuckets) == 0 {
		// No leaf changed across this generation boundary: share the immutable
		// base data under the new generation stamp, but give the new build its
		// own pathSlots slice so concurrent lazy ensureIndex calls on base and the
		// derived build never race on a shared slice under separate mutexes.
		base.materializeMu.Lock()
		slotsCopy := make([]tinPathSlot, len(base.pathSlots))
		copy(slotsCopy, base.pathSlots)
		idxCount := base.indexCount
		base.materializeMu.Unlock()
		file, ok := shareTinBase(base)
		if !ok {
			return nil, false, nil
		}
		return sealTinBuild(&tinSnapshotBuild{
			generation:        generation,
			pathIndex:         base.pathIndex,
			pathSlots:         slotsCopy,
			indexCount:        idxCount,
			readerCount:       base.readerCount,
			sectionCount:      base.sectionCount,
			layerCount:        base.layerCount,
			dead:              base.dead,
			baseEpoch:         base.baseEpoch,
			keys:              base.keys,
			keyOverrides:      base.keyOverrides,
			keyAppended:       base.keyAppended,
			slots:             base.slots,
			paths:             paths,
			baseKeyToOrdinal:  base.baseKeyToOrdinal,
			deltaKeyToOrdinal: base.deltaKeyToOrdinal,
			leafRefs:          base.leafRefs,
			deltaLeafRefs:     base.deltaLeafRefs,
			leafRefCount:      base.numLeafRefs(),
			baseBucketKeys:    base.baseBucketKeys,
			deltaBucketKeys:   base.deltaBucketKeys,
			liveRows:          base.liveRows,
			sharesBase:        true,
		}, file), true, nil
	}
	if base.diskBacked() {
		return applyTinDiffLayered(snap.TypedTupleSchema(), base, paths, generation, diff)
	}
	return applyTinDiffHeap(snap.TypedTupleSchema(), base, paths, generation, diff)
}

// tinUpdatedRow is one live row of a changed leaf.
type tinUpdatedRow struct {
	key   []byte
	value []byte
	slot  TinSlotHit
}

// tinLeafDiff is one generation boundary's primary leaf diff: the routes
// whose PageRef changed, the buckets that vanished, every live row of the
// changed leaves, and the new per-bucket key sets.
type tinLeafDiff struct {
	curLeafCount   int
	changedRoutes  []storeio.ResidentPrimaryRoute
	removedBuckets []storeio.BucketID
	updatedRows    []tinUpdatedRow
	newKeySet      *bytemap.Set
	newBucketKeys  map[storeio.BucketID][][]byte
}

var tinNewKeySetPool = sync.Pool{
	New: func() any {
		return bytemap.NewSet(0)
	},
}

func acquireTinNewKeySet(expectedRows int) *bytemap.Set {
	s := tinNewKeySetPool.Get().(*bytemap.Set)
	s.Reset()
	if expectedRows > 0 {
		s.Reserve(expectedRows)
	}
	return s
}

func releaseTinNewKeySet(s *bytemap.Set) {
	if s == nil {
		return
	}
	if s.Len() > 8192 {
		return
	}
	s.Reset()
	tinNewKeySetPool.Put(s)
}

// diffTinLeaves collects snap's leaf diff against base, reading only the
// changed leaves; ok is false for every decline the caller must answer
// with a full scan.
func diffTinLeaves(snap *Snapshot, base *tinSnapshotBuild) (*tinLeafDiff, bool) {
	router := snap.primaryRouter
	generation := snap.Generation()
	if router == nil || router.Generation() != generation {
		return nil, false
	}
	nLeaves := router.Len()
	baseLeafCount := base.numLeafRefs()
	diff := &tinLeafDiff{curLeafCount: nLeaves}
	seenInBase := 0
	for rank := 0; rank < nLeaves; rank++ {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			return nil, false
		}
		prevRef, existed := base.leafRefAt(route.Bucket)
		if existed {
			seenInBase++
			if prevRef != route.Ref {
				diff.changedRoutes = append(diff.changedRoutes, route)
			}
		} else {
			diff.changedRoutes = append(diff.changedRoutes, route)
		}
	}
	if router.Generation() != generation {
		return nil, false
	}
	if seenInBase != baseLeafCount {
		present := make(map[storeio.BucketID]struct{}, nLeaves)
		for rank := 0; rank < nLeaves; rank++ {
			route, ok := router.RouteAtRank(rank)
			if !ok {
				return nil, false
			}
			present[route.Bucket] = struct{}{}
		}
		if router.Generation() != generation {
			return nil, false
		}
		base.forEachLeafRef(func(bucket storeio.BucketID, _ storeio.PageRef) {
			if _, exists := present[bucket]; !exists {
				diff.removedBuckets = append(diff.removedBuckets, bucket)
			}
		})
	}
	if len(diff.changedRoutes) == 0 && len(diff.removedBuckets) == 0 {
		return diff, true
	}
	if nLeaves > 2 && len(diff.changedRoutes)+len(diff.removedBuckets) > nLeaves/2 {
		return nil, false
	}
	expectedRows := 0
	for _, route := range diff.changedRoutes {
		expectedRows += len(base.bucketKeysAt(route.Bucket)) + 1
	}
	expectedRows = max(expectedRows, len(diff.changedRoutes)*32)
	diff.newKeySet = acquireTinNewKeySet(expectedRows)
	diff.updatedRows = make([]tinUpdatedRow, 0, expectedRows)
	diff.newBucketKeys = make(map[storeio.BucketID][][]byte, len(diff.changedRoutes))
	var (
		c        = snap.collection
		state    = snap.state
		bounds   = c.primaryLeafBounds(state)
		scratch  []byte
		keyArena []byte
		valArena []byte
		declined bool
	)
	for _, route := range diff.changedRoutes {
		lease, err := router.AcquireLeaf(c.cache, route)
		if err != nil {
			return nil, false
		}
		bucket := uint32(route.Bucket)
		bKeys := make([][]byte, 0, max(len(base.bucketKeysAt(route.Bucket))+1, 16))
		scratch, err = storeio.VisitPrimaryLeafPostingRows(
			lease.Page(), state.root.StoreID, route.Bucket, bounds, scratch,
			func(slot uint8, key, value []byte, overflow bool) error {
				var valCopy []byte
				if overflow {
					var ovErr error
					valCopy, ovErr = c.appendPrimaryOverflowValue(
						nil, storeio.DecodePrimaryOverflowRef(value), bounds,
					)
					if ovErr != nil {
						declined = true
						return errTinSlotSkew
					}
				} else if len(value) > 0 {
					if cap(valArena)-len(valArena) < len(value) {
						slabSize := max(8192, len(value))
						valArena = make([]byte, 0, slabSize)
					}
					start := len(valArena)
					valArena = append(valArena, value...)
					valCopy = valArena[start:len(valArena):len(valArena)]
				}
				var keyCopy []byte
				if len(key) > 0 {
					if cap(keyArena)-len(keyArena) < len(key) {
						slabSize := max(2048, len(key))
						keyArena = make([]byte, 0, slabSize)
					}
					start := len(keyArena)
					keyArena = append(keyArena, key...)
					keyCopy = keyArena[start:len(keyArena):len(keyArena)]
				}
				bKeys = append(bKeys, keyCopy)
				diff.newKeySet.Add(keyCopy)
				diff.updatedRows = append(diff.updatedRows, tinUpdatedRow{
					key:   keyCopy,
					value: valCopy,
					slot:  TinSlotHit{Chunk: bucket<<2 | uint32(slot>>6), Bit: slot & 63},
				})
				return nil
			},
		)
		lease.Release()
		if err != nil || declined {
			releaseTinNewKeySet(diff.newKeySet)
			diff.newKeySet = nil
			return nil, false
		}
		diff.newBucketKeys[route.Bucket] = bKeys
	}
	if router.Generation() != generation {
		releaseTinNewKeySet(diff.newKeySet)
		diff.newKeySet = nil
		return nil, false
	}
	return diff, true
}

// applyTinDiffHeap derives a heap build: base's indexes cloned (sharing
// every untouched sealed list), vanished keys removed, changed rows
// re-added.
func applyTinDiffHeap(
	typed *TypedTupleSchema,
	base *tinSnapshotBuild,
	paths []tinDefSpec,
	generation uint64,
	diff *tinLeafDiff,
) (*tinSnapshotBuild, bool, error) {
	idxSlice := make([]*tin.Index, len(paths))
	pathSlots := make([]tinPathSlot, len(paths))
	for i, p := range paths {
		prevIx, err := base.ensureIndex(p.name)
		if err != nil || prevIx == nil {
			return nil, false, nil
		}
		ix := prevIx.Clone()
		idxSlice[i] = ix
		pathSlots[i].index = ix
	}
	t := copyTinOrdinals(base)
	parser := tinRowParser{typed: typed}
	err := t.applyKeys(base, diff,
		func(ord uint64) {
			for _, ix := range idxSlice {
				ix.Remove(tin.DocID(ord))
			}
		},
		func(row *tinUpdatedRow, ord uint64, existed bool) error {
			docID := tin.DocID(ord)
			return parser.rowTexts(paths, row.value, func(i int, text string, ok bool) {
				if ok {
					idxSlice[i].Add(docID, text)
				} else if existed {
					idxSlice[i].Remove(docID)
				}
			})
		},
	)
	if err != nil {
		return nil, false, err
	}
	for _, ix := range idxSlice {
		ix.Seal()
	}
	return sealTinBuild(&tinSnapshotBuild{
		generation:        generation,
		pathIndex:         base.pathIndex,
		pathSlots:         pathSlots,
		indexCount:        len(paths),
		keys:              t.baseKeys,
		keyOverrides:      t.keyOverrides,
		keyAppended:       t.keyAppended,
		slots:             t.slotMap(),
		paths:             paths,
		baseKeyToOrdinal:  t.baseKeyToOrdinal,
		deltaKeyToOrdinal: t.deltaKeyToOrdinal,
		leafRefs:          t.baseLeafRefs,
		deltaLeafRefs:     t.deltaLeafRefs,
		leafRefCount:      t.leafRefCount,
		baseBucketKeys:    t.baseBucketKeys,
		deltaBucketKeys:   t.deltaBucketKeys,
		liveRows:          t.liveRows,
	}, nil), true, nil
}

// Layered derivation bounds. A delta folds back onto disk two ways: every
// durable save rewrites the sidecar by streaming base minus dead plus delta
// (store_file_tin_persist.go), and past tinLayeredCompactRows a background
// compaction does the same into a private scratch base without waiting for
// durability (store_file_tin_compact.go). One single-row write re-indexes
// its whole leaf (up to 256 rows), so the floor admits about sixteen
// rewritten leaves before any proportional bound applies, and the
// proportional bound keeps the dead fraction of a large base near one
// eighth, where tombstone filtering and the df intersection stay cheap.
const (
	// tinLayeredCompactFloor and tinLayeredCompactDivisor set the
	// compaction trigger: delta plus dead rows past
	// max(floor, base documents / divisor).
	tinLayeredCompactFloor   = 4096
	tinLayeredCompactDivisor = 8
	// tinLayeredDeclineFactor bounds derivation itself: past this multiple
	// of the trigger (compaction fell behind the writes) the delta costs
	// about what the full index does, so derivation declines to the full
	// scan, whose heap build the next save or compaction folds back.
	tinLayeredDeclineFactor = 4
)

// errTinLayeredTooLarge declines a layered derivation whose delta plus dead
// rows passed tinLayeredDeclineRows.
var errTinLayeredTooLarge = errors.New("vibedb: tin layered derivation past its decline bound")

// tinLayeredCompactRows is the delta-plus-dead row count past which a
// layered build over a base of baseDocs documents is compacted.
func tinLayeredCompactRows(baseDocs int) int {
	if tinCompactRowsOverride > 0 {
		return tinCompactRowsOverride
	}
	return max(tinLayeredCompactFloor, baseDocs/tinLayeredCompactDivisor)
}

// tinCompactRowsOverride replaces the compaction trigger for tests that
// compact small corpora. Production leaves it zero.
var tinCompactRowsOverride int

// tinLayeredDeclineRows is the delta-plus-dead row count past which a
// layered derivation over a base of baseDocs documents declines.
func tinLayeredDeclineRows(baseDocs int) int {
	return tinLayeredDeclineFactor * tinLayeredCompactRows(baseDocs)
}

// needsCompaction reports a build compaction should fold onto disk: a
// layered build some index of which carries more delta and dead rows than
// its base's trigger, or a heap build (a full scan, a decline, or a heap
// derivation) holding more rows than the trigger's floor — its whole index
// is resident until a durable save, which the synchronous lane may not
// root before Close.
func (b *tinSnapshotBuild) needsCompaction() bool {
	// Only a build later derivations can use as a base is worth folding.
	if b.slots == nil || b.leafRefs == nil {
		return false
	}
	if !b.diskBacked() {
		return b.indexCount > 0 && b.liveRows > tinLayeredCompactRows(0)
	}
	for i := range b.pathSlots {
		if l := b.pathSlots[i].layer; l != nil && l.DeltaDocs()+l.DeadDocs() > tinLayeredCompactRows(int(l.Base().Docs())) {
			return true
		}
	}
	return false
}

// compactionRows is the resident row count a compaction of b would fold:
// a heap build's live rows, or the largest delta plus dead rows of its
// layered indexes.
func (b *tinSnapshotBuild) compactionRows() int {
	if !b.diskBacked() {
		return b.liveRows
	}
	rows := 0
	for i := range b.pathSlots {
		if l := b.pathSlots[i].layer; l != nil {
			rows = max(rows, l.DeltaDocs()+l.DeadDocs())
		}
	}
	return rows
}

// applyTinDiffLayered derives a layered build over base's on-disk postings:
// each index's view derives from base's (or wraps base's sidecar reader),
// all sharing one copy-on-write tombstone set. A vanished key, and every
// row of a changed leaf, kills its ordinal — the delta document is
// removed and a base document tombstoned — and a changed row with text is
// re-added to the delta under the same ordinal, so ordinals stay unique in
// the live view and a key in a changed leaf was necessarily in a changed
// or removed bucket of base (its old ordinal is found and killed there).
func applyTinDiffLayered(
	typed *TypedTupleSchema,
	base *tinSnapshotBuild,
	paths []tinDefSpec,
	generation uint64,
	diff *tinLeafDiff,
) (*tinSnapshotBuild, bool, error) {
	dead := base.dead.Derive()
	lays := make([]*tin.Layered, len(paths))
	pathSlots := make([]tinPathSlot, len(paths))
	for i, p := range paths {
		var parent *tin.Layered
		if idx, ok := base.pathSlotIndex(p.name); ok {
			parent = base.pathSlots[idx].layer
			if parent == nil {
				sr := base.pathSlots[idx].reader
				if sr == nil {
					return nil, false, nil
				}
				parent = tin.NewLayered(sr)
			}
		} else {
			return nil, false, nil
		}
		l := parent.Derive(dead)
		lays[i] = l
		pathSlots[i].layer = l
	}
	kill := func(ord uint64) {
		for _, l := range lays {
			l.Remove(tin.DocID(ord))
		}
		tin.TombstoneLayers(dead, lays, tin.DocID(ord))
	}
	t := copyTinOrdinals(base)
	parser := tinRowParser{typed: typed}
	err := t.applyKeys(base, diff, kill,
		func(row *tinUpdatedRow, ord uint64, existed bool) error {
			if existed {
				kill(ord)
			}
			docID := tin.DocID(ord)
			return parser.rowTexts(paths, row.value, func(i int, text string, ok bool) {
				if ok {
					lays[i].Add(docID, text)
				}
			})
		},
	)
	if err != nil {
		return nil, false, err
	}
	for _, l := range lays {
		if l.DeltaDocs()+l.DeadDocs() > tinLayeredDeclineRows(int(l.Base().Docs())) {
			return nil, false, errTinLayeredTooLarge
		}
	}
	for _, l := range lays {
		l.Freeze()
	}
	file, ok := shareTinBase(base)
	if !ok {
		return nil, false, nil
	}
	return sealTinBuild(&tinSnapshotBuild{
		generation:        generation,
		pathIndex:         base.pathIndex,
		pathSlots:         pathSlots,
		layerCount:        len(paths),
		dead:              dead,
		baseEpoch:         base.baseEpoch,
		keys:              t.baseKeys,
		keyOverrides:      t.keyOverrides,
		keyAppended:       t.keyAppended,
		slots:             t.slotMap(),
		paths:             paths,
		baseKeyToOrdinal:  t.baseKeyToOrdinal,
		deltaKeyToOrdinal: t.deltaKeyToOrdinal,
		leafRefs:          t.baseLeafRefs,
		deltaLeafRefs:     t.deltaLeafRefs,
		leafRefCount:      t.leafRefCount,
		baseBucketKeys:    t.baseBucketKeys,
		deltaBucketKeys:   t.deltaBucketKeys,
		liveRows:          t.liveRows,
	}, file), true, nil
}
