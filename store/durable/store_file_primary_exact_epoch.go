package durable

import (
	"cmp"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// The resident engine of the O(delta) indexed write path.
//
// One immutable index epoch per table: a fold base — the encoded exact
// term leaves, spanned across a deterministic content-defined cut set, plus a
// flat open-addressed tileID → live-tile table — under a
// generation-stamped, append-only overlay of per-term posting records and
// per-tile live records. A mutation appends O(touched terms) records instead
// of re-encoding the index; a probe on Snapshot G merges the newest records
// with gen ≤ G over the base; a fold (checkpoint, structural transaction,
// canonical-lane mutation transaction) resolves base+overlay through the same
// read rule and re-encodes with the unchanged leaf builder through the shared
// cutter, so fold output stays byte-identical to a from-scratch rebuild of
// the same final graph — the identity anchor the mutation-vs-rebuild tests
// pin, extended across cut boundaries.
//
// The read rule: a probe on Snapshot G
// resolves term T per tile t as the newest term record for (T, t) with
// gen ≤ G if one exists; otherwise the fold-base posting — unless a tile
// record for t with gen ≤ G carries rebased at gen R and the base predates R.
// The base generation is always the last fold's generation and every overlay
// record is stamped with a strictly later publishing generation, so "base
// predates R" holds for every rebase in the overlay; the branch tests only
// "does a rebase ≤ G exist". Term records older than a later rebase of their
// tile are skipped by the same rule (the rebase group wrote absolute records
// for every term still present, so absence of a record ≥ R IS the truth "no
// bits"). Liveness reads the newest tile record ≤ G, else the flat table.
// Every branch is a pure function of (fold base, records ≤ G).
//
// The fold is O(dirty leaves): the overlay's touched terms name exactly the
// content that can differ from the base, and the cutter's boundaries are
// local by construction — rule-1 cut terms delimit runs whose leaves are pure
// functions of the run's own content, and a giant term's stripe pieces are
// pure functions of their own stripe. The fold therefore re-cuts only the
// dirty runs (or, for a still-giant term, only its touched stripes), carries
// every other leaf forward by reference — encoded bytes, admitted view (live
// lookup rebound), and durable page ref — and the staging layer writes only
// the fresh leaves and retires only the superseded pages.
//
// Concurrency: records and entries are immutable once published. Entries are
// published into the open-addressed tables with atomic stores during the
// fallible prepare step (an entry with a nil chain head is indistinguishable
// from an absent one, so early publication is harmless if the mutation then
// fails); chain heads are linked only inside the same snapshotGate +
// reader-fence critical section that publishes the mutation's state, so
// "state at G visible" implies "every record ≤ G linked". The tables never
// delete between folds and grow by publishing a larger copy, so a lock-free
// reader probing to the first nil slot sees a consistent prefix of the single
// writer's publications.

// primaryEpochPoolMaxSlabRetained bounds how many retired epochs retain their
// window's first chunks. Two warm epochs cover steady-state ping-pong folds at 0
// allocs/fold without allowing a burst of snapshot-pinned epochs to pin memory.
const primaryEpochPoolMaxSlabRetained = 2

// primaryExactLazyInit captures the immutable Open-time inputs needed to
// lazily hydrate an opened table's exact-index fold base (live table +
// spanned term leaves) on the first exact-index probe or first indexed write.
type primaryExactLazyInit struct {
	state  *fileStoreState
	router *storeio.ResidentPrimaryRouter
	bounds storeio.PrimaryExactIndexBounds
}

// primaryExactNilIdx is the 0 sentinel for 1-based slab indices in
// primaryExactEpoch. Using 1-based uint32 indices lets zero-initialized tables
// and chain heads represent empty/nil with zero Go pointers in every slab.
const primaryExactNilIdx uint32 = 0

// primaryExactTermRecord is one absolute posting overwrite: the owning
// posting's term holds exactly bits in its tile as of gen. Absolute, not delta —
// newest-wins needs no reconstruction walk.
type primaryExactTermRecord struct {
	gen  uint64
	bits uint64
	next uint32 // 1-based index into primaryExactEpoch.termRecords; 0 = nil
}

// primaryExactTileRecord is one absolute liveness overwrite: tile tileID's
// live slot mask is live as of gen. rebased marks a slot-reassigning rewrite
// of the owning bucket (workspace or structural rewrite): it voids the fold base's
// postings for this tile and invalidates older term records.
// The chain entry owns the tile ID. Repeating it here adds eight bytes
// per record after alignment.
type primaryExactTileRecord struct {
	gen     uint64
	live    uint64
	next    uint32 // 1-based index into primaryExactEpoch.tileRecords; 0 = nil
	rebased bool
}

// primaryExactTermEntry is one distinct (physical index, canonical term)
// touched in the current fold window: the interned term bytes, the newest of its
// postings, and its place in the order of the index's terms. Readers walk both
// lists with no lock while the writer adds to them.
type primaryExactTermEntry struct {
	termOff  uint32
	termLen  uint32
	indexID  uint32
	hash     uint32
	newest   atomic.Uint32 // 1-based index into primaryExactEpoch.postings; 0 = nil
	after    atomic.Uint32 // the next term of the index
	tower    uint32        // where the entry's links of the higher levels are
	postings uint32        // how many postings it has; the writer's
}

// primaryExactTileEntry is one distinct tile touched in the current window.
type primaryExactTileEntry struct {
	tileID uint32
	link   uint32        // the writer's place of this tile in a prepared mutation
	head   atomic.Uint32 // 1-based index into primaryExactEpoch.tileRecords; 0 = nil
}

// primaryLiveTable is a flat open-addressed live map: immutable between folds,
// cloned and patched O(touched tiles) at fold, one probe with linear stepping
// per lookup. The primary graph populates chunk 0 only (slots are uint8:
// tile = bucket<<2 | slot>>6, bit = slot&63 — verified on the probe and
// reconstruct paths, which fail closed on any other chunk), so slots store the
// chunk-0 live word inline with zero Go pointers and zero per-tile 512 B heap
// allocations. A tile whose rows all left retains occupied=true with word=0
// rather than clearing its slot: linear-probe chains stay intact under the
// patch-in-place fold, and a zero word fails every posting containment check
// exactly as absence would.
type primaryLiveTable struct {
	slots []primaryLiveTableSlot
	count int
}

type primaryLiveTableSlot struct {
	word     uint64
	tileID   uint32
	occupied bool
}

// primaryExactZeroLiveTile is the shared all-dead tile mask returned for
// tombstoned dead slots. Immutable by convention; never written.
var primaryExactZeroLiveTile [storeio.TermPostingTileChunks]uint64

// primaryExactChunk0LiveSentinel is a non-nil sentinel passed in
// storeio.IndexTermLeafPosting.Live when Chunk0Only is true (storeio only
// checks Live != nil on the Chunk0Only fast path).
var primaryExactChunk0LiveSentinel = [storeio.TermPostingTileChunks]uint64{0: ^uint64(0)}

// primaryExactTileSlotHash spreads tile ids (dense per tablet, stride-4 per
// bucket) across the power-of-two table.
func primaryExactTileSlotHash(tileID uint32) uint32 {
	h := tileID
	h ^= h >> 16
	h *= 0x45d9f3b
	h ^= h >> 16
	return h
}

// primaryExactTermChainHash keys the overlay term table by (index, term)
// reusing the canonical route hash the leaf lookup already computes, so a
// probe hashes the needle exactly once.
func primaryExactTermChainHash(routeHash uint64, indexID uint32) uint64 {
	return routeHash ^ (uint64(indexID)+1)*0x9E3779B97F4A7C15
}

func primaryLiveSlots(count int) int {
	size := 8
	for size/2 < count {
		size <<= 1
	}
	return size
}

func newPrimaryLiveTableWords(live map[uint32]uint64) *primaryLiveTable {
	table := &primaryLiveTable{slots: make([]primaryLiveTableSlot, primaryLiveSlots(len(live)))}
	for tileID, word := range live {
		table.insert(tileID, word)
	}
	return table
}

// lookupWord returns the tile's chunk-0 live word and whether the tile is
// present in the table (including tombstoned dead tiles with word == 0).
func (t *primaryLiveTable) lookupWord(tileID uint32) (uint64, bool) {
	if t == nil || len(t.slots) == 0 {
		return 0, false
	}
	mask := uint32(len(t.slots) - 1)
	for at := primaryExactTileSlotHash(tileID) & mask; ; at = (at + 1) & mask {
		slot := &t.slots[at]
		if !slot.occupied {
			return 0, false
		}
		if slot.tileID == tileID {
			return slot.word, true
		}
	}
}

// lookup returns a race-free immutable live tile, or nil for an unoccupied
// tile. It is the IndexTermLeafLiveLookup the epoch's base views close over;
// hot probes read word(tileID) directly and single-threaded admission uses
// admitLookup so this fallback rarely allocates.
func (t *primaryLiveTable) lookup(
	tileID uint32,
) *[storeio.TermPostingTileChunks]uint64 {
	word, ok := t.lookupWord(tileID)
	if !ok {
		return nil
	}
	if word == 0 {
		return &primaryExactZeroLiveTile
	}
	tile := new([storeio.TermPostingTileChunks]uint64)
	tile[0] = word
	return tile
}

// admitLookup returns a zero-allocation IndexTermLeafLiveLookup backed by a
// caller-owned scratch tile for single-threaded OpenIndexTermLeaf admission.
// Callers MUST rebind the admitted view with view.WithLive(t.lookup) before
// exposing it to concurrent readers.
func (t *primaryLiveTable) admitLookup(
	scratch *[storeio.TermPostingTileChunks]uint64,
) storeio.IndexTermLeafLiveLookup {
	return func(tileID uint32) *[storeio.TermPostingTileChunks]uint64 {
		word, ok := t.lookupWord(tileID)
		if !ok {
			return nil
		}
		scratch[0] = word
		return scratch
	}
}

// word returns the tile's chunk-0 live word, 0 for an unoccupied tile.
func (t *primaryLiveTable) word(tileID uint32) uint64 {
	word, _ := t.lookupWord(tileID)
	return word
}

func (t *primaryLiveTable) insert(tileID uint32, word uint64) {
	slotMask := uint32(len(t.slots) - 1)
	at := primaryExactTileSlotHash(tileID) & slotMask
	for t.slots[at].occupied {
		at = (at + 1) & slotMask
	}
	t.slots[at] = primaryLiveTableSlot{
		word: word, tileID: tileID, occupied: true,
	}
	t.count++
}

// patch replaces or inserts one tile's chunk-0 live word in place. The caller
// has already guaranteed load-factor headroom for inserts. A dead transition
// (word == 0) retains occupied=true with word=0 so reader probe chains never
// break.
func (t *primaryLiveTable) patch(tileID uint32, word uint64) {
	slotMask := uint32(len(t.slots) - 1)
	at := primaryExactTileSlotHash(tileID) & slotMask
	for {
		slot := &t.slots[at]
		if !slot.occupied {
			if word != 0 {
				*slot = primaryLiveTableSlot{
					word: word, tileID: tileID, occupied: true,
				}
				t.count++
			}
			return
		}
		if slot.tileID == tileID {
			slot.word = word
			return
		}
		at = (at + 1) & slotMask
	}
}

// primaryExactEpoch is the immutable-base + overlay pair. The struct
// pointer is swapped whole under snapshotGate at fold points only; a Snapshot
// pins (epoch pointer, generation) and resolves postings as
// (fold base + records with gen ≤ G) indefinitely.
type primaryExactEpoch struct {
	// Only dirty folds bind these callbacks. The receiver is always this
	// epoch's liveStorage, which is not reused until its readers drain.
	foldLookup   storeio.IndexTermLeafLiveLookup
	foldAdmit    storeio.IndexTermLeafLiveLookup
	initialTerms []byte
	// A displaced image is writable only after this epoch has passed the
	// reader and recovery floors and returned to the writer's pool.
	spareLeaves [][]byte

	// Fold base — immutable between folds. exact holds each physical index's
	// spanned leaf set (the resident leaf router); views close over
	// live.lookup for their lifetime. Leaf encoded bytes and first-key copies
	// are GC-owned precisely because folds share them across epochs by
	// reference; the epoch recycles its own pointer-free table storage, slabs,
	// and live-table slot backing. baseGen is the generation of the fold that
	// produced the base; every overlay record's generation is strictly greater,
	// which is what collapses the read rule's "base predates the rebase" test
	// to "a rebase ≤ G exists".
	exact   []primaryExactResident
	live    *primaryLiveTable
	baseGen uint64
	// superseded are durable pages that the file's root still names and folds
	// in RAM replaced. The next transaction to publish a root retires them.
	superseded []storeio.PageRef

	// Overlay — append-only between folds, see store_file_primary_exact_window.go.
	// The exclusive writer bump-allocates; entries/records are immutable once
	// published; termBytes interns each distinct term's canonical bytes exactly
	// once per window. Cursors are writer-private (readers navigate only through
	// the atomic tables and heads).
	termTable    exactTableRef
	tileTable    exactTableRef
	postingTable exactTableRef
	termEntries  exactChunks[primaryExactTermEntry]
	postings     exactChunks[primaryExactPosting]
	tileEntries  exactChunks[primaryExactTileEntry]
	termRecords  exactChunks[primaryExactTermRecord]
	tileRecords  exactChunks[primaryExactTileRecord]
	towers       exactChunks[atomic.Uint32]
	order        []exactOrder // one for each index
	ordering     exactOrdering
	// An entry's offset never changes. Readers pin the old or the new
	// immutable prefix by loading one published slice header.
	termBytes atomic.Pointer[[]byte]
	// recordLimit is how many term records the window may hold, or zero for
	// the most.
	recordLimit int

	termEntryN     int
	postingN       int
	tabledPostings int
	tileEntryN     int
	termRecordN    int
	tileRecordN    int
	towerN         int
	termBytesN     int

	// Record counters, published with the same release ordering as the chain
	// heads. A probe that loads 0 for both runs the byte-for-byte post-fold
	// base path with zero per-tile overlay lookups — this one load is the
	// whole overlay cost of the post-fold probe gate.
	termRecordCount atomic.Uint32
	tileRecordCount atomic.Uint32
	// Set before any rebase can be linked. An aborted prepare can
	// leave a conservative true until the epoch is recycled.
	mayHaveRebase  atomic.Bool
	tileEntryCount atomic.Uint32

	// liveStorage is the epoch-owned backing for the flat live table a dirty
	// fold clones into: the previous epoch's slots are copied verbatim and
	// only the window's touched tiles are patched, so the fold's live-table
	// cost is one memcpy plus O(touched tiles) with zero per-tile heap
	// allocations and zero GC pointers.
	liveStorage primaryLiveTable

	// Lazy Open() hydration state. Non-lazy epochs (built by folds, online
	// index creation, or compaction) start with hydrated=true and lazy=nil.
	// Opened indexed epochs validate ExactIndexRoot + catalog pages eagerly
	// during Open() and defer derivePrimaryLiveFromRouter +
	// hydratePrimaryExactLeaves until the first exact-index probe or indexed
	// write; once hydrated, hot readers pay only a single atomic.Bool load.
	hydrateMu sync.Mutex
	hydrated  atomic.Bool
	lazy      *primaryExactLazyInit
}

func newPrimaryExactEpoch(indexCount int) *primaryExactEpoch {
	epoch := &primaryExactEpoch{
		exact: make([]primaryExactResident, indexCount),
	}
	epoch.hydrated.Store(true)
	return epoch
}

// reset prepares a retired epoch for reuse once the reclaim floor has passed
// its retirement generation. Base references drop (carried leaves are shared
// with newer epochs and GC-owned, so dropping the slice elements is the whole
// release); overlay tables clear; slabs, per-index leaf slice capacity, and
// the live-table slot backing are retained so a steady-state fold cycle
// allocates only what it re-encodes.
func (e *primaryExactEpoch) reset() {
	for i := range e.exact {
		resident := &e.exact[i]
		clear(resident.leaves)
		resident.leaves = resident.leaves[:0]
		resident.catalog = resident.catalog[:0]
	}
	e.live = nil
	e.baseGen = 0
	e.superseded = e.superseded[:0]
	e.lazy = nil
	e.hydrated.Store(true)
	e.resetOverlay()
	clear(e.liveStorage.slots)
	e.liveStorage.count = 0
}

func (e *primaryExactEpoch) overlayEmpty() bool {
	return e.termRecordCount.Load() == 0 && e.tileRecordCount.Load() == 0
}

// rebaseFloor returns the generation of the newest rebase of tile ≤ atGen,
// or 0 when none: the threshold below which the fold base and older term
// records are voided for this tile.
func (e *primaryExactEpoch) rebaseFloor(tileID uint32, atGen uint64) uint64 {
	entryIdx := e.lookupTileEntry(tileID)
	if entryIdx == primaryExactNilIdx {
		return 0
	}
	return e.rebaseFrom(e.tileEntries.at(entryIdx).head.Load(), atGen)
}

// rebaseFrom accepts a published or prepared head. Only the writer
// may supply a head containing uncommitted records.
func (e *primaryExactEpoch) rebaseFrom(recIdx uint32, atGen uint64) uint64 {
	for recIdx != primaryExactNilIdx {
		record := e.tileRecords.at(recIdx)
		recIdx = record.next
		if record.gen <= atGen && record.rebased {
			return record.gen
		}
	}
	return 0
}

// resolveLiveWord is the read rule's liveness branch: the newest tile record
// ≤ atGen, else the flat table. overlayTiles lets the caller skip the chain
// lookup when it already knows no tile record exists in the window.
func (e *primaryExactEpoch) resolveLiveWord(
	tileID uint32, atGen uint64, overlayTiles bool,
) uint64 {
	if overlayTiles {
		if entryIdx := e.lookupTileEntry(tileID); entryIdx != primaryExactNilIdx {
			for recIdx := e.tileEntries.at(entryIdx).head.Load(); recIdx != primaryExactNilIdx; {
				record := e.tileRecords.at(recIdx)
				recIdx = record.next
				if record.gen <= atGen {
					return record.live
				}
			}
		}
	}
	return e.live.word(tileID)
}

// liveTileBound is a conservative upper bound on the tiles a probe at any
// pinned generation can emit: the base's occupied tiles plus every tile a
// window record could have added. Records ≥ added tiles, and the atomic
// counter is safe to read from a snapshot.
func (e *primaryExactEpoch) liveTileBound() uint64 {
	if e == nil {
		return 0
	}
	count := uint64(0)
	if e.live != nil {
		count = uint64(e.live.count)
	}
	return count + uint64(e.tileEntryCount.Load())
}

// retiredPrimaryExactEpoch is one superseded epoch on the generation-keyed
// pending list: reachable by any Snapshot pinned below gen, recycled once
// the reclaim floor passes it.
type retiredPrimaryExactEpoch struct {
	epoch *primaryExactEpoch
	gen   uint64
}

// Snapshot capture pairs the epoch with a reader lease under snapshotGate.
// A fallback root can still name the disk pages, but recovery reconstructs
// its own resident index. Only readers can retain this in-memory overlay.
func (c *Table) primaryExactReclaimFloor() uint64 {
	current := c.visibleLogicalViewNoError().generation
	return c.readerFloor(current)
}

// returnPrimaryExactEpochLocked resets epoch and either returns it to the
// bounded reuse pool or drops its overlay slabs when the retention ceiling
// (primaryEpochPoolMaxSlabRetained) is already full.
func (c *Table) returnPrimaryExactEpochLocked(epoch *primaryExactEpoch) {
	if epoch == nil {
		return
	}
	epoch.reset()
	if len(c.primaryEpochPool) >= primaryEpochPoolMaxSlabRetained {
		epoch.dropOverlaySlabs()
		epoch.liveStorage.slots = nil
		return
	}
	c.primaryEpochPool = append(c.primaryEpochPool, epoch)
}

// recyclePrimaryExactEpochsLocked moves retired epochs the floor has passed
// onto the reuse pool. Runs under the writer lock at fold points, so pool
// membership never races a fold's allocation.
func (c *Table) recyclePrimaryExactEpochsLocked() {
	if len(c.primaryEpochRetired) == 0 {
		return
	}
	floor := c.primaryExactReclaimFloor()
	kept := c.primaryEpochRetired[:0]
	for _, retired := range c.primaryEpochRetired {
		if retired.gen < floor {
			c.returnPrimaryExactEpochLocked(retired.epoch)
			continue
		}
		kept = append(kept, retired)
	}
	for i := len(kept); i < len(c.primaryEpochRetired); i++ {
		c.primaryEpochRetired[i] = retiredPrimaryExactEpoch{}
	}
	c.primaryEpochRetired = kept
}

// takePrimaryExactEpochLocked returns a recycled epoch or allocates one.
// Steady-state fold cycles run off the pool (a retired epoch recycles as
// soon as the floor passes, one generation later with no pinned Snapshot),
// so overlay storage reaches 0 allocs/fold once warm; a fresh allocation
// happens only under a long-pinned Snapshot, which already pins retired
// extents by the same documented remedy. Per-index leaf slice capacity is
// retained across recycles (reset truncated without freeing), so the carry
// of untouched leaves appends into warm storage.
func (c *Table) takePrimaryExactEpochLocked(indexCount int) *primaryExactEpoch {
	c.recyclePrimaryExactEpochsLocked()
	if n := len(c.primaryEpochPool); n != 0 {
		epoch := c.primaryEpochPool[n-1]
		c.primaryEpochPool[n-1] = nil
		c.primaryEpochPool = c.primaryEpochPool[:n-1]
		if cap(epoch.exact) < indexCount {
			epoch.exact = make([]primaryExactResident, indexCount)
		} else {
			epoch.exact = epoch.exact[:indexCount]
		}
		if epoch.overlayAllocated() && len(epoch.order) != indexCount {
			epoch.order = make([]exactOrder, indexCount)
		}
		return epoch
	}
	epoch := newPrimaryExactEpoch(indexCount)
	epoch.recordLimit = exactWindowLimit(c.options.ResidentBytes)
	return epoch
}

// primaryExactBucketOverride carries a freshly re-derived bucket
// contribution into a fold resolve: the bucket's tiles are dropped from
// base+overlay and replaced by the derivation from the rewritten leaf image
// (the canonical mutation lane's rebase fallback and pressure-escalated
// buffered mutations).
type primaryExactBucketOverride struct {
	bucket  storeio.BucketID
	live    [4]uint64
	byIndex []exactBucketIndexContribution
}

// pendingPostingHead resolves a posting's effective 1-based chain head index when
// a prepared but not yet installed record set is in flight (the canonical
// mutation lane folds inside the same transaction that will publish the
// records, so its fold must see them before the install links them).
func pendingPostingHead(
	epoch *primaryExactEpoch, pending *primaryExactPrepared, id uint32,
) uint32 {
	posting := epoch.postings.at(id)
	if pending != nil {
		if at := posting.link; at < uint32(len(pending.termLinks)) && pending.termLinks[at].entryIdx == id {
			return pending.termLinks[at].headIdx
		}
	}
	return posting.head.Load()
}

func pendingTileHead(
	epoch *primaryExactEpoch, pending *primaryExactPrepared, entryIdx uint32,
) uint32 {
	entry := epoch.tileEntries.at(entryIdx)
	if pending != nil {
		if at := entry.link; at < uint32(len(pending.tileLinks)) && pending.tileLinks[at].entryIdx == entryIdx {
			return pending.tileLinks[at].headIdx
		}
	}
	return entry.head.Load()
}

// resolvePrimaryExactState resolves the epoch through the newest-wins read rule at
// generation atGen into the canonical (term → tile → bits) maps and live word map
// the cutter-backed encoder consumes. drop excludes every tile of the
// buckets a caller is about to re-derive (structural rebuilds, the canonical
// mutation lane's rebase fallback); override merges one bucket's fresh
// derivation; pending exposes a prepared-but-unlinked record set. This is
// fold-side code: it may allocate (the per-mutation path never enters here
// on the buffered lane).
func (c *Table) resolvePrimaryExactState(
	epoch *primaryExactEpoch,
	atGen uint64,
	drop func(storeio.BucketID) bool,
	override *primaryExactBucketOverride,
	structural map[storeio.BucketID]*structuralBucketContribution,
	pending *primaryExactPrepared,
) (
	byIndex []primaryExactTermSet,
	live map[uint32]uint64,
	err error,
) {
	overlayTiles := epoch.tileRecordCount.Load() != 0 ||
		pending != nil && pending.tileRecordsAdded != 0
	dropTile := func(tileID uint32) bool {
		return drop != nil && drop(primaryExactTileBucket(tileID))
	}
	checkRebase := epoch.mayHaveRebase.Load()
	rebaseFloorAt := func(tileID uint32) uint64 {
		if !checkRebase {
			return 0
		}
		entryIdx := epoch.lookupTileEntry(tileID)
		if entryIdx == primaryExactNilIdx {
			return 0
		}
		return epoch.rebaseFrom(pendingTileHead(epoch, pending, entryIdx), atGen)
	}

	// Liveness: flat table, minus dropped tiles, overlaid with the newest
	// tile record ≤ atGen, then the fresh derivations.
	live = make(map[uint32]uint64, epoch.live.count+8)
	for at := range epoch.live.slots {
		slot := &epoch.live.slots[at]
		if !slot.occupied || slot.word == 0 || dropTile(slot.tileID) {
			continue
		}
		live[slot.tileID] = slot.word
	}
	if overlayTiles {
		for i := 0; i < epoch.tileEntryN; i++ {
			entryIdx := uint32(i + 1)
			entry := epoch.tileEntries.at(entryIdx)
			if dropTile(entry.tileID) {
				continue
			}
			for recIdx := pendingTileHead(epoch, pending, entryIdx); recIdx != primaryExactNilIdx; {
				record := epoch.tileRecords.at(recIdx)
				recIdx = record.next
				if record.gen > atGen {
					continue
				}
				if record.live == 0 {
					delete(live, entry.tileID)
				} else {
					live[entry.tileID] = record.live
				}
				break
			}
		}
	}
	applyLiveOverride := func(bucket storeio.BucketID, bucketLive [4]uint64) {
		for quadrant := uint32(0); quadrant < 4; quadrant++ {
			bits := bucketLive[quadrant]
			tileID := uint32(bucket)<<2 | quadrant
			if bits == 0 {
				delete(live, tileID)
				continue
			}
			live[tileID] = bits
		}
	}
	if override != nil {
		applyLiveOverride(override.bucket, override.live)
	}
	for bucket, contribution := range structural {
		applyLiveOverride(bucket, contribution.live)
	}

	// Postings, per physical index: base first (skipping dropped tiles and
	// tiles a rebase ≤ atGen voided), then overlay records applied with
	// newest-wins set/delete semantics, then the fresh derivations. The base
	// walks every spanned leaf in order; stripe pieces of one term merge in
	// the map through the same |= a bulk derivation uses.
	byIndex = make([]primaryExactTermSet, len(epoch.exact))
	for indexID := range epoch.exact {
		terms := &byIndex[indexID]
		*terms = newPrimaryExactTermSet()
		for leafAt := range epoch.exact[indexID].leaves {
			it := epoch.exact[indexID].leaves[leafAt].view.Ordered()
			for {
				key, match, ok := it.Next()
				if !ok {
					break
				}
				termID := -1
				mi := match.MaskIterator()
				for {
					tileID, mask, more := mi.Next()
					if !more {
						break
					}
					if mask.Chunk != 0 {
						return nil, nil, storeio.ErrPrimaryExactIndexCorrupt
					}
					if dropTile(tileID) {
						continue
					}
					if overlayTiles && rebaseFloorAt(tileID) != 0 {
						// The bucket was slot-reassigned after this base was
						// folded; its rebase group re-recorded every surviving
						// term absolutely, so the base posting is void.
						continue
					}
					if termID < 0 {
						termID = terms.getOrAdd(key)
					}
					terms.terms[termID].orTile(tileID, mask.Bits)
				}
			}
		}
	}
	if epoch.termRecordCount.Load() != 0 ||
		pending != nil && pending.termRecordsAdded != 0 {
		for i := range epoch.termEntryN {
			entry := epoch.termEntries.at(uint32(i + 1))
			terms := &byIndex[entry.indexID]
			termBytes := epoch.termBytesFor(entry)
			termID := -1
			for id := entry.newest.Load(); id != primaryExactNilIdx; {
				posting := epoch.postings.at(id)
				record := epoch.recordAt(pendingPostingHead(epoch, pending, id), atGen)
				id = posting.next
				if record == nil || dropTile(posting.tileID) {
					continue
				}
				bits := record.bits
				if record.gen < rebaseFloorAt(posting.tileID) {
					bits = 0 // pre-rebase record: superseded slot assignment
				}
				if termID < 0 {
					if existing, ok := terms.get(termBytes); ok {
						termID = existing
					}
				}
				if bits == 0 {
					if termID >= 0 {
						terms.terms[termID].delete(posting.tileID)
					}
					continue
				}
				if termID < 0 {
					termID = terms.getOrAdd(termBytes)
				}
				terms.terms[termID].set(posting.tileID, bits)
			}
		}
	}
	applyTermOverride := func(bucket storeio.BucketID, contribution []exactBucketIndexContribution) {
		for indexID := range contribution {
			terms := &byIndex[indexID]
			contrib := &contribution[indexID]
			for termID := range contrib.masks {
				masks := contrib.masks[termID]
				termBytes := contrib.termBytes(uint16(termID))
				id := terms.getOrAdd(termBytes)
				for quadrant := uint32(0); quadrant < 4; quadrant++ {
					if masks[quadrant] != 0 {
						terms.terms[id].orTile(uint32(bucket)<<2|quadrant, masks[quadrant])
					}
				}
			}
		}
	}
	if override != nil {
		applyTermOverride(override.bucket, override.byIndex)
	}
	for bucket, contribution := range structural {
		applyTermOverride(bucket, contribution.byIndex)
	}
	return byIndex, live, nil
}

// prepareFoldedPrimaryExact resolves base+overlay at atGen (plus optional
// fresh bucket derivations) and encodes a complete fresh epoch with an empty
// overlay. The full fold is used by structural transactions, rebase
// windows, the canonical lane's slot-reassignment fallback, and overlay
// pressure escapes. baseGen stamps the new epoch; installing it under the
// publish gate is the epoch swap. The encode routes through the shared
// cutter, so the output leaf set is byte-identical to a from-scratch rebuild
// of the same final graph.
func (c *Table) prepareFoldedPrimaryExact(
	atGen uint64,
	baseGen uint64,
	drop func(storeio.BucketID) bool,
	override *primaryExactBucketOverride,
	structural map[storeio.BucketID]*structuralBucketContribution,
	pending *primaryExactPrepared,
) (primaryExactPrepared, error) {
	return c.prepareFoldedPrimaryExactOf(
		c.primaryEpoch, atGen, baseGen, drop, override, structural, pending,
	)
}

// prepareFoldedPrimaryExactOf is prepareFoldedPrimaryExact over an explicit
// source epoch. The online index closing step folds a private, never
// published epoch through it.
func (c *Table) prepareFoldedPrimaryExactOf(
	epoch *primaryExactEpoch,
	atGen uint64,
	baseGen uint64,
	drop func(storeio.BucketID) bool,
	override *primaryExactBucketOverride,
	structural map[storeio.BucketID]*structuralBucketContribution,
	pending *primaryExactPrepared,
) (primaryExactPrepared, error) {
	byIndex, live, err := c.resolvePrimaryExactState(
		epoch, atGen, drop, override, structural, pending,
	)
	if err != nil {
		return primaryExactPrepared{}, err
	}
	fresh := c.takePrimaryExactEpochLocked(len(epoch.exact))
	fresh.live = newPrimaryLiveTableWords(live)
	fresh.baseGen = baseGen
	for indexID := range byIndex {
		leaves, encErr := c.encodePrimaryExactLeavesWords(
			&byIndex[indexID], live, fresh.live,
		)
		if encErr != nil {
			return primaryExactPrepared{}, encErr
		}
		fresh.exact[indexID].leaves = append(
			fresh.exact[indexID].leaves[:0], leaves...,
		)
	}
	return primaryExactPrepared{active: true, epoch: fresh, gen: baseGen}, nil
}

// preparePrimaryExactNewBucket emits non-rebased overlay records for a newly
// allocated bucket that has zero prior rows or postings in epoch. Checking
// exactDiffCost up front and omitting rebased=true keeps subsequent folds on
// the O(dirty leaves) path instead of escalating via mayHaveRebase.
func (c *Table) preparePrimaryExactNewBucket(
	epoch *primaryExactEpoch, prepared *primaryExactPrepared,
	leafImage []byte, bucket storeio.BucketID,
	generation uint64,
	bounds storeio.CommonPrimaryLeafBounds,
) (ok, checkpoint bool, err error) {
	finalLive, finalByIndex, err := c.deriveBucketExactContribution(
		leafImage, bucket, bounds,
	)
	if err != nil {
		return false, false, err
	}
	var emptyLive [4]uint64
	cost := countExactContributionDiff(emptyLive, finalLive, nil, finalByIndex)
	checkpoint = cost.fitsDrainedExactWindow(epoch)
	if !cost.fitsExactWindowRoom(exactWindowRoom(epoch)) {
		return false, checkpoint, nil
	}
	if !c.emitExactContributionDiff(
		epoch, prepared, emptyLive, nil,
		finalLive, finalByIndex, bucket, generation,
	) {
		return false, checkpoint, nil
	}
	return true, false, nil
}

// foldPrimaryExactEpochInRAMLocked folds c.primaryEpoch's overlay records
// through atGen into a fresh empty-overlay epoch purely in RAM, leaving
// c.primaryTailSplit, c.primaryRouter, and the durable root on disk untouched.
// The caller must hold the writer lock and must NOT hold c.snapshotGate.
// Returns folded=false without error when there is no overlay to reclaim or
// retired epochs are already at primaryEpochPoolMaxSlabRetained under pinned
// snapshots.
func (c *Table) foldPrimaryExactEpochInRAMLocked(atGen uint64) (bool, error) {
	epoch := c.primaryEpoch
	if epoch == nil || epoch.overlayEmpty() {
		return false, nil
	}
	c.recyclePrimaryExactEpochsLocked()
	if len(c.primaryEpochRetired) >= primaryEpochPoolMaxSlabRetained {
		return false, nil
	}
	prepared, err := c.prepareDirtyPrimaryExactFoldOf(epoch, atGen, atGen, nil)
	if err != nil {
		return false, err
	}
	c.snapshotGate.Lock()
	c.beginReaderFence()
	c.installPrimaryExactInRAMLocked(prepared)
	c.endReaderFence()
	c.snapshotGate.Unlock()
	c.primaryExactRAMFolds.Add(1)
	return true, nil
}

// inheritSuperseded notes the durable pages that no leaf of e names any more
// after a fold of old in RAM.
func (e *primaryExactEpoch) inheritSuperseded(old *primaryExactEpoch) {
	e.superseded = append(e.superseded[:0], old.superseded...)
	for indexID := range old.exact {
		e.superseded = append(e.superseded, old.exact[indexID].catalog...)
		// Leaves the fold carried keep their order and their pack, so the packs
		// of e are a subsequence of old's. Only a pack left out of it is a
		// candidate, and another of its members may have been carried.
		leaves := e.exact[indexID].leaves
		start, at := len(e.superseded), 0
		for i := range old.exact[indexID].leaves {
			ref := old.exact[indexID].leaves[i].ref
			if ref == (storeio.PageRef{}) {
				continue
			}
			for at < len(leaves) && leaves[at].ref == (storeio.PageRef{}) {
				at++
			}
			if at < len(leaves) && leaves[at].ref == ref {
				at++
			} else {
				e.superseded = append(e.superseded, ref)
			}
		}
		dropped := e.superseded[start:]
		if len(dropped) == 0 {
			continue
		}
		slices.SortFunc(dropped, func(a, b storeio.PageRef) int { return cmp.Compare(a.Offset, b.Offset) })
		dropped = slices.Compact(dropped)
		for i := range leaves {
			if len(dropped) == 0 {
				break
			}
			found, ok := slices.BinarySearchFunc(dropped, leaves[i].ref.Offset, func(ref storeio.PageRef, offset uint64) int {
				return cmp.Compare(ref.Offset, offset)
			})
			if ok && dropped[found] == leaves[i].ref {
				dropped = slices.Delete(dropped, found, found+1)
			}
		}
		e.superseded = e.superseded[:start+len(dropped)]
	}
}
