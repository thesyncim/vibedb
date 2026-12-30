package durable

import (
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/pkg/storeio"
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
	hydrated  atomic.Bool
	hydrateMu sync.Mutex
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
			if record := e.tileRecordAt(e.tileEntries.at(entryIdx).head.Load(), atGen); record != nil {
				return record.live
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
