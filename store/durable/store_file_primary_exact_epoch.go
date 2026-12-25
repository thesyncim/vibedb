package durable

import (
	"bytes"
	"cmp"
	"math/bits"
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
// resize and never delete between folds, so a lock-free reader probing to the
// first nil slot sees a consistent prefix of the single writer's publications.

// Overlay capacity. Sized for the pressure-driven churn window (records
// ≈ 32 B × record-emitting mutations per window). Slot-stable indexed
// Updates now stay on the overlay path across folds, so the window can
// cover a useful burst (~4,000 record-emitting mutations) before a
// foreground fold. The intern limit stays 1 MiB so 256-byte compound terms
// hit the entry/record caps first. A single mutation that cannot fit
// even an empty overlay escalates to a resident fold instead — correctness
// never depends on these sizes. Tables stay 4× their entry caps so reader
// probes stay ~1 slot at the worst admitted load factor (1/4). Never
// resize the lookup tables under readers.
const (
	primaryExactOverlayTermRecordCap  = 8192
	primaryExactOverlayTileRecordCap  = 4096
	primaryExactOverlayTermEntryCap   = 4096
	primaryExactOverlayTileEntryCap   = 2048
	primaryExactOverlayTermTableSlots = 16384
	primaryExactOverlayTileTableSlots = 8192
	primaryExactOverlayTermBytesCap   = 1 << 20
	primaryExactInitialTermBytes      = 16 << 10

	// primaryEpochPoolMaxSlabRetained bounds how many retired epochs retain
	// their overlay slabs (up to 1.57 MiB each). Two warm epochs cover
	// steady-state ping-pong folds at 0 allocs/fold without allowing a burst of
	// snapshot-pinned epochs to pin unbounded overlay RAM.
	primaryEpochPoolMaxSlabRetained = 2
)

// primaryExactLazyInit captures the immutable Open-time inputs needed to
// lazily hydrate an opened table's exact-index fold base (live table +
// spanned term leaves) on the first exact-index probe or first indexed write.
type primaryExactLazyInit struct {
	state  *fileStoreState
	router *storeio.ResidentPrimaryRouter
	bounds storeio.PrimaryExactIndexBounds
}

// exactSlots packs two one-based entry IDs into each atomic word. Only
// the exclusive writer fills empty slots, so a plain load/store preserves
// the adjacent slot. Readers can observe either complete word. Clearing
// requires the same reader exclusion as resetting the rest of the epoch.
type exactSlots []atomic.Uint32

const (
	_ uint16 = primaryExactOverlayTermEntryCap
	_ uint16 = primaryExactOverlayTileEntryCap
)

func (s exactSlots) slots() int { return len(s) * 2 }
func (s exactSlots) load(at uint32) uint32 {
	return uint32(uint16(s[at>>1].Load() >> ((at & 1) * 16)))
}
func (s exactSlots) fill(at, id uint32) {
	word := &s[at>>1]
	word.Store(word.Load() | id<<((at&1)*16))
}

// primaryExactNilIdx is the 0 sentinel for 1-based slab indices in
// primaryExactEpoch. Using 1-based uint32 indices lets zero-initialized tables
// and chain heads represent empty/nil with zero Go pointers in every slab.
const primaryExactNilIdx uint32 = 0

// primaryExactTermRecord is one absolute posting overwrite: term (named by
// the owning chain's entry) in tile tileID holds exactly bits as of gen.
// Absolute, not delta — newest-wins needs no reconstruction walk.
type primaryExactTermRecord struct {
	gen    uint64
	bits   uint64
	tileID uint32
	next   uint32 // 1-based index into primaryExactEpoch.termRecords; 0 = nil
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
// touched in the current fold window: the interned term bytes plus the
// newest-first record chain head. head is atomic because probes walk chains
// with no lock while the writer prepends under the publish fence.
type primaryExactTermEntry struct {
	termOff uint32
	termLen uint32
	indexID uint32
	head    atomic.Uint32 // 1-based index into primaryExactEpoch.termRecords; 0 = nil
}

// primaryExactTileEntry is one distinct tile touched in the current window.
type primaryExactTileEntry struct {
	tileID uint32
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

func newPrimaryLiveTable(
	live map[uint32]*[storeio.TermPostingTileChunks]uint64,
) *primaryLiveTable {
	table := &primaryLiveTable{slots: make([]primaryLiveTableSlot, primaryLiveSlots(len(live)))}
	for tileID, tile := range live {
		var word uint64
		if tile != nil {
			word = tile[0]
		}
		table.insert(tileID, word)
	}
	return table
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

	// Overlay — append-only between folds, stored in flat pointer-free slabs
	// indexed by 1-based uint32 handles (0 = empty/nil). Slabs are
	// bump-allocated by the exclusive writer; entries/records are immutable
	// once published; termBytes interns each distinct term's canonical bytes
	// exactly once per window. Cursors are writer-private (readers navigate
	// only through the atomic uint32 tables and heads).
	termTable   exactSlots
	tileTable   exactSlots
	termEntries []primaryExactTermEntry
	tileEntries []primaryExactTileEntry
	termRecords exactRecords[primaryExactTermRecord]
	tileRecords exactRecords[primaryExactTileRecord]
	// Grow the byte arena independently of the fixed lookup tables.
	// An entry's offset never changes. Readers pin the old or the new
	// immutable prefix by loading one published slice header.
	termBytes atomic.Pointer[[]byte]

	termEntryN  int
	tileEntryN  int
	termRecordN int
	tileRecordN int
	termBytesN  int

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
	termEntryCount atomic.Uint32 // entries readers may visit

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

func (e *primaryExactEpoch) overlayAllocated() bool {
	return e != nil && e.termTable.slots() != 0
}

// The writer installs the tail once, before publishing a chain head
// that points into it. Readers following older heads only access first.
// Neither segment moves until the epoch is past the reclamation floor.
const primaryExactInitialRecords = 512

type exactRecords[T any] struct {
	first, tail []T
	limit       int
}

func (r *exactRecords[T]) reserve(n int) bool {
	if n >= r.limit {
		return false
	}
	if n >= len(r.first) && r.tail == nil {
		r.tail = make([]T, r.limit-len(r.first))
	}
	return true
}

func (r *exactRecords[T]) at(id uint32) *T {
	i := id - 1
	if i < uint32(len(r.first)) {
		return &r.first[i]
	}
	return &r.tail[i-uint32(len(r.first))]
}

// These arrays share an epoch lifetime. Keep them in one pointer-free
// allocation and retain the slice bounds used by the admission checks.
type primaryExactSlabs struct {
	termTable   [primaryExactOverlayTermTableSlots / 2]atomic.Uint32
	tileTable   [primaryExactOverlayTileTableSlots / 2]atomic.Uint32
	termEntries [primaryExactOverlayTermEntryCap]primaryExactTermEntry
	tileEntries [primaryExactOverlayTileEntryCap]primaryExactTileEntry
	termRecords [primaryExactInitialRecords]primaryExactTermRecord
	tileRecords [primaryExactInitialRecords]primaryExactTileRecord
	terms       [primaryExactInitialTermBytes]byte
}

// Readers gate access on the published record counts. Initialize the slice
// headers under the writer lock before publishing any entry or record.
func (e *primaryExactEpoch) ensureOverlayLocked() {
	if e.termTable.slots() != 0 {
		return
	}
	slab := new(primaryExactSlabs)
	e.termTable = slab.termTable[:]
	e.tileTable = slab.tileTable[:]
	e.termEntries = slab.termEntries[:]
	e.tileEntries = slab.tileEntries[:]
	e.termRecords = exactRecords[primaryExactTermRecord]{first: slab.termRecords[:], limit: primaryExactOverlayTermRecordCap}
	e.tileRecords = exactRecords[primaryExactTileRecord]{first: slab.tileRecords[:], limit: primaryExactOverlayTileRecordCap}
	e.initialTerms = slab.terms[:]
	e.termBytes.Store(&e.initialTerms)
}

func (e *primaryExactEpoch) dropOverlaySlabs() {
	e.termTable = nil
	e.tileTable = nil
	e.termEntries = nil
	e.tileEntries = nil
	e.termRecords = exactRecords[primaryExactTermRecord]{}
	e.tileRecords = exactRecords[primaryExactTileRecord]{}
	e.termBytes.Store(nil)
	e.initialTerms = nil
	e.termEntryN, e.tileEntryN = 0, 0
	e.termRecordN, e.tileRecordN = 0, 0
	e.termBytesN = 0
	e.termRecordCount.Store(0)
	e.tileRecordCount.Store(0)
	e.mayHaveRebase.Store(false)
	e.tileEntryCount.Store(0)
	e.termEntryCount.Store(0)
}

func (e *primaryExactEpoch) termRecordCap() int {
	if e != nil && e.termRecords.limit != 0 {
		return e.termRecords.limit
	}
	return primaryExactOverlayTermRecordCap
}

func (e *primaryExactEpoch) tileRecordCap() int {
	if e != nil && e.tileRecords.limit != 0 {
		return e.tileRecords.limit
	}
	return primaryExactOverlayTileRecordCap
}

func (e *primaryExactEpoch) termEntryCap() int {
	if e != nil && len(e.termEntries) != 0 {
		return len(e.termEntries)
	}
	return primaryExactOverlayTermEntryCap
}

func (e *primaryExactEpoch) tileEntryCap() int {
	if e != nil && len(e.tileEntries) != 0 {
		return len(e.tileEntries)
	}
	return primaryExactOverlayTileEntryCap
}

func (e *primaryExactEpoch) termTableCap() int {
	if e != nil && e.termTable.slots() != 0 {
		return e.termTable.slots()
	}
	return primaryExactOverlayTermTableSlots
}

func (e *primaryExactEpoch) tileTableCap() int {
	if e != nil && e.tileTable.slots() != 0 {
		return e.tileTable.slots()
	}
	return primaryExactOverlayTileTableSlots
}

// The single writer publishes a complete prefix before linking a new
// entry. Existing readers can finish using the previous allocation. A reset
// keeps the high-water capacity for subsequent folds.
func (e *primaryExactEpoch) internTerm(term []byte) {
	end := e.termBytesN + len(term)
	buf := e.termBytes.Load()
	if buf == nil || end > len(*buf) {
		size := primaryExactInitialTermBytes
		for size < end {
			size *= 2
		}
		grown := make([]byte, size)
		if buf != nil {
			copy(grown, (*buf)[:e.termBytesN])
		}
		copy(grown[e.termBytesN:], term)
		e.termBytes.Store(&grown)
	} else {
		copy((*buf)[e.termBytesN:], term)
	}
	e.termBytesN = end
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
	if e.termTable.slots() != 0 {
		clear(e.termTable)
		clear(e.tileTable)
		clear(e.termEntries[:e.termEntryN])
		clear(e.tileEntries[:e.tileEntryN])
	}
	e.termEntryN, e.tileEntryN = 0, 0
	e.termRecordN, e.tileRecordN = 0, 0
	e.termBytesN = 0
	e.termRecordCount.Store(0)
	e.tileRecordCount.Store(0)
	e.mayHaveRebase.Store(false)
	e.tileEntryCount.Store(0)
	e.termEntryCount.Store(0)
	clear(e.liveStorage.slots)
	e.liveStorage.count = 0
}

func (e *primaryExactEpoch) overlayEmpty() bool {
	return e.termRecordCount.Load() == 0 && e.tileRecordCount.Load() == 0
}

func (e *primaryExactEpoch) termBytesFor(
	entry *primaryExactTermEntry,
) []byte {
	end := entry.termOff + entry.termLen
	return (*e.termBytes.Load())[entry.termOff:end:end]
}

// lookupTermEntry is the reader-safe (index, term) probe: atomic loads,
// stopping at the first empty (0) slot. An entry published after the reader's
// snapshot carries only records the generation filter skips, so missing it is
// indistinguishable from seeing it. Returns the 1-based entry index (0 if absent).
func (e *primaryExactEpoch) lookupTermEntry(
	hash uint64, indexID uint32, term []byte,
) uint32 {
	if e.termTable.slots() == 0 {
		return primaryExactNilIdx
	}
	mask := uint32(e.termTable.slots() - 1)
	for at := uint32(hash) & mask; ; at = (at + 1) & mask {
		idx := e.termTable.load(at)
		if idx == primaryExactNilIdx {
			return primaryExactNilIdx
		}
		entry := &e.termEntries[idx-1]
		if entry.indexID == indexID &&
			int(entry.termLen) == len(term) &&
			bytes.Equal(e.termBytesFor(entry), term) {
			return idx
		}
	}
}

func (e *primaryExactEpoch) lookupTileEntry(
	tileID uint32,
) uint32 {
	if e.tileTable.slots() == 0 {
		return primaryExactNilIdx
	}
	mask := uint32(e.tileTable.slots() - 1)
	for at := primaryExactTileSlotHash(tileID) & mask; ; at = (at + 1) & mask {
		idx := e.tileTable.load(at)
		if idx == primaryExactNilIdx {
			return primaryExactNilIdx
		}
		if e.tileEntries[idx-1].tileID == tileID {
			return idx
		}
	}
}

// reserveTermEntry returns the 1-based entry index for (indexID, term),
// publishing a fresh one (zero head) if the window has not touched the pair
// yet. ok is false on overlay pressure — entry slab, table load factor, or
// intern arena exhausted — and the caller escalates to a fold. Publishing
// during the fallible prepare step is safe: a zero-head entry is semantically
// absent.
func (e *primaryExactEpoch) reserveTermEntry(
	hash uint64, indexID uint32, term []byte,
) (entryIdx uint32, ok bool) {
	e.ensureOverlayLocked()
	if idx := e.lookupTermEntry(hash, indexID, term); idx != primaryExactNilIdx {
		return idx, true
	}
	if e.termEntryN >= len(e.termEntries) ||
		e.termEntryN >= e.termTable.slots()/4 ||
		len(term) > primaryExactOverlayTermBytesCap-e.termBytesN {
		return primaryExactNilIdx, false
	}
	entryIdx = uint32(e.termEntryN + 1)
	entry := &e.termEntries[e.termEntryN]
	e.termEntryN++
	off := e.termBytesN
	e.internTerm(term)
	*entry = primaryExactTermEntry{
		termOff: uint32(off),
		termLen: uint32(len(term)), indexID: indexID,
	}
	mask := uint32(e.termTable.slots() - 1)
	at := uint32(hash) & mask
	for e.termTable.load(at) != primaryExactNilIdx {
		at = (at + 1) & mask
	}
	e.termTable.fill(at, entryIdx)
	e.termEntryCount.Store(entryIdx)
	return entryIdx, true
}

func (e *primaryExactEpoch) reserveTileEntry(
	tileID uint32,
) (entryIdx uint32, ok bool) {
	e.ensureOverlayLocked()
	if idx := e.lookupTileEntry(tileID); idx != primaryExactNilIdx {
		return idx, true
	}
	if e.tileEntryN >= len(e.tileEntries) ||
		e.tileEntryN >= e.tileTable.slots()/4 {
		return primaryExactNilIdx, false
	}
	entryIdx = uint32(e.tileEntryN + 1)
	entry := &e.tileEntries[e.tileEntryN]
	e.tileEntryN++
	e.tileEntryCount.Store(uint32(e.tileEntryN))
	*entry = primaryExactTileEntry{tileID: tileID}
	mask := uint32(e.tileTable.slots() - 1)
	at := primaryExactTileSlotHash(tileID) & mask
	for e.tileTable.load(at) != primaryExactNilIdx {
		at = (at + 1) & mask
	}
	e.tileTable.fill(at, entryIdx)
	return entryIdx, true
}

// allocTermRecord bump-allocates one 1-based record index; false means overlay
// pressure. Records are unreachable until a chain head is stored, so a failed
// mutation's prepare unwinds by restoring the cursor.
func (e *primaryExactEpoch) allocTermRecord() (uint32, bool) {
	e.ensureOverlayLocked()
	if !e.termRecords.reserve(e.termRecordN) {
		return primaryExactNilIdx, false
	}
	e.termRecordN++
	return uint32(e.termRecordN), true
}

func (e *primaryExactEpoch) allocTileRecord() (uint32, bool) {
	e.ensureOverlayLocked()
	if !e.tileRecords.reserve(e.tileRecordN) {
		return primaryExactNilIdx, false
	}
	e.tileRecordN++
	return uint32(e.tileRecordN), true
}

// rebaseFloor returns the generation of the newest rebase of tile ≤ atGen,
// or 0 when none: the threshold below which the fold base and older term
// records are voided for this tile.
func (e *primaryExactEpoch) rebaseFloor(tileID uint32, atGen uint64) uint64 {
	entryIdx := e.lookupTileEntry(tileID)
	if entryIdx == primaryExactNilIdx {
		return 0
	}
	return e.rebaseFrom(e.tileEntries[entryIdx-1].head.Load(), atGen)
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
			for recIdx := e.tileEntries[entryIdx-1].head.Load(); recIdx != primaryExactNilIdx; {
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
		return epoch
	}
	return newPrimaryExactEpoch(indexCount)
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

// pendingTermHead resolves an entry's effective 1-based chain head index when
// a prepared but not yet installed record set is in flight (the canonical
// mutation lane folds inside the same transaction that will publish the
// records, so its fold must see them before the install links them).
func pendingTermHead(
	epoch *primaryExactEpoch, pending *primaryExactPrepared, entryIdx uint32,
) uint32 {
	if pending != nil {
		for i := range pending.termLinks {
			if pending.termLinks[i].entryIdx == entryIdx {
				return pending.termLinks[i].headIdx
			}
		}
	}
	return epoch.termEntries[entryIdx-1].head.Load()
}

func pendingTileHead(
	epoch *primaryExactEpoch, pending *primaryExactPrepared, entryIdx uint32,
) uint32 {
	if pending != nil {
		for i := range pending.tileLinks {
			if pending.tileLinks[i].entryIdx == entryIdx {
				return pending.tileLinks[i].headIdx
			}
		}
	}
	return epoch.tileEntries[entryIdx-1].head.Load()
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
	byIndex []map[string]map[uint32]uint64,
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
			entry := &epoch.tileEntries[i]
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
	byIndex = make([]map[string]map[uint32]uint64, len(epoch.exact))
	for indexID := range epoch.exact {
		terms := make(map[string]map[uint32]uint64)
		byIndex[indexID] = terms
		for leafAt := range epoch.exact[indexID].leaves {
			it := epoch.exact[indexID].leaves[leafAt].view.Ordered()
			for {
				key, match, ok := it.Next()
				if !ok {
					break
				}
				tiles := terms[string(key)]
				wasNil := tiles == nil
				emitted := false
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
					if tiles == nil {
						tiles = make(map[uint32]uint64)
					}
					tiles[tileID] |= mask.Bits
					emitted = true
				}
				if emitted && wasNil {
					terms[string(key)] = tiles
				}
			}
		}
	}
	if epoch.termRecordCount.Load() != 0 ||
		pending != nil && pending.termRecordsAdded != 0 {
		// seenTiles is per-entry newest-wins scratch; entries are the exact
		// set of touched (index, term) pairs, so this pass is O(window).
		var seenTileStack [16]uint32
		seenTileCount := 0
		var seenTiles map[uint32]struct{}
		for i := 0; i < epoch.termEntryN; i++ {
			entryIdx := uint32(i + 1)
			entry := &epoch.termEntries[i]
			terms := byIndex[entry.indexID]
			termBytes := epoch.termBytesFor(entry)
			var ownedTerm string
			seenTileCount = 0
			if seenTiles != nil {
				clear(seenTiles)
			}
			for recIdx := pendingTermHead(epoch, pending, entryIdx); recIdx != primaryExactNilIdx; {
				record := epoch.termRecords.at(recIdx)
				recIdx = record.next
				if record.gen > atGen {
					continue
				}
				seen := false
				if seenTileCount <= len(seenTileStack) {
					for j := 0; j < seenTileCount; j++ {
						if seenTileStack[j] == record.tileID {
							seen = true
							break
						}
					}
					if !seen {
						if seenTileCount < len(seenTileStack) {
							seenTileStack[seenTileCount] = record.tileID
							seenTileCount++
						} else {
							if seenTiles == nil {
								seenTiles = make(map[uint32]struct{}, len(seenTileStack)*2)
							}
							for j := 0; j < len(seenTileStack); j++ {
								seenTiles[seenTileStack[j]] = struct{}{}
							}
							seenTiles[record.tileID] = struct{}{}
							seenTileCount = len(seenTileStack) + 1
						}
					}
				} else {
					if _, ok := seenTiles[record.tileID]; ok {
						seen = true
					} else {
						seenTiles[record.tileID] = struct{}{}
					}
				}
				if seen {
					continue
				}
				if dropTile(record.tileID) {
					continue
				}
				bits := record.bits
				if record.gen < rebaseFloorAt(record.tileID) {
					bits = 0 // pre-rebase record: superseded slot assignment
				}
				tiles := terms[string(termBytes)]
				if bits == 0 {
					if tiles != nil {
						delete(tiles, record.tileID)
						if len(tiles) == 0 {
							delete(terms, string(termBytes))
						}
					}
					continue
				}
				if tiles == nil {
					tiles = make(map[uint32]uint64)
					if ownedTerm == "" && len(termBytes) != 0 {
						ownedTerm = string(termBytes)
					}
					terms[ownedTerm] = tiles
				}
				tiles[record.tileID] = bits
			}
		}
	}
	applyTermOverride := func(bucket storeio.BucketID, contribution []exactBucketIndexContribution) {
		for indexID := range contribution {
			terms := byIndex[indexID]
			contrib := &contribution[indexID]
			for termID := range contrib.masks {
				masks := contrib.masks[termID]
				termBytes := contrib.termBytes(uint16(termID))
				tiles, ok := terms[string(termBytes)]
				if !ok {
					tiles = make(map[uint32]uint64, 1)
					terms[string(termBytes)] = tiles
				}
				for quadrant := uint32(0); quadrant < 4; quadrant++ {
					if masks[quadrant] != 0 {
						tiles[uint32(bucket)<<2|quadrant] |= masks[quadrant]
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
	for indexID := range byIndex {
		for term, tiles := range byIndex[indexID] {
			if len(tiles) == 0 {
				delete(byIndex[indexID], term)
			}
		}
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
			byIndex[indexID], live, fresh.live,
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

// primaryExactFoldPlan is one touched (index, term)'s dirty classification
// inside a dirty fold: its resolved overlay tiles (a range in the fold's
// tile slab), where the term lives in the base leaf set, and whether its
// giant status lets the fold patch stripes instead of re-cutting a run.
type primaryExactFoldPlan struct {
	entryIdx    uint32
	term        []byte
	routeHash   uint64
	overlayLo   int
	overlayHi   int
	homeLeaf    int // last leaf ≤ (term, 0); -1 before every leaf
	pieceLo     int // first leaf whose firstKey == term, -1 when none
	pieceHi     int
	newPostings int // overlay postings without a matching base tile
	giantBefore bool
	giantNow    bool
	presentNow  bool
	stripePatch bool // giantBefore && giantNow: touch only stripes
}

// prepareDirtyPrimaryExactFold is the checkpoint fold on its hot path:
// it resolves base+overlay through the read rule at atGen and re-encodes
// ONLY the leaves whose content the window's records can have changed —
// dirty rule-1 runs, or single touched stripes of a term that is giant on
// both sides of the window — carrying every other leaf forward by reference
// (bytes, admitted view with the live lookup rebound, durable page ref).
// Cut-boundary locality makes the splice byte-exact:
// cutting the whole final content and cutting only the dirty runs/stripes
// produce the same leaf set, and the rebuild-identity tests enforce it
// against the bulk-build oracle. pending exposes the canonical mutation
// lane's prepared-but-unlinked records; a rebase anywhere in the window
// escalates to the full fold (a rebase voids base postings of terms that
// received no record, which per-term dirty tracking cannot see).
func (c *Table) prepareDirtyPrimaryExactFold(
	atGen, baseGen uint64, pending *primaryExactPrepared,
) (primaryExactPrepared, error) {
	return c.prepareDirtyPrimaryExactFoldOf(c.primaryEpoch, atGen, baseGen, pending)
}

// prepareDirtyPrimaryExactFoldOf is prepareDirtyPrimaryExactFold over an
// explicit source epoch.
func (c *Table) prepareDirtyPrimaryExactFoldOf(
	epoch *primaryExactEpoch, atGen, baseGen uint64, pending *primaryExactPrepared,
) (primaryExactPrepared, error) {
	if epoch.mayHaveRebase.Load() {
		for i := range epoch.tileEntryN {
			if epoch.rebaseFrom(pendingTileHead(epoch, pending, uint32(i+1)), atGen) != 0 {
				return c.prepareFoldedPrimaryExactOf(epoch, atGen, baseGen, nil, nil, nil, pending)
			}
		}
	}
	fresh := c.takePrimaryExactEpochLocked(len(epoch.exact))
	fresh.baseGen = baseGen
	if err := c.foldLiveTable(epoch, fresh, atGen, pending); err != nil {
		return primaryExactPrepared{}, err
	}
	budget := storeio.IndexTermLeafPackCutBudget(uint32(c.options.MaxPageSize))

	for indexID := range epoch.exact {
		resident := &epoch.exact[indexID]
		entries := slices.Grow(c.foldEntryScratch[:0], min(epoch.termEntryN, 16))
		for i := 0; i < epoch.termEntryN; i++ {
			entryIdx := uint32(i + 1)
			entry := &epoch.termEntries[i]
			if entry.indexID != uint32(indexID) {
				continue
			}
			has := false
			for recIdx := pendingTermHead(epoch, pending, entryIdx); recIdx != primaryExactNilIdx; recIdx = epoch.termRecords.at(recIdx).next {
				if epoch.termRecords.at(recIdx).gen <= atGen {
					has = true
					break
				}
			}
			if has {
				entries = append(entries, entryIdx)
			}
		}
		c.foldEntryScratch = entries
		out := fresh.exact[indexID].leaves[:0]
		if len(entries) == 0 {
			// Quiet index: carry every leaf, rebinding the admitted views to
			// this epoch's live table (containment holds — no record means no
			// posting of these leaves changed liveness, see WithLive).
			for at := range resident.leaves {
				leaf := resident.leaves[at]
				leaf.view = leaf.view.WithLive(fresh.foldLookup)
				out = append(out, leaf)
			}
			fresh.exact[indexID].leaves = out
			continue
		}
		slices.SortFunc(entries, func(a, b uint32) int {
			return bytes.Compare(
				epoch.termBytesFor(&epoch.termEntries[a-1]),
				epoch.termBytesFor(&epoch.termEntries[b-1]),
			)
		})
		var err error
		out, err = c.foldDirtyIndex(
			epoch, fresh, resident, entries, atGen, pending, budget, out,
		)
		if err != nil {
			return primaryExactPrepared{}, err
		}
		fresh.exact[indexID].leaves = out
	}
	return primaryExactPrepared{active: true, epoch: fresh, gen: baseGen}, nil
}

// foldLiveTable produces the fresh epoch's flat live table: the previous
// table's slots copied verbatim into epoch-owned storage, patched with the
// newest tile record ≤ atGen per touched tile. Growth pressure falls back to a
// full re-insert into a larger table. Zero per-tile heap allocations and zero
// GC pointers.
func (c *Table) foldLiveTable(
	epoch, fresh *primaryExactEpoch, atGen uint64,
	pending *primaryExactPrepared,
) error {
	changed := c.foldChangedTiles[:0]
	for i := 0; i < epoch.tileEntryN; i++ {
		entryIdx := uint32(i + 1)
		entry := &epoch.tileEntries[i]
		for recIdx := pendingTileHead(epoch, pending, entryIdx); recIdx != primaryExactNilIdx; {
			record := epoch.tileRecords.at(recIdx)
			recIdx = record.next
			if record.gen <= atGen {
				changed = append(changed, primaryExactProbeTile{
					tileID: entry.tileID, bits: record.live,
				})
				break
			}
		}
	}
	c.foldChangedTiles = changed
	c.installPatchedLiveTable(epoch.live, fresh, changed)
	return nil
}

// installPatchedLiveTable gives fresh an epoch-owned copy of old (nil is
// empty) with changed patched in: one memcpy plus O(changed) when the table
// does not need to grow.
func (c *Table) installPatchedLiveTable(
	old *primaryLiveTable, fresh *primaryExactEpoch,
	changed []primaryExactProbeTile,
) {
	oldSlots := 0
	oldCount := 0
	if old != nil {
		oldSlots = len(old.slots)
		oldCount = old.count
	}
	need := oldSlots
	if need == 0 {
		need = 8
	}
	// Overwrites and absent tombstones need no slots. Check only when
	// the conservative upper bound would force allocation and rehashing.
	if oldCount+len(changed) > need/2 {
		count := oldCount
		for _, tile := range changed {
			if tile.bits == 0 {
				continue
			}
			if _, present := old.lookupWord(tile.tileID); !present {
				count++
			}
		}
		need = max(need, primaryLiveSlots(count))
	}
	if cap(fresh.liveStorage.slots) < need {
		fresh.liveStorage.slots = make([]primaryLiveTableSlot, need)
	} else {
		fresh.liveStorage.slots = fresh.liveStorage.slots[:need]
	}
	fresh.liveStorage.count = 0
	fresh.live = &fresh.liveStorage
	if fresh.foldLookup == nil {
		fresh.foldLookup = fresh.liveStorage.lookup
		fresh.foldAdmit = fresh.liveStorage.admitLookup(new([storeio.TermPostingTileChunks]uint64))
	}
	if need == oldSlots {
		copy(fresh.liveStorage.slots, old.slots)
		fresh.liveStorage.count = oldCount
	} else {
		clear(fresh.liveStorage.slots)
		if old != nil {
			for at := range old.slots {
				slot := &old.slots[at]
				if !slot.occupied {
					continue
				}
				fresh.liveStorage.insert(slot.tileID, slot.word)
			}
		}
	}
	for i := range changed {
		fresh.liveStorage.patch(changed[i].tileID, changed[i].bits)
	}
}

// foldDirtyIndex splices one physical index: dirty rule-1 runs are re-cut
// from merged base+overlay content, still-giant terms with touched stripes
// are patched stripe by stripe, and everything else carries forward.
func (c *Table) foldDirtyIndex(
	epoch, fresh *primaryExactEpoch,
	resident *primaryExactResident,
	entries []uint32,
	atGen uint64,
	pending *primaryExactPrepared,
	budget int,
	out []primaryExactLeaf,
) ([]primaryExactLeaf, error) {
	leaves := resident.leaves

	// Resolve every touched term's overlay tiles into one shared slab
	// (sorted ascending, newest record ≤ atGen wins; no rebase exists in a
	// dirty window) and classify the term against the base.
	// A record may overwrite an older version of the same tile. Bound
	// initial growth by both the observed window and a modest tile count,
	// leaving the append path free to grow for larger sparse workloads.
	hint := min(epoch.termRecordN, 1024, len(entries)*fresh.live.count)
	overlaySlab := slices.Grow(c.foldTileScratch[:0], hint)
	plans := slices.Grow(c.foldPlanScratch[:0], len(entries))
	for _, entryIdx := range entries {
		entry := &epoch.termEntries[entryIdx-1]
		term := epoch.termBytesFor(entry)
		lo := len(overlaySlab)
		for recIdx := pendingTermHead(epoch, pending, entryIdx); recIdx != primaryExactNilIdx; {
			record := epoch.termRecords.at(recIdx)
			recIdx = record.next
			if record.gen > atGen {
				continue
			}
			at, hi := lo, len(overlaySlab)
			for at < hi {
				mid := int(uint(at+hi) >> 1)
				if overlaySlab[mid].tileID < record.tileID {
					at = mid + 1
				} else {
					hi = mid
				}
			}
			if at < len(overlaySlab) && overlaySlab[at].tileID == record.tileID {
				continue
			}
			overlaySlab = append(overlaySlab, primaryExactProbeTile{})
			copy(overlaySlab[at+1:], overlaySlab[at:])
			overlaySlab[at] = primaryExactProbeTile{
				tileID: record.tileID, bits: record.bits,
			}
		}
		plan := primaryExactFoldPlan{
			entryIdx: entryIdx, term: term,
			routeHash: storeio.IndexTermRouteHash(c.storeID, term),
			overlayLo: lo, overlayHi: len(overlaySlab),
		}
		if err := c.classifyFoldPlan(leaves, &plan, overlaySlab, budget); err != nil {
			return nil, err
		}
		plans = append(plans, plan)
	}
	c.foldTileScratch = overlaySlab
	c.foldPlanScratch = plans
	defer clear(plans)
	return c.foldDirtyPlans(fresh, leaves, plans, overlaySlab, budget, out)
}

// foldDirtyPlans splices one physical index from its classified touched
// terms: plans in ascending term order, each naming its absolute overlay
// tiles in overlaySlab (ascending tile order; zero bits remove the posting).
func (c *Table) foldDirtyPlans(
	fresh *primaryExactEpoch,
	leaves []primaryExactLeaf,
	plans []primaryExactFoldPlan,
	overlaySlab []primaryExactProbeTile,
	budget int,
	out []primaryExactLeaf,
) ([]primaryExactLeaf, error) {
	if len(leaves) == 0 {
		// Empty base: the whole index is one dirty run built from overlay
		// content alone.
		return c.foldRebuildRange(
			fresh, leaves, 0, 0, plans, overlaySlab, budget, out,
		)
	}

	// Run decomposition: runs[i] is the leaf position starting run i.
	runs := c.foldRunScratch[:0]
	for at := range leaves {
		if primaryExactRunHead(leaves, at) {
			runs = append(runs, at)
		}
	}
	c.foldRunScratch = runs
	runOfLeaf := func(leafAt int) int {
		lo, hi := 0, len(runs)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if runs[mid] <= leafAt {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		return lo - 1
	}

	// Mark dirty runs. A stripe-patchable term dirties nothing here; every
	// other touched term dirties the run containing its position, and a
	// deleted rule-1 cut term additionally dirties the previous run (its
	// wall falls, so the two runs' contents re-cut as one).
	dirty := slices.Grow(c.foldDirtyRunScratch[:0], len(runs))[:len(runs)]
	clear(dirty)
	c.foldDirtyRunScratch = dirty
	for at := range plans {
		plan := &plans[at]
		if plan.stripePatch {
			continue
		}
		home := plan.homeLeaf
		if plan.pieceLo >= 0 {
			home = plan.pieceLo
		}
		if home < 0 {
			home = 0
		}
		run := runOfLeaf(home)
		dirty[run] = true
		if storeio.IndexTermLeafRunCut(plan.routeHash) && !plan.presentNow &&
			run > 0 {
			dirty[run-1] = true
		}
	}

	// Splice: walk runs in order; carry clean runs (patching still-giant
	// touched stripes in place), re-cut dirty ones. Consecutive dirty runs
	// re-cut as one range: the wall between them may have fallen, and the
	// cutter must then continue the left run's last leaf into the right
	// run's terms exactly as a cut of the whole content would.
	for runAt := 0; runAt < len(runs); runAt++ {
		runStart := runs[runAt]
		if dirty[runAt] {
			for runAt+1 < len(runs) && dirty[runAt+1] {
				runAt++
			}
		}
		runEnd := len(leaves)
		if runAt+1 < len(runs) {
			runEnd = runs[runAt+1]
		}
		if !dirty[runAt] {
			var err error
			out, err = c.foldCarryRun(
				fresh, leaves, runStart, runEnd, plans, overlaySlab,
				budget, out,
			)
			if err != nil {
				return nil, err
			}
			continue
		}
		var err error
		out, err = c.foldRebuildRange(
			fresh, leaves, runStart, runEnd, plans, overlaySlab,
			budget, out,
		)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// classifyFoldPlan locates plan's term in the fold base and derives its
// merged posting count and giant status. plan.term, routeHash and the overlay
// range must be set.
func (c *Table) classifyFoldPlan(
	leaves []primaryExactLeaf, plan *primaryExactFoldPlan,
	overlaySlab []primaryExactProbeTile, budget int,
) error {
	plan.homeLeaf, plan.pieceLo, plan.pieceHi = -1, -1, -1
	term := plan.term
	if len(leaves) != 0 {
		plan.homeLeaf = primaryExactLeafAt(leaves, term, 0)
		scan := plan.homeLeaf
		if scan < 0 {
			scan = 0
		}
		for at := scan; at < len(leaves) && at <= scan+1; at++ {
			if bytes.Equal(leaves[at].firstKey, term) {
				plan.pieceLo = at
				break
			}
		}
		if plan.pieceLo >= 0 {
			plan.pieceHi = plan.pieceLo
			for plan.pieceHi < len(leaves) &&
				bytes.Equal(leaves[plan.pieceHi].firstKey, term) {
				plan.pieceHi++
			}
			plan.giantBefore = leaves[plan.pieceLo].piece
		}
	}
	baseCount, err := c.foldBaseTermPostingCount(leaves, plan)
	if err != nil {
		return err
	}
	mergedCount := baseCount
	probe := &c.foldProbe
	probe.leaf = -1
	for at := plan.overlayLo; at < plan.overlayHi; at++ {
		baseBits, bitsErr := probe.bits(
			leaves, plan, overlaySlab[at].tileID,
		)
		if bitsErr != nil {
			return bitsErr
		}
		if baseBits != 0 && overlaySlab[at].bits == 0 {
			mergedCount--
		} else if baseBits == 0 && overlaySlab[at].bits != 0 {
			mergedCount++
			plan.newPostings++
		}
	}
	plan.presentNow = mergedCount > 0
	plan.giantNow = storeio.IndexTermLeafGiant(
		storeio.IndexTermLeafEstimateChunk0TermBytes(
			len(term), mergedCount,
		), budget,
	)
	plan.stripePatch = plan.giantBefore && plan.giantNow
	return nil
}

// foldBaseTermPostingCount counts the term's base tile-postings: the sum of
// its stripe pieces' posting counts (piece leaves are single-term, so their
// posting count is the term's), or its packed match length in the one leaf
// that can hold it.
func (c *Table) foldBaseTermPostingCount(
	leaves []primaryExactLeaf, plan *primaryExactFoldPlan,
) (int, error) {
	if plan.giantBefore {
		count := 0
		for at := plan.pieceLo; at < plan.pieceHi; at++ {
			count += leaves[at].view.PostingLen()
		}
		return count, nil
	}
	at := plan.pieceLo
	if at < 0 {
		at = plan.homeLeaf
	}
	if at < 0 {
		return 0, nil
	}
	match, found := leaves[at].view.LookupRecord(
		storeio.IndexTermKeyRecord{
			RouteHash: plan.routeHash, Canonical: plan.term,
		},
	)
	if !found {
		return 0, nil
	}
	return match.Len(), nil
}

// foldBaseProbe reads one term's base posting bits for ascending tiles, so a
// fold passes over each touched leaf once however many of its tiles changed.
type foldBaseProbe struct {
	it     storeio.IndexTermLeafAggregateIterator
	leaf   int // leaf that it reads, -1 before the first
	tile   uint32
	mask   storeio.TermPostingMask
	loaded bool // tile and mask hold an unconsumed posting
}

func (p *foldBaseProbe) bits(
	leaves []primaryExactLeaf, plan *primaryExactFoldPlan, tileID uint32,
) (uint64, error) {
	at := -1
	if plan.giantBefore {
		at = primaryExactLeafAt(
			leaves[plan.pieceLo:plan.pieceHi], plan.term, tileID,
		)
		if at >= 0 {
			at += plan.pieceLo
		}
	} else if plan.pieceLo >= 0 {
		at = plan.pieceLo
	} else if plan.homeLeaf >= 0 {
		at = plan.homeLeaf
	}
	if at < 0 {
		return 0, nil
	}
	if at != p.leaf {
		match, found := leaves[at].view.LookupRecord(storeio.IndexTermKeyRecord{
			RouteHash: plan.routeHash, Canonical: plan.term,
		})
		if !found {
			return 0, nil
		}
		p.leaf = at
		p.it = match.MaskIterator()
		p.tile, p.mask, p.loaded = p.it.Seek(tileID)
	} else if p.loaded && p.tile < tileID {
		p.tile, p.mask, p.loaded = p.it.Seek(tileID)
	}
	if !p.loaded || p.tile != tileID {
		return 0, nil
	}
	if p.mask.Chunk != 0 {
		return 0, storeio.ErrPrimaryExactIndexCorrupt
	}
	return p.mask.Bits, nil
}

// foldCarryRun copies one clean run's leaves into the fresh epoch, patching
// the stripe pieces of still-giant touched terms in place. Untouched leaves
// keep their encoded bytes and durable refs; only rebuilt stripe pieces are
// fresh.
func (c *Table) foldCarryRun(
	fresh *primaryExactEpoch,
	leaves []primaryExactLeaf,
	runStart, runEnd int,
	plans []primaryExactFoldPlan,
	overlaySlab []primaryExactProbeTile,
	budget int,
	out []primaryExactLeaf,
) ([]primaryExactLeaf, error) {
	at := runStart
	for at < runEnd {
		leaf := &leaves[at]
		plan := foldStripePlanFor(plans, leaf, at)
		if plan == nil {
			carried := *leaf
			carried.view = carried.view.WithLive(fresh.foldLookup)
			out = append(out, carried)
			at++
			continue
		}
		var err error
		out, err = c.foldPatchGiantTerm(
			fresh, leaves, plan, overlaySlab, budget, out,
		)
		if err != nil {
			return nil, err
		}
		at = plan.pieceHi
	}
	return out, nil
}

// foldStripePlanFor returns the stripe-patch plan owning leaf at, if any.
func foldStripePlanFor(
	plans []primaryExactFoldPlan, leaf *primaryExactLeaf, at int,
) *primaryExactFoldPlan {
	if !leaf.piece {
		return nil
	}
	for i := range plans {
		if plans[i].stripePatch && at >= plans[i].pieceLo &&
			at < plans[i].pieceHi {
			return &plans[i]
		}
	}
	return nil
}

const (
	primaryExactFoldPoolMaxPostings = 65536   // ~6.5 MiB worst-case (104 B/posting)
	primaryExactFoldPoolMaxTerms    = 16384   // ~896 KiB worst-case (56 B/term)
	primaryExactFoldPoolMaxOffsets  = 16384   // ~128 KiB worst-case (8 B/offset)
	primaryExactFoldPoolMaxArena    = 4 << 20 // 4 MiB worst-case
)

type primaryExactFoldScratch struct {
	terms      []storeio.IndexTermLeafTerm
	postings   []storeio.IndexTermLeafPosting
	keyArena   []byte
	keyOffsets []int
}

// primaryExactFoldScratchSlot retains one reusable scratch slab across GC
// cycles so low GOGC (e.g. GOGC=25) does not wipe a sync.Pool between
// consecutive leaf splits and trigger multi-MB mallocgcLarge/madvise churn.
var primaryExactFoldScratchSlot atomic.Pointer[primaryExactFoldScratch]

func getPrimaryExactFoldScratch() *primaryExactFoldScratch {
	if p := primaryExactFoldScratchSlot.Swap(nil); p != nil {
		return p
	}
	return &primaryExactFoldScratch{}
}

func putPrimaryExactFoldScratch(sc *primaryExactFoldScratch) {
	if sc == nil {
		return
	}
	// Drop only individual oversized slices so GC reclaims peak buffers
	// without forcing every subsequent fold to reallocate all four slabs.
	if cap(sc.terms) > primaryExactFoldPoolMaxTerms {
		sc.terms = nil
	} else {
		if len(sc.terms) > 0 {
			clear(sc.terms)
		}
		sc.terms = sc.terms[:0]
	}
	// Every posting written by foldRebuildRange/foldPatchGiantTerm sets
	// Component=nil and Live=&primaryExactChunk0LiveSentinel (a package-level
	// sentinel), and TermPosting holds only value fields, so resetting len to 0
	// retains no heap objects and skips multi-MB memclr calls per leaf split.
	if cap(sc.postings) > primaryExactFoldPoolMaxPostings {
		sc.postings = nil
	} else {
		sc.postings = sc.postings[:0]
	}
	if cap(sc.keyArena) > primaryExactFoldPoolMaxArena {
		sc.keyArena = nil
	} else {
		sc.keyArena = sc.keyArena[:0]
	}
	if cap(sc.keyOffsets) > primaryExactFoldPoolMaxOffsets {
		sc.keyOffsets = nil
	} else {
		sc.keyOffsets = sc.keyOffsets[:0]
	}
	if sc.terms == nil && sc.postings == nil && sc.keyArena == nil && sc.keyOffsets == nil {
		return
	}
	primaryExactFoldScratchSlot.CompareAndSwap(nil, sc)
}

func growFoldCap(cur, need int) int {
	if cur*2 > need {
		return cur * 2
	}
	return need
}

// foldPatchGiantTerm re-emits one still-giant term's pieces: untouched
// stripes carry their leaves forward; touched stripes resolve base+overlay
// and re-cut through the same rule-2/rule-3 path the full cutter uses, so
// the piece set matches a from-scratch cut of the merged term byte for byte.
func (c *Table) foldPatchGiantTerm(
	fresh *primaryExactEpoch,
	leaves []primaryExactLeaf,
	plan *primaryExactFoldPlan,
	overlaySlab []primaryExactProbeTile,
	budget int,
	out []primaryExactLeaf,
) ([]primaryExactLeaf, error) {
	sc := getPrimaryExactFoldScratch()
	defer putPrimaryExactFoldScratch(sc)
	overlay := overlaySlab[plan.overlayLo:plan.overlayHi]
	pieceAt := plan.pieceLo
	oi := 0
	for pieceAt < plan.pieceLo || oi < len(overlay) || pieceAt < plan.pieceHi {
		// Select the next stripe present on either side.
		var stripe uint32
		haveBase := pieceAt < plan.pieceHi
		haveOverlay := oi < len(overlay)
		if !haveBase && !haveOverlay {
			break
		}
		baseStripe := uint32(0)
		if haveBase {
			baseStripe = storeio.IndexTermLeafStripe(leaves[pieceAt].firstTile)
		}
		overlayStripe := uint32(0)
		if haveOverlay {
			overlayStripe = storeio.IndexTermLeafStripe(overlay[oi].tileID)
		}
		switch {
		case haveBase && (!haveOverlay || baseStripe < overlayStripe):
			stripe = baseStripe
		case haveOverlay && (!haveBase || overlayStripe < baseStripe):
			stripe = overlayStripe
		default:
			stripe = baseStripe
		}
		basePieceEnd := pieceAt
		for basePieceEnd < plan.pieceHi &&
			storeio.IndexTermLeafStripe(leaves[basePieceEnd].firstTile) == stripe {
			basePieceEnd++
		}
		overlayEnd := oi
		for overlayEnd < len(overlay) &&
			storeio.IndexTermLeafStripe(overlay[overlayEnd].tileID) == stripe {
			overlayEnd++
		}
		if overlayEnd == oi {
			// Untouched stripe: carry its pieces byte-for-byte.
			for ; pieceAt < basePieceEnd; pieceAt++ {
				carried := leaves[pieceAt]
				carried.view = carried.view.WithLive(fresh.foldLookup)
				out = append(out, carried)
			}
			continue
		}
		// Touched stripe: merge base masks with the overlay's absolute tiles
		// and re-cut the stripe.
		postings := sc.postings[:0]
		stripeOverlay := overlay[oi:overlayEnd]
		soi := 0
		emit := func(tileID uint32, maskBits uint64) error {
			if _, ok := fresh.live.lookupWord(tileID); !ok {
				return storeio.ErrPrimaryExactIndexCorrupt
			}
			postings = append(postings, storeio.IndexTermLeafPosting{
				Posting: storeio.TermPosting{
					TileID: tileID,
					Rows:   uint16(bits.OnesCount64(maskBits)),
				},
				Live:       &primaryExactChunk0LiveSentinel,
				Chunk0Bits: maskBits, Chunk0Only: true,
			})
			return nil
		}
		for base := pieceAt; base < basePieceEnd; base++ {
			match, found := leaves[base].view.LookupRecord(
				storeio.IndexTermKeyRecord{
					RouteHash: plan.routeHash, Canonical: plan.term,
				},
			)
			if !found {
				return nil, storeio.ErrPrimaryExactIndexCorrupt
			}
			mi := match.MaskIterator()
			for {
				tileID, mask, more := mi.Next()
				if !more {
					break
				}
				if mask.Chunk != 0 {
					return nil, storeio.ErrPrimaryExactIndexCorrupt
				}
				for soi < len(stripeOverlay) &&
					stripeOverlay[soi].tileID < tileID {
					if stripeOverlay[soi].bits != 0 {
						if err := emit(
							stripeOverlay[soi].tileID, stripeOverlay[soi].bits,
						); err != nil {
							return nil, err
						}
					}
					soi++
				}
				if soi < len(stripeOverlay) &&
					stripeOverlay[soi].tileID == tileID {
					if stripeOverlay[soi].bits != 0 {
						if err := emit(
							stripeOverlay[soi].tileID, stripeOverlay[soi].bits,
						); err != nil {
							return nil, err
						}
					}
					soi++
					continue
				}
				if err := emit(tileID, mask.Bits); err != nil {
					return nil, err
				}
			}
		}
		for ; soi < len(stripeOverlay); soi++ {
			if stripeOverlay[soi].bits != 0 {
				if err := emit(
					stripeOverlay[soi].tileID, stripeOverlay[soi].bits,
				); err != nil {
					return nil, err
				}
			}
		}
		pieceAt = basePieceEnd
		oi = overlayEnd
		sc.postings = postings
		if len(postings) == 0 {
			continue // stripe emptied; its pieces drop
		}
		record, ok := storeio.OpenIndexTermKeyRecord(c.storeID, plan.term)
		if !ok {
			return nil, storeio.ErrPrimaryExactIndexCorrupt
		}
		term := storeio.IndexTermLeafTerm{Key: record, Postings: postings}
		var cutErr error
		out, cutErr = c.foldEmitCutLeaves(
			fresh, []storeio.IndexTermLeafTerm{term}, budget, out, true,
		)
		if cutErr != nil {
			return nil, cutErr
		}
	}
	return out, nil
}

// foldRebuildRange re-cuts one dirty run: the base terms of leaves
// [runStart, runEnd) merged with every touched term in the run's key range,
// streamed through the shared cutter and encoded fresh.
func (c *Table) foldRebuildRange(
	fresh *primaryExactEpoch,
	leaves []primaryExactLeaf,
	runStart, runEnd int,
	plans []primaryExactFoldPlan,
	overlaySlab []primaryExactProbeTile,
	budget int,
	out []primaryExactLeaf,
) ([]primaryExactLeaf, error) {
	// The run's touched terms: plans whose term falls inside
	// [firstKey(runStart), firstKey(runEnd)) — with open bounds at the
	// index's edges. Plans are entry-sorted, so this is one range scan.
	var lowKey, highKey []byte
	if runStart < len(leaves) && runStart > 0 {
		lowKey = leaves[runStart].firstKey
	}
	if runEnd < len(leaves) {
		highKey = leaves[runEnd].firstKey
	}
	planLo := 0
	for planLo < len(plans) && lowKey != nil &&
		bytes.Compare(plans[planLo].term, lowKey) < 0 {
		planLo++
	}
	planHi := planLo
	for planHi < len(plans) && (highKey == nil ||
		bytes.Compare(plans[planHi].term, highKey) < 0) {
		planHi++
	}
	runPlans := plans[planLo:planHi]

	// Scratch ceilings so the posting slab never reallocates mid-run (terms
	// hold sub-slices of it). The key arena MAY grow — prefix-compressed
	// keys can decompress past any cheap bound — so arena-sourced term keys
	// are rebound after the merge.
	maxPostings, maxTerms, maxKeyBytes := 0, 0, 0
	for at := runStart; at < runEnd; at++ {
		maxPostings += leaves[at].view.PostingLen()
		maxTerms += leaves[at].view.Len()
		maxKeyBytes += leaves[at].view.EncodedBytes()
	}
	for at := range runPlans {
		// Replaced and deleted tiles are already counted in the base.
		maxPostings += runPlans[at].newPostings
		maxTerms++
	}
	sc := getPrimaryExactFoldScratch()
	defer putPrimaryExactFoldScratch(sc)
	if cap(sc.postings) < maxPostings {
		sc.postings = make([]storeio.IndexTermLeafPosting, 0, growFoldCap(cap(sc.postings), maxPostings))
	}
	if cap(sc.terms) < maxTerms {
		sc.terms = make([]storeio.IndexTermLeafTerm, 0, growFoldCap(cap(sc.terms), maxTerms))
	}
	if cap(sc.keyArena) < maxKeyBytes {
		sc.keyArena = make([]byte, 0, growFoldCap(cap(sc.keyArena), maxKeyBytes))
	}
	if cap(sc.keyOffsets) < maxTerms {
		sc.keyOffsets = make([]int, 0, growFoldCap(cap(sc.keyOffsets), maxTerms))
	}
	terms := sc.terms[:0]
	postings := sc.postings[:0]
	keyArena := sc.keyArena[:0]
	keyOffsets := sc.keyOffsets[:0]

	if fresh.live == nil || len(fresh.live.slots) == 0 {
		return nil, storeio.ErrPrimaryExactIndexCorrupt
	}
	liveSlots := fresh.live.slots
	liveMask := uint32(len(liveSlots) - 1)
	appendLivePosting := func(tileID uint32, maskBits uint64) error {
		found := false
		for at := primaryExactTileSlotHash(tileID) & liveMask; ; at = (at + 1) & liveMask {
			slot := &liveSlots[at]
			if !slot.occupied {
				break
			}
			if slot.tileID == tileID {
				found = true
				break
			}
		}
		if !found {
			return storeio.ErrPrimaryExactIndexCorrupt
		}
		postings = append(postings, storeio.IndexTermLeafPosting{
			Posting: storeio.TermPosting{
				TileID: tileID,
				Rows:   uint16(bits.OnesCount64(maskBits)),
			},
			Live:       &primaryExactChunk0LiveSentinel,
			Chunk0Bits: maskBits, Chunk0Only: true,
		})
		return nil
	}
	emit := appendLivePosting

	// Base stream across the run's leaves; pieces of one term appear as
	// consecutive equal keys and merge into one posting run.
	baseLeaf := runStart
	var baseIt storeio.IndexTermLeafIterator
	var baseKey []byte
	var baseMatch storeio.IndexTermLeafMatch
	baseOK := false
	advance := func() {
		for {
			if baseOK {
				return
			}
			if baseLeaf >= runEnd {
				return
			}
			baseIt = leaves[baseLeaf].view.Ordered()
			baseLeaf++
			baseKey, baseMatch, baseOK = baseIt.Next()
			if baseOK {
				return
			}
		}
	}
	nextBase := func() {
		baseKey, baseMatch, baseOK = baseIt.Next()
		if !baseOK {
			advance()
		}
	}
	advance()
	pi := 0
	for baseOK || pi < len(runPlans) {
		cmp := 0
		switch {
		case !baseOK:
			cmp = 1
		case pi >= len(runPlans):
			cmp = -1
		default:
			cmp = bytes.Compare(baseKey, runPlans[pi].term)
		}
		var termBytes []byte
		var plan *primaryExactFoldPlan
		keyOffset := -1
		useBase := cmp <= 0
		if useBase {
			// The iterator's key scratch is overwritten by its next advance;
			// the arena copy survives (rebound below if the arena
			// reallocated) until the builder copies it out.
			keyOffset = len(keyArena)
			keyArena = append(keyArena, baseKey...)
			termBytes = keyArena[keyOffset:]
		} else {
			termBytes = runPlans[pi].term
		}
		if cmp >= 0 {
			plan = &runPlans[pi]
			if !useBase {
				termBytes = plan.term
			}
			pi++
		}
		var overlay []primaryExactProbeTile
		if plan != nil {
			overlay = overlaySlab[plan.overlayLo:plan.overlayHi]
		}
		postingStart := len(postings)
		oi := 0
		for useBase {
			// Consume every consecutive base piece of this term, merging the
			// overlay's absolute tiles in ascending order.
			mi := baseMatch.MaskIterator()
			for {
				tileID, mask, more := mi.Next()
				if !more {
					break
				}
				if mask.Chunk != 0 {
					return nil, storeio.ErrPrimaryExactIndexCorrupt
				}
				for oi < len(overlay) && overlay[oi].tileID < tileID {
					if overlay[oi].bits != 0 {
						if err := emit(
							overlay[oi].tileID, overlay[oi].bits,
						); err != nil {
							return nil, err
						}
					}
					oi++
				}
				if oi < len(overlay) && overlay[oi].tileID == tileID {
					if overlay[oi].bits != 0 {
						if err := emit(
							overlay[oi].tileID, overlay[oi].bits,
						); err != nil {
							return nil, err
						}
					}
					oi++
					continue
				}
				if err := emit(tileID, mask.Bits); err != nil {
					return nil, err
				}
			}
			nextBase()
			if !baseOK || !bytes.Equal(baseKey, termBytes) {
				break
			}
		}
		for ; oi < len(overlay); oi++ {
			if overlay[oi].bits != 0 {
				if err := emit(overlay[oi].tileID, overlay[oi].bits); err != nil {
					return nil, err
				}
			}
		}
		if len(postings) != postingStart {
			var record storeio.IndexTermKeyRecord
			if useBase {
				record = storeio.AdmittedIndexTermKeyRecord(c.storeID, termBytes)
			} else {
				var ok bool
				if record, ok = storeio.OpenIndexTermKeyRecord(c.storeID, termBytes); !ok {
					return nil, storeio.ErrPrimaryExactIndexCorrupt
				}
			}
			terms = append(terms, storeio.IndexTermLeafTerm{
				Key:      record,
				Postings: postings[postingStart:len(postings):len(postings)],
			})
			keyOffsets = append(keyOffsets, keyOffset)
		}
	}
	// Rebind arena-sourced keys: the arena may have reallocated while
	// growing, and the route hash is a pure function of the bytes, so only
	// the slice pointers need refreshing.
	for i := range terms {
		if keyOffsets[i] < 0 {
			continue
		}
		length := len(terms[i].Key.Canonical)
		terms[i].Key.Canonical = keyArena[keyOffsets[i] : keyOffsets[i]+length]
	}
	sc.terms = terms
	sc.postings = postings
	sc.keyArena = keyArena
	sc.keyOffsets = keyOffsets
	if len(terms) == 0 {
		return out, nil
	}
	// A byte-capped run may span many leaves. Retain the durable
	// identity of unchanged subdivisions, including after a cut shifts.
	// Keep the new view because it is bound to the new live-slot table.
	first := len(out)
	out, err := c.foldEmitCutLeaves(fresh, terms, budget, out, false)
	if err != nil {
		return nil, err
	}
	old := runStart
	for i := first; i < len(out) && old < runEnd; i++ {
		next := &out[i]
		for old < runEnd && (bytes.Compare(leaves[old].firstKey, next.firstKey) < 0 ||
			bytes.Equal(leaves[old].firstKey, next.firstKey) && leaves[old].firstTile < next.firstTile) {
			old++
		}
		if old < runEnd && leaves[old].piece == next.piece && bytes.Equal(leaves[old].encoded, next.encoded) {
			next.ref, next.member = leaves[old].ref, leaves[old].member
			old++
		}
	}
	return out, nil
}

// admitBuiltIndexLeaves makes folds check every index leaf they encode as if it
// came from disk. Tests set it; it takes half of an index fold's time.
var admitBuiltIndexLeaves = false

// foldEmitCutLeaves runs the shared cutter over a merged term sequence and
// encodes each emitted leaf into a fresh resident leaf (GC-owned bytes,
// admitted view, zero ref — the staging layer writes it durable).
// stripeOnly restricts the cutter to the giant-term stripe path so a patched
// stripe's pieces carry the piece flag exactly as a full cut would.
func (c *Table) foldEmitCutLeaves(
	fresh *primaryExactEpoch,
	terms []storeio.IndexTermLeafTerm,
	budget int,
	out []primaryExactLeaf,
	stripeOnly bool,
) ([]primaryExactLeaf, error) {
	// Online index building runs outside the writer lock. Only the
	// foreground fold, whose live table is epoch-owned, can borrow
	// the table's encoder.
	writer := fresh.live == &fresh.liveStorage
	admit, lookup := fresh.foldAdmit, fresh.foldLookup
	if !writer {
		admit = fresh.live.admitLookup(new([storeio.TermPostingTileChunks]uint64))
		lookup = fresh.live.lookup
	}
	emit := func(leafTerms []storeio.IndexTermLeafTerm, piece bool) error {
		var encoded []byte
		var err error
		if writer {
			encoded, err = c.foldLeafBuilder.AppendReusing(&fresh.spareLeaves, c.storeID, leafTerms)
		} else {
			encoded, err = storeio.AppendIndexTermLeaf(nil, c.storeID, leafTerms)
		}
		if err != nil {
			return err
		}
		if admitBuiltIndexLeaves {
			if _, err := storeio.OpenIndexTermLeaf(encoded, c.storeID, admit); err != nil {
				return err
			}
		}
		view, err := storeio.OpenBuiltIndexTermLeaf(encoded, c.storeID, lookup)
		if err != nil {
			return err
		}
		leaf, err := c.newPrimaryExactResidentLeaf(encoded, view, piece)
		leaf.writerOwned = writer
		if err != nil {
			return err
		}
		out = append(out, leaf)
		return nil
	}
	if stripeOnly {
		if err := storeio.CutGiantIndexTerm(&terms[0], budget, emit); err != nil {
			return nil, err
		}
		return out, nil
	}
	if err := storeio.CutIndexTermLeaves(terms, budget, emit); err != nil {
		return nil, err
	}
	return out, nil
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
