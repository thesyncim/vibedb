package durable

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
)

// The storage of an index epoch's write window: what the writer changed since
// the epoch's leaves were encoded, in memory and readable without a lock.
//
//	term entry  one (index, term), ordered by term within its index
//	posting     one tile of a term, linked to the term
//	record      the slots a posting holds as of one generation, newest first
//
// Everything lives in pointer-free chunks named by one-based uint32 handles, and
// a chunk never moves, so a window grows while snapshots read it. A lookup table
// that fills up is replaced by one of twice the size: a reader that loaded the
// old one finds everything its snapshot can see.

const (
	// The chunks a table with few waiting writes needs are one allocation.
	exactFirstChunk  = 512
	exactChunkShift  = 9
	exactChunkCount  = 13
	exactFirstSlots  = 2 * exactFirstChunk
	exactOrderLevels = 12

	// A recycled window keeps the chunks and tables up to these sizes, so
	// that the steady state of a small window allocates nothing.
	exactKeptChunks = 4
	exactKeptSlots  = 1 << 14
	exactKeptBytes  = 1 << 20

	// exactListedPostings is how many postings a term has before a table finds
	// them. A unique index never fills that table.
	exactListedPostings = 8

	// The window folds before it exceeds these. They bound the memory of a
	// window: Options.ResidentBytes lowers them, see exactWindowLimit.
	primaryExactOverlayTermRecordCap = 1 << 20
	primaryExactOverlayTileRecordCap = 1 << 19
	primaryExactOverlayTermEntryCap  = 1 << 20
	primaryExactOverlayTileEntryCap  = 1 << 18
	primaryExactOverlayTermBytesCap  = 64 << 20
	primaryExactInitialTermBytes     = 16 << 10
	// exactWindowRowBytes is about what one term record costs with its entry,
	// posting, term bytes and table slots.
	exactWindowRowBytes = 96
)

// exactChunks is a growing array: the first chunk holds exactFirstChunk
// elements and every later one as many as all before it. The writer installs a
// chunk before it publishes a handle into it.
type exactChunks[T any] struct {
	first []T
	more  [exactChunkCount - 1][]T
	limit int
}

func (r *exactChunks[T]) at(id uint32) *T {
	i := id - 1
	if i < uint32(len(r.first)) {
		return &r.first[i]
	}
	k := bits.Len32(i >> exactChunkShift)
	return &r.more[k-1][i-exactFirstChunk>>1<<k]
}

// reserve makes room for element n, counted from zero.
func (r *exactChunks[T]) reserve(n int) bool {
	if n >= r.limit {
		return false
	}
	if n >= len(r.first) {
		k := bits.Len32(uint32(n) >> exactChunkShift)
		if r.more[k-1] == nil {
			r.more[k-1] = make([]T, exactFirstChunk>>1<<k)
		}
	}
	return true
}

func (r *exactChunks[T]) trim() {
	clear(r.more[exactKeptChunks-1:])
}

// exactTable is an open-addressed table of handles with a power of two slots.
type exactTable struct{ slots []atomic.Uint32 }

func (t *exactTable) insert(hash, id uint32) {
	mask := uint32(len(t.slots) - 1)
	at := hash & mask
	for t.slots[at].Load() != primaryExactNilIdx {
		at = (at + 1) & mask
	}
	t.slots[at].Store(id)
}

// exactTableRef is the published table and the one its window starts with.
type exactTableRef struct {
	now     atomic.Pointer[exactTable]
	initial exactTable
}

func (r *exactTableRef) init(slots []atomic.Uint32) {
	r.initial.slots = slots
	r.now.Store(&r.initial)
}

func (r *exactTableRef) reset() {
	t := r.now.Load()
	if len(t.slots) > exactKeptSlots {
		t = &r.initial
		r.now.Store(t)
	}
	clear(t.slots)
}

// add enters handle id, the n-th of the table, and doubles the table when half
// of it is used. hashOf names the hash of a handle already in the table.
func (r *exactTableRef) add(hash, id uint32, n int, hashOf func(uint32) uint32) {
	t := r.now.Load()
	if 2*n > len(t.slots) {
		grown := &exactTable{slots: make([]atomic.Uint32, 2*len(t.slots))}
		for i := range t.slots {
			if old := t.slots[i].Load(); old != primaryExactNilIdx {
				grown.insert(hashOf(old), old)
			}
		}
		grown.insert(hash, id)
		r.now.Store(grown)
		return
	}
	t.insert(hash, id)
}

// primaryExactPosting is one tile of a term. The writer finds the postings of a
// term by tile, readers through the term's list.
type primaryExactPosting struct {
	tileID uint32
	entry  uint32
	next   uint32 // the term's posting before this one
	link   uint32 // the writer's place of this posting in a prepared mutation
	head   atomic.Uint32
}

// primaryExactSlabs are the first chunks and tables of a window, in one
// allocation without pointers.
type primaryExactSlabs struct {
	termTable    [exactFirstSlots]atomic.Uint32
	tileTable    [exactFirstSlots]atomic.Uint32
	postingTable [exactFirstSlots]atomic.Uint32
	termEntries  [exactFirstChunk]primaryExactTermEntry
	postings     [exactFirstChunk]primaryExactPosting
	tileEntries  [exactFirstChunk]primaryExactTileEntry
	termRecords  [exactFirstChunk]primaryExactTermRecord
	tileRecords  [exactFirstChunk]primaryExactTileRecord
	towers       [exactFirstChunk]atomic.Uint32
	terms        [primaryExactInitialTermBytes]byte
}

// exactOrder is a skip list over the terms of one index. finger is where
// the last term went in, and before the entries in front of it, so that a run of
// ascending terms does not search from the top.
type exactOrder struct {
	heads  [exactOrderLevels]atomic.Uint32
	finger uint32
	before [exactOrderLevels]uint32
}

// exactOrdering brings the terms into order when a fold or a range read asks
// for them. They come in no order, and to find the place of each as it arrives
// would keep the writer busy with a list that most of its rows never need.
type exactOrdering struct {
	arrived atomic.Uint32 // entries that the writer has published
	done    atomic.Uint32 // those of them in the lists
	mu      sync.Mutex    // held to change the lists
	batch   []exactArrival
}

type exactArrival struct {
	front       uint64 // the term's first bytes
	id, indexID uint32
}

// exactWindowMost is the most term records of any window. Tests lower it.
var exactWindowMost int64 = primaryExactOverlayTermRecordCap

// exactWindowLimit is how many term records a window of a table with that much
// resident memory may hold.
func exactWindowLimit(residentBytes int64) int {
	return int(min(max(residentBytes/4/exactWindowRowBytes, 8192), exactWindowMost))
}

func (e *primaryExactEpoch) overlayAllocated() bool {
	return e != nil && e.termTable.now.Load() != nil
}

// ensureOverlayLocked installs the window's first storage before the writer
// publishes an entry. Readers look at the record counts first.
func (e *primaryExactEpoch) ensureOverlayLocked() {
	if e.termTable.now.Load() != nil {
		return
	}
	limit := e.recordLimit
	if limit == 0 {
		limit = primaryExactOverlayTermRecordCap
	}
	slab := new(primaryExactSlabs)
	e.tileTable.init(slab.tileTable[:])
	e.postingTable.init(slab.postingTable[:])
	e.termEntries = exactChunks[primaryExactTermEntry]{first: slab.termEntries[:], limit: limit}
	e.postings = exactChunks[primaryExactPosting]{first: slab.postings[:], limit: limit}
	e.tileEntries = exactChunks[primaryExactTileEntry]{first: slab.tileEntries[:], limit: min(limit, primaryExactOverlayTileEntryCap)}
	e.termRecords = exactChunks[primaryExactTermRecord]{first: slab.termRecords[:], limit: limit}
	e.tileRecords = exactChunks[primaryExactTileRecord]{first: slab.tileRecords[:], limit: min(limit, primaryExactOverlayTileRecordCap)}
	e.towers = exactChunks[atomic.Uint32]{first: slab.towers[:], limit: 2 * primaryExactOverlayTermEntryCap}
	e.order = make([]exactOrder, len(e.exact))
	e.initialTerms = slab.terms[:]
	e.termBytes.Store(&e.initialTerms)
	e.termTable.init(slab.termTable[:])
}

func (e *primaryExactEpoch) resetOverlay() {
	e.termEntryN, e.tileEntryN, e.postingN, e.towerN = 0, 0, 0, 0
	e.tabledPostings = 0
	e.termRecordN, e.tileRecordN = 0, 0
	e.termBytesN = 0
	e.termRecordCount.Store(0)
	e.tileRecordCount.Store(0)
	e.mayHaveRebase.Store(false)
	e.tileEntryCount.Store(0)
	if !e.overlayAllocated() {
		return
	}
	e.termTable.reset()
	e.tileTable.reset()
	if e.postingTable.now.Load() != nil {
		e.postingTable.reset()
	}
	e.termEntries.trim()
	e.postings.trim()
	e.tileEntries.trim()
	e.termRecords.trim()
	e.tileRecords.trim()
	e.towers.trim()
	clear(e.order)
	e.ordering.arrived.Store(0)
	e.ordering.done.Store(0)
	if len(*e.termBytes.Load()) > exactKeptBytes {
		e.termBytes.Store(&e.initialTerms)
	}
}

func (e *primaryExactEpoch) dropOverlaySlabs() {
	e.resetOverlay()
	e.termTable.now.Store(nil)
	e.tileTable.now.Store(nil)
	e.postingTable.now.Store(nil)
	e.termTable.initial, e.tileTable.initial, e.postingTable.initial = exactTable{}, exactTable{}, exactTable{}
	e.termEntries = exactChunks[primaryExactTermEntry]{}
	e.postings = exactChunks[primaryExactPosting]{}
	e.tileEntries = exactChunks[primaryExactTileEntry]{}
	e.termRecords = exactChunks[primaryExactTermRecord]{}
	e.tileRecords = exactChunks[primaryExactTileRecord]{}
	e.towers = exactChunks[atomic.Uint32]{}
	e.order = nil
	e.ordering.batch = nil
	e.termBytes.Store(nil)
	e.initialTerms = nil
}

// capacity is a chunked array's limit, or the largest one while the window has
// no storage.
func (r *exactChunks[T]) capacity(e *primaryExactEpoch, most int) int {
	if e == nil {
		return most
	}
	if r.limit != 0 {
		return r.limit
	}
	if e.recordLimit != 0 {
		return min(most, e.recordLimit)
	}
	return most
}

func (e *primaryExactEpoch) termRecordCap() int {
	return e.termRecords.capacity(e, primaryExactOverlayTermRecordCap)
}

func (e *primaryExactEpoch) tileRecordCap() int {
	return e.tileRecords.capacity(e, primaryExactOverlayTileRecordCap)
}

func (e *primaryExactEpoch) termEntryCap() int {
	return e.termEntries.capacity(e, primaryExactOverlayTermEntryCap)
}

func (e *primaryExactEpoch) tileEntryCap() int {
	return e.tileEntries.capacity(e, primaryExactOverlayTileEntryCap)
}

// termBytesCap grants the terms of a small window 128 bytes for each record.
func (e *primaryExactEpoch) termBytesCap() int {
	if e.recordLimit == 0 {
		return primaryExactOverlayTermBytesCap
	}
	return min(128*e.recordLimit, primaryExactOverlayTermBytesCap)
}

// internTerm publishes a complete prefix before the entry that names it.
// Existing readers can finish using the previous allocation.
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

func (e *primaryExactEpoch) termBytesFor(entry *primaryExactTermEntry) []byte {
	end := entry.termOff + entry.termLen
	return (*e.termBytes.Load())[entry.termOff:end:end]
}

// lookupTermEntry is the reader-safe (index, term) probe. An entry published
// after the reader's snapshot carries only records the generation filter skips,
// so missing it is indistinguishable from seeing it. Returns the 1-based entry
// index (0 if absent).
func (e *primaryExactEpoch) lookupTermEntry(
	hash uint64, indexID uint32, term []byte,
) uint32 {
	table := e.termTable.now.Load()
	if table == nil {
		return primaryExactNilIdx
	}
	termBuf := *e.termBytes.Load()
	short := uint32(hash)
	mask := uint32(len(table.slots) - 1)
	for at := short & mask; ; at = (at + 1) & mask {
		idx := table.slots[at].Load()
		if idx == primaryExactNilIdx {
			return primaryExactNilIdx
		}
		entry := e.termEntries.at(idx)
		if entry.hash == short && entry.indexID == indexID &&
			int(entry.termLen) == len(term) {
			end := entry.termOff + entry.termLen
			if end > uint32(len(termBuf)) {
				termBuf = *e.termBytes.Load()
			}
			if bytes.Equal(termBuf[entry.termOff:end], term) {
				return idx
			}
		}
	}
}

func (e *primaryExactEpoch) lookupTileEntry(tileID uint32) uint32 {
	table := e.tileTable.now.Load()
	if table == nil {
		return primaryExactNilIdx
	}
	mask := uint32(len(table.slots) - 1)
	for at := primaryExactTileSlotHash(tileID) & mask; ; at = (at + 1) & mask {
		idx := table.slots[at].Load()
		if idx == primaryExactNilIdx || e.tileEntries.at(idx).tileID == tileID {
			return idx
		}
	}
}

// reserveTermEntry returns the 1-based entry index for (indexID, term),
// publishing a fresh one without postings if the window has not touched the
// pair yet. ok is false when the window is full, and the caller escalates to a
// fold. Publishing during the fallible prepare step is safe: an entry without a
// record is semantically absent.
func (e *primaryExactEpoch) reserveTermEntry(
	hash uint64, indexID uint32, term []byte,
) (entryIdx uint32, ok bool) {
	e.ensureOverlayLocked()
	if idx := e.lookupTermEntry(hash, indexID, term); idx != primaryExactNilIdx {
		return idx, true
	}
	return e.reserveTermEntryMiss(hash, indexID, term)
}

// reserveTermEntryMiss inserts (indexID, term) when the writer has already
// confirmed lookupTermEntry returned primaryExactNilIdx.
func (e *primaryExactEpoch) reserveTermEntryMiss(
	hash uint64, indexID uint32, term []byte,
) (entryIdx uint32, ok bool) {
	e.ensureOverlayLocked()
	if len(term) > e.termBytesCap()-e.termBytesN ||
		!e.termEntries.reserve(e.termEntryN) {
		return primaryExactNilIdx, false
	}
	off := e.termBytesN
	e.internTerm(term)
	e.termEntryN++
	entryIdx = uint32(e.termEntryN)
	entry := e.termEntries.at(entryIdx)
	*entry = primaryExactTermEntry{
		termOff: uint32(off), termLen: uint32(len(term)),
		indexID: indexID, hash: uint32(hash),
	}
	e.termTable.add(uint32(hash), entryIdx, e.termEntryN, func(id uint32) uint32 {
		return e.termEntries.at(id).hash
	})
	e.ordering.arrived.Store(entryIdx)
	return entryIdx, true
}

func (e *primaryExactEpoch) reserveTileEntry(
	tileID uint32,
) (entryIdx uint32, ok bool) {
	e.ensureOverlayLocked()
	if idx := e.lookupTileEntry(tileID); idx != primaryExactNilIdx {
		return idx, true
	}
	return e.reserveTileEntryMiss(tileID)
}

// reserveTileEntryMiss inserts tileID when the writer has already confirmed
// lookupTileEntry returned primaryExactNilIdx.
func (e *primaryExactEpoch) reserveTileEntryMiss(
	tileID uint32,
) (entryIdx uint32, ok bool) {
	e.ensureOverlayLocked()
	if !e.tileEntries.reserve(e.tileEntryN) {
		return primaryExactNilIdx, false
	}
	e.tileEntryN++
	entryIdx = uint32(e.tileEntryN)
	*e.tileEntries.at(entryIdx) = primaryExactTileEntry{tileID: tileID}
	e.tileEntryCount.Store(entryIdx)
	e.tileTable.add(primaryExactTileSlotHash(tileID), entryIdx, e.tileEntryN, func(id uint32) uint32 {
		return primaryExactTileSlotHash(e.tileEntries.at(id).tileID)
	})
	return entryIdx, true
}

func exactPostingHash(entryIdx, tileID uint32) uint32 {
	return primaryExactTileSlotHash(tileID ^ entryIdx*0x9E3779B1)
}

// lookupPosting is the writer's search for one tile of a term.
func (e *primaryExactEpoch) lookupPosting(entryIdx, tileID uint32) uint32 {
	return e.lookupPostingEntry(e.termEntries.at(entryIdx), entryIdx, tileID)
}

func (e *primaryExactEpoch) lookupPostingEntry(entry *primaryExactTermEntry, entryIdx, tileID uint32) uint32 {
	if entry.postings <= exactListedPostings {
		for id := entry.newest.Load(); id != primaryExactNilIdx; {
			posting := e.postings.at(id)
			if posting.tileID == tileID {
				return id
			}
			id = posting.next
		}
		return primaryExactNilIdx
	}
	table := e.postingTable.now.Load()
	mask := uint32(len(table.slots) - 1)
	for at := exactPostingHash(entryIdx, tileID) & mask; ; at = (at + 1) & mask {
		id := table.slots[at].Load()
		if id == primaryExactNilIdx {
			return primaryExactNilIdx
		}
		if posting := e.postings.at(id); posting.tileID == tileID && posting.entry == entryIdx {
			return id
		}
	}
}

func (e *primaryExactEpoch) tablePosting(id uint32) {
	hashOf := func(id uint32) uint32 {
		posting := e.postings.at(id)
		return exactPostingHash(posting.entry, posting.tileID)
	}
	e.tabledPostings++
	e.postingTable.add(hashOf(id), id, e.tabledPostings, hashOf)
}

// reservePosting is reserveTermEntry for one tile of a term.
func (e *primaryExactEpoch) reservePosting(entryIdx, tileID uint32) (uint32, bool) {
	if id := e.lookupPosting(entryIdx, tileID); id != primaryExactNilIdx {
		return id, true
	}
	return e.reservePostingMiss(entryIdx, tileID)
}

// reservePostingMiss inserts (entryIdx, tileID) when the writer has already
// confirmed lookupPosting returned primaryExactNilIdx.
func (e *primaryExactEpoch) reservePostingMiss(entryIdx, tileID uint32) (uint32, bool) {
	return e.reservePostingMissEntry(e.termEntries.at(entryIdx), entryIdx, tileID)
}

func (e *primaryExactEpoch) reservePostingMissEntry(entry *primaryExactTermEntry, entryIdx, tileID uint32) (uint32, bool) {
	if !e.postings.reserve(e.postingN) {
		return primaryExactNilIdx, false
	}
	e.postingN++
	id := uint32(e.postingN)
	*e.postings.at(id) = primaryExactPosting{
		tileID: tileID, entry: entryIdx, next: entry.newest.Load(),
	}
	entry.newest.Store(id)
	entry.postings++
	switch {
	case entry.postings > exactListedPostings+1:
		e.tablePosting(id)
	case entry.postings == exactListedPostings+1:
		if e.postingTable.now.Load() == nil {
			e.postingTable.init(make([]atomic.Uint32, exactFirstSlots))
		}
		for ; id != primaryExactNilIdx; id = e.postings.at(id).next {
			e.tablePosting(id)
		}
	}
	return uint32(e.postingN), true
}

// allocTermRecordReady bump-allocates a record when ensureOverlayLocked has
// already succeeded for the owning entry/posting.
func (e *primaryExactEpoch) allocTermRecordReady() (uint32, bool) {
	if !e.termRecords.reserve(e.termRecordN) {
		return primaryExactNilIdx, false
	}
	e.termRecordN++
	return uint32(e.termRecordN), true
}

// allocTermRecord bump-allocates one 1-based record index; false means that the
// window is full. Records are unreachable until a chain head is stored, so a
// failed mutation's prepare unwinds by restoring the cursor.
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

// recordAt returns the newest record of a chain that atGen sees.
func (e *primaryExactEpoch) recordAt(recIdx uint32, atGen uint64) *primaryExactTermRecord {
	for recIdx != primaryExactNilIdx {
		record := e.termRecords.at(recIdx)
		if record.gen <= atGen {
			return record
		}
		recIdx = record.next
	}
	return nil
}

// tileRecordAt returns the newest tile record of a chain that atGen sees.
func (e *primaryExactEpoch) tileRecordAt(recIdx uint32, atGen uint64) *primaryExactTileRecord {
	for recIdx != primaryExactNilIdx {
		record := e.tileRecords.at(recIdx)
		if record.gen <= atGen {
			return record
		}
		recIdx = record.next
	}
	return nil
}

func (e *primaryExactEpoch) entryVisible(entry *primaryExactTermEntry, atGen uint64) bool {
	for id := entry.newest.Load(); id != primaryExactNilIdx; {
		posting := e.postings.at(id)
		if e.recordAt(posting.head.Load(), atGen) != nil {
			return true
		}
		id = posting.next
	}
	return false
}

// exactOrderHeight gives a quarter of the terms of a level a place in the next.
func exactOrderHeight(entryIdx uint32) int {
	h := entryIdx * 0x9E3779B1
	h ^= h >> 15
	h *= 0x85EBCA77
	h ^= h >> 13
	return min(1+bits.TrailingZeros32(h|1<<30)/2, exactOrderLevels)
}

// after is the entry behind id on a level, where the entry nil stands for the
// list's beginning.
func (e *primaryExactEpoch) after(order *exactOrder, id uint32, level int) *atomic.Uint32 {
	if id == primaryExactNilIdx {
		return &order.heads[level]
	}
	entry := e.termEntries.at(id)
	if level == 0 {
		return &entry.after
	}
	return e.towers.at(entry.tower + uint32(level-1))
}

func (e *primaryExactEpoch) termBefore(id uint32, term []byte) bool {
	return bytes.Compare(e.termBytesFor(e.termEntries.at(id)), term) < 0
}

func (e *primaryExactEpoch) termBeforeWith(termBuf []byte, id uint32, term []byte) bool {
	entry := e.termEntries.at(id)
	end := entry.termOff + entry.termLen
	return bytes.Compare(termBuf[entry.termOff:end], term) < 0
}

// orderArrived puts the entries that arrived so far in their lists.
func (e *primaryExactEpoch) orderArrived() {
	o := &e.ordering
	if o.done.Load() == o.arrived.Load() {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	first, last := o.done.Load()+1, o.arrived.Load()
	o.batch = slices.Grow(o.batch[:0], int(last+1-first))
	for id := first; id <= last; id++ {
		entry := e.termEntries.at(id)
		o.batch = append(o.batch, exactArrival{exactTermFront(e.termBytesFor(entry)), id, entry.indexID})
	}
	// Each term finds its place right behind the one before it.
	slices.SortFunc(o.batch, func(a, b exactArrival) int {
		if a.indexID != b.indexID {
			return cmp.Compare(a.indexID, b.indexID)
		}
		if a.front != b.front {
			return cmp.Compare(a.front, b.front)
		}
		return bytes.Compare(e.termBytesFor(e.termEntries.at(a.id)), e.termBytesFor(e.termEntries.at(b.id)))
	})
	for i := range o.batch {
		entry := e.termEntries.at(o.batch[i].id)
		e.orderTerm(o.batch[i].id, entry, e.termBytesFor(entry))
	}
	o.done.Store(last)
}

// exactTermFront holds the first bytes of a term. Terms whose fronts differ are
// in the order of their fronts.
func exactTermFront(term []byte) uint64 {
	var front [8]byte
	copy(front[:], term)
	return binary.BigEndian.Uint64(front[:])
}

func (e *primaryExactEpoch) orderTerm(entryIdx uint32, entry *primaryExactTermEntry, term []byte) {
	order := &e.order[entry.indexID]
	height := exactOrderHeight(entryIdx)
	if height > 1 {
		// A tower lies within one chunk.
		if n := uint32(e.towerN); bits.Len32((n+uint32(height)-2)>>exactChunkShift) != bits.Len32(n>>exactChunkShift) {
			e.towerN = exactFirstChunk
			for e.towerN <= int(n) {
				e.towerN *= 2
			}
		}
		if e.towers.reserve(e.towerN) {
			entry.tower = uint32(e.towerN + 1)
			e.towerN += height - 1
		} else {
			height = 1
		}
	}
	// The terms of all entries in the lists are in the buffer that holds this one.
	termBuf := *e.termBytes.Load()
	// Climb from the last insertion while its level reaches the term, or start
	// at the top when the term lies in front of it.
	level := exactOrderLevels - 1
	at := primaryExactNilIdx
	if order.finger != primaryExactNilIdx && e.termBeforeWith(termBuf, order.finger, term) {
		for level = 0; level < exactOrderLevels-1; level++ {
			next := e.after(order, order.before[level], level).Load()
			if next == primaryExactNilIdx || !e.termBeforeWith(termBuf, next, term) {
				break
			}
		}
		at = order.before[level]
	}
	for ; level >= 0; level-- {
		for {
			next := e.after(order, at, level).Load()
			if next == primaryExactNilIdx || !e.termBeforeWith(termBuf, next, term) {
				break
			}
			at = next
		}
		order.before[level] = at
	}
	for level := range height {
		link := e.after(order, order.before[level], level)
		e.after(order, entryIdx, level).Store(link.Load())
		link.Store(entryIdx)
		order.before[level] = entryIdx
	}
	order.finger = entryIdx
}

// firstTerm returns the entry of the first term of an index at or behind lower,
// and nextTerm the one behind an entry.
func (e *primaryExactEpoch) firstTerm(indexID uint32, lower []byte) uint32 {
	if int(indexID) >= len(e.order) {
		return primaryExactNilIdx
	}
	e.orderArrived()
	order := &e.order[indexID]
	if len(lower) == 0 {
		return e.after(order, primaryExactNilIdx, 0).Load()
	}
	// The answer is the link that was compared. Read again, it could lead to a
	// smaller term that came in meanwhile.
	at, next := primaryExactNilIdx, primaryExactNilIdx
	for level := exactOrderLevels - 1; level >= 0; level-- {
		for {
			next = e.after(order, at, level).Load()
			if next == primaryExactNilIdx || !e.termBefore(next, lower) {
				break
			}
			at = next
		}
	}
	return next
}

func (e *primaryExactEpoch) nextTerm(id uint32) uint32 {
	return e.termEntries.at(id).after.Load()
}

// termTouched reports whether the term has a record that a fold at atGen reads.
func (e *primaryExactEpoch) termTouched(
	entryIdx uint32, atGen uint64, pending *primaryExactPrepared,
) bool {
	for id := e.termEntries.at(entryIdx).newest.Load(); id != primaryExactNilIdx; id = e.postings.at(id).next {
		if e.recordAt(e.pendingPostingHead(pending, id), atGen) != nil {
			return true
		}
	}
	return false
}

// sortProbeTiles sorts tiles by their number. They come newest first, and new
// rows take ascending tiles, so it turns them around first.
func sortProbeTiles(tiles []primaryExactProbeTile) {
	if len(tiles) < 2 {
		return
	}
	slices.Reverse(tiles)
	slices.SortFunc(tiles, func(a, b primaryExactProbeTile) int {
		return cmp.Compare(a.tileID, b.tileID)
	})
}
