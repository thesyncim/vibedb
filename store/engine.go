package store

import (
	"bytes"
	"errors"
	"fmt"
	"hash/maphash"
	"math/bits"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storekey"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// Options fixes the representation of chunks created by a table. The
// zero value selects 64-document chunks with the ordinary Segment layout.
// ShapeTapes, Postings, ValueDict, and IndexOptions have the same semantics as
// their Segment counterparts. Options are frozen by the first operation that
// initializes the table (currently Put or CreateIndex).
type Options struct {
	// ChunkDocuments bounds documents rebuilt by one ordinary mutation. Zero
	// selects 64; valid explicit values are 1 through 64.
	//
	// 64 is the default because it is the only value at which a chunk's slot
	// mask and an index posting word are the same object: both are one uint64.
	// Smaller chunks leave posting bits unused, spread postings over more chunk
	// ids, and make a full scan visit more chunks.
	//
	// Lowering it can reduce replacement latency because a mutation rebuilds its
	// whole chunk, at the cost of higher metadata and scan overhead. Bulk loads
	// should use [Builder], which does not rebuild existing chunks. Benchmark the
	// intended corpus before changing this representation bound; measurements
	// belong in the performance documentation rather than this API contract.
	ChunkDocuments int
	// IndexOptions configures each bounded Segment's structural index.
	IndexOptions document.IndexOptions
	// ShapeTapes enables per-chunk shape-deduplicated tapes. It stores a
	// document compactly only if that document conforms — a non-empty root
	// object whose every member value is one tape entry, so a single nested
	// object or array disqualifies it — which makes this a lever for flat
	// corpora rather than a general one. See [Segment.ShapeTapes] for the full
	// conformance rule and how to tell which corpus you have.
	ShapeTapes bool
	// Postings builds the physical posting layer from the first Put.
	Postings bool
	// ValueDict enables a value dictionary scoped to each immutable chunk. It
	// increases the table's live footprint — documents keep their verbatim
	// source for zero-copy reads, so the dictionary is purely additive — and
	// pays only at rest, in repeated source a compacting or persisting writer can
	// then drop. See [Segment.ValueDict].
	ValueDict bool
	// Schema optionally enforces compiled root and RFC 6901 field constraints
	// on every insert or replacement. Nil preserves the schemaless fast path.
	Schema *Schema
}

// StateOptions is the pointer-free subset copied into every immutable
// table generation. The schema stays on the table to keep this value
// within the same size class for every mutation.
type StateOptions struct {
	ChunkDocuments int
	IndexOptions   document.IndexOptions
	ShapeTapes     bool
	Postings       bool
	ValueDict      bool
}

func (o Options) stateOptions() StateOptions {
	return StateOptions{
		IndexOptions: o.IndexOptions, ChunkDocuments: o.ChunkDocuments,
		ShapeTapes: o.ShapeTapes, Postings: o.Postings,
		ValueDict: o.ValueDict,
	}
}

// MaxChunkDocuments is the fixed number of documents a single chunk addresses.
// It bounds the per-chunk slot arrays and the eight-bit slot index, and it is
// the ceiling and default for Options.ChunkDocuments.
const MaxChunkDocuments = 64

// ErrTooLarge reports that the persistent chunk address space is full.
// The limit is 2^32-1 chunks (at most 274 billion documents with the default
// chunk size), so reaching it indicates a caller architecture error rather
// than an ordinary capacity event. The guard prevents uint32 wraparound.
var ErrTooLarge = errors.New("vibedb: table chunk address space exhausted")

// Normalized returns o with zero fields resolved to their defaults and every
// bound validated, or an error describing the first invalid setting. Callers
// pass the result to table construction so later code can assume settled,
// in-range values.
func (o Options) Normalized() (Options, error) {
	if o.ChunkDocuments == 0 {
		o.ChunkDocuments = MaxChunkDocuments
	}
	if o.ChunkDocuments < 1 || o.ChunkDocuments > MaxChunkDocuments {
		return Options{}, fmt.Errorf("vibedb: table ChunkDocuments must be in [1,%d]", MaxChunkDocuments)
	}
	if o.Schema != nil && !o.Schema.Valid() {
		return Options{}, fmt.Errorf(
			"%w: uninitialized compiled schema",
			ErrSchemaDefinition,
		)
	}
	return o, nil
}

// A Table is a keyed set of JSON documents with immutable snapshots and a
// lock-free raw read path. It is the in-memory source model the query engine
// reads and durable tables are built from. Put and Delete rebuild at most
// one bounded document chunk, path-copy only
// bounded-radix metadata, and publish one new state through an atomic pointer. A
// replacement parses only its new document; unchanged source and structural-tape
// storage is immutable and shared into the new chunk.
//
// The zero Table is ready to use: set Options before the first Put or
// CreateIndex, or use [New]. Invalid chunk bounds in a directly
// constructed Table are reported by the first operation that initializes
// it, so only [New] reports configuration errors up front. A Table is safe
// for concurrent use. Snapshot readers take no writer lock; GetRaw and Range
// take no lock at all. Get may enter the synchronized shape-tape widening cache
// described on [Snapshot.Get]. A Table must not be copied after first use.
type Table struct {
	Options Options

	// name is the catalog name a [Database] published this table under.
	// It is empty for a standalone table and immutable afterwards, so
	// Name needs no lock.
	name string

	mu      sync.Mutex
	state   atomic.Pointer[State]
	options Options

	// Writer-only chunk-id sets make allocation and physical-index tracking
	// O(1). Empty chunk ids are reused, so insert/delete churn cannot grow the
	// chunk address space; reclamation takes indexed ids directly rather than
	// rescanning the entire vector after every bounded batch.
	free          storeIDSet
	postingChunks storeIDSet
	// putScratch is a writer-lock-protected reusable parse tape buffer for
	// single-document chunk rebuilds (bounded to singleAppendTapeMaxCap).
	putScratch []vibejson.IndexEntry

	indexes      []*storeIndexBuild
	indexNames   []string
	indexByName  bytemap.Table[uint32]
	indexVisit   uint32
	exactAliases uint32
	// tinDefs records full-text index definitions indexed by tinDefByName;
	// tinCache pins built tin indexes per snapshot State (see store_index_tin.go).
	tinDefs              []tinDefinition
	tinDefByName         bytemap.Table[uint32]
	tinCache             []tinCacheState
	tinFullBuilds        uint64
	tinIncrementalBuilds uint64
	// tinSegCache pins segmented tin builds per State, keyed by index
	// name and segment count.
	tinSegCache []tinSegCacheState
}

// WithBulkSnapshot runs fn with c's current State (materializing an
// empty one from c.Options if the table has never been written to),
// holding c's writer lock for fn's duration. It exists so
// package store/durable can bulk-serialize a table as a durable table
// without exposing the mutex, atomic state pointer, or option-normalization
// internals that a direct field read would require.
func (c *Table) WithBulkSnapshot(fn func(state *State) error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	state := c.state.Load()
	if state == nil {
		normalized, err := c.Options.Normalized()
		if err != nil {
			return err
		}
		state = &State{StateOptions: normalized.stateOptions()}
	}
	return fn(state)
}

// State is one immutable generation of a table: its documents, keys, and
// exact-index snapshots at a single point in time. Mutations path-copy the
// structures they touch and publish a new State, so a captured pointer keeps
// naming the generation it was taken from even as writers advance. Exported
// fields describe that generation; the unexported fields track how much of it
// is borrowed from a mapped source versus owned Go heap.
type State struct {
	// Pointer-bearing fields first so GC stops scanning before the scalar tail.
	keys *storekey.Node
	// baseKeys is the compact immutable directory created by Builder. keys is
	// then only the path-copied overlay for later insertions and moved keys.
	baseKeys *storeMappedKeys
	// mappedDocs pins the off-heap source block for the lifetime of every
	// state, exactly like baseKeys. It must never be dropped early: a chunk
	// rebuild carries surviving rows by reference out of the mapped block
	// (appendDocFrom copies nothing), and those borrowed pointers are
	// invisible to the garbage collector, so this edge is the only thing
	// standing between a rebuilt chunk and the block's finalizer munmap.
	mappedDocs   *storeMappedDocs
	Indexes      []IndexInfo
	secondary    []storeIndexSnapshot
	Chunks       storeChunkVector
	Generation   uint64
	Count        int
	seed         maphash.Seed
	StateOptions StateOptions
	ChunkCount   uint32
}

type chunkKeySpan struct {
	off uint32
	len uint32
}

// Chunk is the unit of document storage and copy-on-write publication: up to
// MaxChunkDocuments documents addressed by an eight-bit slot, plus the ordering
// permutation, liveness mask, and zone-pruning summary that let scans and index
// probes work without decoding rows. A chunk may borrow its keys and bytes from
// a mapped source or own them on the Go heap; a mutation rebuilds and republishes
// the whole chunk rather than editing it in place.
type Chunk struct {
	// Pointer-bearing fields precede Docs so Docs's non-pointer tail stays
	// contiguous with Chunk's non-pointer tail (mappedBase, Live, Ord, Count).
	keySpans   []chunkKeySpan
	keyBytes   []byte
	mappedKeys *storeMappedKeys
	Docs       Segment
	mappedBase uint64
	Live       uint64
	Ord        [MaxChunkDocuments]uint8
	Count      uint8
}

const (
	storeIDSetLinearLimit = 8
	storeIDSetMinSlots    = 32
	storeIDHashMul        = uint64(0x9e3779b97f4a7c15)
)

func storeIDHash(id uint32) uint64 {
	return (uint64(id) * storeIDHashMul) >> 32
}

// storeIDSet maintains an O(1) dense set of uint32 chunk IDs using a flat
// pointer-free open-addressed table packing (id<<32)|(pos+1). Sets of at most
// storeIDSetLinearLimit elements scan ids directly with zero table allocation.
type storeIDSet struct {
	ids   []uint32
	slots []uint64
}

func (s *storeIDSet) growSlots(capacity int) {
	slots := make([]uint64, capacity)
	mask := uint64(capacity - 1)
	for pos, id := range s.ids {
		slot := storeIDHash(id) & mask
		for slots[slot] != 0 {
			slot = (slot + 1) & mask
		}
		slots[slot] = uint64(id)<<32 | uint64(pos+1)
	}
	s.slots = slots
}

func (s *storeIDSet) setSlotPos(id uint32, pos int) {
	mask := uint64(len(s.slots) - 1)
	for slot := storeIDHash(id) & mask; ; slot = (slot + 1) & mask {
		v := s.slots[slot]
		if uint32(v>>32) == id {
			s.slots[slot] = uint64(id)<<32 | uint64(pos+1)
			return
		}
	}
}

func (s *storeIDSet) add(id uint32) {
	if len(s.slots) == 0 {
		for _, existing := range s.ids {
			if existing == id {
				return
			}
		}
		if len(s.ids) < storeIDSetLinearLimit {
			s.ids = append(s.ids, id)
			return
		}
		s.growSlots(storeIDSetMinSlots)
	} else {
		mask := uint64(len(s.slots) - 1)
		for slot := storeIDHash(id) & mask; ; slot = (slot + 1) & mask {
			v := s.slots[slot]
			if v == 0 {
				break
			}
			if uint32(v>>32) == id {
				return
			}
		}
		if (len(s.ids)+1)*4 > len(s.slots)*3 {
			s.growSlots(len(s.slots) * 2)
		}
	}
	pos := len(s.ids)
	s.ids = append(s.ids, id)
	mask := uint64(len(s.slots) - 1)
	slot := storeIDHash(id) & mask
	for s.slots[slot] != 0 {
		slot = (slot + 1) & mask
	}
	s.slots[slot] = uint64(id)<<32 | uint64(pos+1)
}

func (s *storeIDSet) remove(id uint32) {
	if len(s.slots) == 0 {
		for pos, existing := range s.ids {
			if existing == id {
				last := len(s.ids) - 1
				s.ids[pos] = s.ids[last]
				s.ids = s.ids[:last]
				return
			}
		}
		return
	}
	mask := uint64(len(s.slots) - 1)
	var delSlot uint64
	var pos int
	found := false
	for slot := storeIDHash(id) & mask; ; slot = (slot + 1) & mask {
		v := s.slots[slot]
		if v == 0 {
			return
		}
		if uint32(v>>32) == id {
			delSlot = slot
			pos = int(uint32(v)) - 1
			found = true
			break
		}
	}
	if !found {
		return
	}
	// Backward-shift deletion keeps probe chains contiguous with zero tombstones.
	hole := delSlot
	scan := delSlot
	for {
		scan = (scan + 1) & mask
		v := s.slots[scan]
		if v == 0 {
			s.slots[hole] = 0
			break
		}
		home := storeIDHash(uint32(v>>32)) & mask
		if (hole-home)&mask < (scan-home)&mask {
			s.slots[hole] = v
			hole = scan
		}
	}
	last := len(s.ids) - 1
	other := s.ids[last]
	s.ids[pos] = other
	s.ids = s.ids[:last]
	if pos != last {
		s.setSlotPos(other, pos)
	}
	if len(s.ids) == 0 && len(s.slots) > storeIDSetMinSlots*2 {
		s.slots = nil
	}
}

// KeyBytes returns the document key stored at the given physical slot without
// copying. The result borrows the chunk's owned key arena or underlying mapped
// source and stays valid only while this chunk generation is reachable.
func (c *Chunk) KeyBytes(slot int) []byte {
	if c.keySpans != nil {
		span := c.keySpans[slot]
		return c.keyBytes[span.off : span.off+span.len]
	}
	return c.mappedKeys.keyBytesAt(c.mappedBase, c.Ord[slot])
}

func (c *Table) initLocked() (*State, error) {
	if state := c.state.Load(); state != nil {
		return state, nil
	}
	options, err := c.Options.Normalized()
	if err != nil {
		return nil, err
	}
	c.options = options
	state := &State{
		seed: maphash.MakeSeed(), StateOptions: options.stateOptions(),
	}
	c.state.Store(state)
	return state, nil
}

// Put validates src and atomically inserts or replaces key. It copies src and
// a newly inserted key; callers may reuse them after return. created reports
// whether key was absent.
//
// A failed validation leaves the table and every Snapshot unchanged.
//
// One Put rebuilds one whole chunk: it parses the new document and carries
// every other row of that chunk into a fresh immutable chunk by reference, then
// publishes it. The cost is therefore O(ChunkDocuments) copying per write, not
// O(1), which is the price of chunks that are immutable once published,
// snapshots that never see a partial edit, and deletes that leave no tombstone.
// Loading a corpus through a loop of Put pays that factor on every row; use
// [Builder], which does not rebuild at all.
func (c *Table) Put(key []byte, src []byte) (created bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	state, err := c.initLocked()
	if err != nil {
		return false, err
	}
	hash := maphash.Bytes(state.seed, key)
	old, loc, found := state.lookupKeyChunk(hash, key)
	if found {
		key = old.KeyBytes(int(loc.Slot))
	} else {
		if len(c.free.ids) == 0 && state.Chunks.Count == ^uint32(0) {
			return false, ErrTooLarge
		}
		var slot int
		loc.Chunk, slot, old = c.allocateSlotLocked(state)
		loc.Slot = uint8(slot)
	}

	bit := uint64(1) << loc.Slot
	live := bit
	if old != nil {
		live |= old.Live
	}
	chunk, err := buildStoreChunk(state.StateOptions, c.options.Schema, c.options.Postings,
		old, live, bit, key, src, &c.putScratch)
	if err != nil {
		return false, err
	}

	next := *state
	next.Generation++
	if !found {
		// Take directory ownership only after the document has passed validation.
		next.keys = storekey.Insert(state.keys, hash, bytes.Clone(key), loc)
		next.Count++
		if old == nil {
			next.ChunkCount++
		}
		if int(chunk.Count) == state.StateOptions.ChunkDocuments {
			c.free.remove(loc.Chunk)
		} else {
			c.free.add(loc.Chunk)
		}
	}
	if loc.Chunk == state.Chunks.Count {
		next.Chunks, _ = state.Chunks.append(chunk)
	} else {
		next.Chunks = state.Chunks.set(loc.Chunk, chunk)
	}
	c.noteChunkPostingsLocked(loc.Chunk, old, chunk)
	catalogChanged, secondaryChanged := c.noteIndexesForChunkLocked(loc.Chunk, old, chunk, bit)
	if catalogChanged {
		next.Indexes = c.indexInfosLocked()
	}
	if secondaryChanged {
		next.secondary = c.indexSnapshotsLocked()
	}
	c.state.Store(&next)
	return !found, nil
}

// Delete atomically removes key. It reports whether key was present. A miss is
// a no-op and does not advance the generation. Existing snapshots retain the
// removed row through their immutable chunk and key-directory roots.
func (c *Table) Delete(key []byte) (deleted bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	state, err := c.initLocked()
	if err != nil {
		return false, err
	}
	hash := maphash.Bytes(state.seed, key)
	old, loc, found := state.lookupKeyChunk(hash, key)
	if !found {
		return false, nil
	}
	bit := uint64(1) << loc.Slot
	nextChunk, err := buildStoreChunk(state.StateOptions, nil, c.options.Postings,
		old, old.Live&^bit, 0, nil, nil, &c.putScratch)
	if err != nil {
		return false, err
	}
	next := *state
	next.Generation++
	next.Count--
	next.keys = storekey.Delete(state.keys, hash, key)
	next.Chunks = state.Chunks.set(loc.Chunk, nextChunk)
	if nextChunk == nil {
		next.ChunkCount--
	}
	c.noteChunkPostingsLocked(loc.Chunk, old, nextChunk)
	c.free.add(loc.Chunk)
	catalogChanged, secondaryChanged := c.noteIndexesForChunkLocked(
		loc.Chunk, old, nextChunk, bit,
	)
	if catalogChanged {
		next.Indexes = c.indexInfosLocked()
	}
	if secondaryChanged {
		next.secondary = c.indexSnapshotsLocked()
	}
	c.state.Store(&next)
	return true, nil
}

func (c *Table) allocateSlotLocked(state *State) (uint32, int, *Chunk) {
	if len(c.free.ids) == 0 {
		return state.Chunks.Count, 0, nil
	}
	id := c.free.ids[len(c.free.ids)-1]
	chunk := state.Chunks.Get(id)
	if chunk == nil {
		return id, 0, nil
	}
	limitMask := ^uint64(0)
	if state.StateOptions.ChunkDocuments < 64 {
		limitMask = uint64(1)<<uint(state.StateOptions.ChunkDocuments) - 1
	}
	free := ^chunk.Live & limitMask
	if free == 0 {
		panic("vibedb: full table chunk in free set")
	}
	return id, bits.TrailingZeros64(free), chunk
}

func (c *Table) noteChunkPostingsLocked(id uint32, old, next *Chunk) {
	oldIndexed := old != nil && old.Docs.Postings
	nextIndexed := next != nil && next.Docs.Postings
	if oldIndexed == nextIndexed {
		return
	}
	if nextIndexed {
		c.postingChunks.add(id)
	} else {
		c.postingChunks.remove(id)
	}
}

// Snapshot returns this in-memory table's current immutable view. This
// heap-only operation is O(1), never blocks a writer, and remains valid while
// later writes publish new views. Durable table snapshots have a distinct
// bounded-fold contract. The error return always reports nil; it exists so
// Table satisfies the same [Mutable] shape as durable.Table, whose
// Snapshot can fail on I/O.
func (c *Table) Snapshot() (Snapshot, error) {
	return Snapshot{state: c.state.Load(), coll: c}, nil
}

// Len returns the number of keys in the current snapshot.
func (c *Table) Len() uint64 {
	state := c.state.Load()
	if state == nil {
		return 0
	}
	return uint64(state.Count)
}

// Generation returns the monotonically increasing publication number. Zero is
// the empty initial state; every successful mutation publishes the next value.
func (c *Table) Generation() uint64 {
	state := c.state.Load()
	if state == nil {
		return 0
	}
	return state.Generation
}

// StateMetrics is one coherent, constant-size observation of an in-memory
// table generation.
type StateMetrics struct {
	Documents  uint64
	Generation uint64
}

// StateMetrics captures the current immutable state pointer once, so its
// document count and generation cannot come from different publications.
func (c *Table) StateMetrics() StateMetrics {
	if c == nil {
		return StateMetrics{}
	}
	state := c.state.Load()
	if state == nil {
		return StateMetrics{}
	}
	return StateMetrics{
		Documents: uint64(state.Count), Generation: state.Generation,
	}
}

// A Snapshot is a logically immutable view. Its zero value is an empty
// snapshot. It is safe for concurrent use and remains valid independently of
// later table mutations. GetRaw takes no lock, clock call, or
// allocation; Get may populate an equivalent memoized shape-tape widening.
type Snapshot struct {
	state *State
	// coll is the table the snapshot was taken from, retained so
	// execution can resolve that table's index catalog (tin definitions
	// live on the table, not the state). It is never dereferenced for
	// document data: the pinned state stays the only read path, so a snapshot
	// remains valid while later writes publish new views.
	coll *Table
}

// Chunks reports the snapshot's live chunk count, the unit the query work
// budget charges scan admission by. The vector's Count is a high-water figure
// that includes recycled chunks, whereas State.ChunkCount tracks the exact
// live count in O(1).
func (s Snapshot) Chunks() int {
	if s.state == nil {
		return 0
	}
	return int(s.state.ChunkCount)
}

// Len returns the number of keys visible in s.
func (s Snapshot) Len() int {
	if s.state == nil {
		return 0
	}
	return s.state.Count
}

// Generation returns the publication generation captured by s.
func (s Snapshot) Generation() uint64 {
	if s.state == nil {
		return 0
	}
	return s.state.Generation
}

// GetRaw returns key's exact JSON bytes as a read-only borrowed RawValue.
func (s Snapshot) GetRaw(key []byte) (vibejson.RawValue, bool) {
	if s.state == nil {
		return vibejson.RawValue{}, false
	}
	hash := maphash.Bytes(s.state.seed, key)
	// An untouched mapped directory has no heap overlay. Replacements keep a
	// base key at its stable slot and deletes clear the live bit; inserting any
	// non-base location creates the overlay. This dominant reopen/read path can
	// therefore avoid the general overlay router and a duplicate chunk walk.
	if s.state.baseKeys != nil && s.state.keys == nil {
		loc, ok := s.state.baseKeys.lookup(hash, key)
		if !ok {
			return vibejson.RawValue{}, false
		}
		chunk := s.state.Chunks.Get(loc.Chunk)
		if chunk == nil || chunk.Live&(uint64(1)<<loc.Slot) == 0 {
			return vibejson.RawValue{}, false
		}
		return vibejson.RawValue{Src: chunk.Docs.RawAt(int(chunk.Ord[loc.Slot]))}, true
	}
	chunk, loc, ok := s.state.lookupKeyChunk(hash, key)
	if !ok {
		return vibejson.RawValue{}, false
	}
	return vibejson.RawValue{Src: chunk.Docs.RawAt(int(chunk.Ord[loc.Slot]))}, true
}

// Get returns key's navigable Index. Shape-taped chunks may take their widening
// mutex and allocate once to memoize this document's equivalent classic tape,
// exactly like Segment.Doc; GetRaw is the lock- and allocation-free path when
// exact JSON bytes are sufficient.
func (s Snapshot) Get(key []byte) (vibejson.Index, bool) {
	if s.state == nil {
		return vibejson.Index{}, false
	}
	hash := maphash.Bytes(s.state.seed, key)
	if s.state.baseKeys != nil && s.state.keys == nil {
		loc, ok := s.state.baseKeys.lookup(hash, key)
		if !ok {
			return vibejson.Index{}, false
		}
		chunk := s.state.Chunks.Get(loc.Chunk)
		if chunk == nil || chunk.Live&(uint64(1)<<loc.Slot) == 0 {
			return vibejson.Index{}, false
		}
		return chunk.Docs.Doc(int(chunk.Ord[loc.Slot])), true
	}
	chunk, loc, ok := s.state.lookupKeyChunk(hash, key)
	if !ok {
		return vibejson.Index{}, false
	}
	return chunk.Docs.Doc(int(chunk.Ord[loc.Slot])), true
}

// Range visits live keys in stable chunk/slot order until fn returns false.
// Keys and values borrow the Snapshot. Range itself allocates nothing.
func (s Snapshot) Range(fn func(key []byte, value vibejson.RawValue) bool) {
	if s.state == nil {
		return
	}
	s.state.Chunks.Each(func(_ uint32, chunk *Chunk) bool {
		for live := chunk.Live; live != 0; live &= live - 1 {
			slot := bits.TrailingZeros64(live)
			if !fn(chunk.KeyBytes(slot), vibejson.RawValue{Src: chunk.Docs.RawAt(int(chunk.Ord[slot]))}) {
				return false
			}
		}
		return true
	})
}

// GetRaw is the current-snapshot convenience form of Snapshot.GetRaw.
func (c *Table) GetRaw(key []byte) (vibejson.RawValue, bool) {
	snap, _ := c.Snapshot()
	return snap.GetRaw(key)
}

// Get is the current-snapshot convenience form of Snapshot.Get.
func (c *Table) Get(key []byte) (vibejson.Index, bool) {
	snap, _ := c.Snapshot()
	return snap.Get(key)
}

// EachChunk visits the snapshot's materialized chunks in id order until fn
// returns false. A chunk is immutable for the snapshot's life, so a batch
// reader may hand out its rows by slot instead of copying them.
func (s Snapshot) EachChunk(fn func(id uint32, chunk *Chunk) bool) {
	if s.state == nil {
		return
	}
	s.state.Chunks.Each(fn)
}

// Raw returns the document in slot, borrowed from the chunk.
func (c *Chunk) Raw(slot int) []byte { return c.Docs.RawAt(int(c.Ord[slot])) }
