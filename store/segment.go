package store

import (
	"errors"
	"slices"
	"sync"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// entryAt returns the tape entry at offset elements from base within the same
// contiguous IndexEntry slice.
func entryAt(base *vibejson.IndexEntry, offset uintptr) *vibejson.IndexEntry {
	return (*vibejson.IndexEntry)(unsafe.Add(unsafe.Pointer(base), offset*unsafe.Sizeof(*base)))
}

// A Segment indexes a batch of JSON documents into shared storage. Append
// copies each document into a chunked source arena and builds its index in a
// chunked entry arena, so a batch of N documents costs a handful of arena
// allocations instead of two per document, and consecutive documents' bytes
// and entries stay adjacent for batch scans. ReadFrom ingests an entire
// stream of documents in bulk, reading straight into the arena.
//
// The two arenas follow the interner's never-moving discipline: a chunk is
// appended to only within its capacity and retired in place when full, so
// nothing handed out is ever invalidated.
//
//	source arena   chunk: [ doc0 | doc1 | doc2 |  spare )
//	entry arena    chunk: [ e(0) | e(1) | e(2) |  spare )
//	docs[i] = Index{src, entries}: subslices of the two arenas
//
// Under the opt-in ShapeTapes mode a conforming document's e(i) holds only
// its value entries — the classic tape's keys live once in a compiled shape
// — with a per-document header alongside; segment_shape.go owns that
// representation and its contracts.
//
// Growth within an Append is transactional: the document's bytes land in the
// source chunk's uncommitted tail first, the index builds into the entry
// chunk's tail, and only success extends the committed lengths over both.
// On failure the tails are truncated, which is a length rollback with no
// copying — the uncommitted bytes were never visible.
//
// Doc returns the ordinary Index over a stored document, with the full
// per-document API. Arena chunks are append-only and never moved, so every
// Index, Node, and RawValue obtained from the segment remains valid across later
// Appends. A failed Append leaves the segment unchanged. The zero Segment is empty
// and ready to use. A Segment is not safe for concurrent use; concurrent reads
// are safe once appending stops.
type Segment struct {
	// Pointer-bearing fields are placed first so Go's GC stops scanning at
	// the end of this prefix and skips all scalar/flag/mutex metadata below.
	docs []vibejson.Index
	// mappedDocs is table-only compact metadata for a Segment page reopened
	// from a validated image. It replaces per-document slice and shape pointers
	// with pointer-free external descriptors; mappedShapes scales with distinct
	// layouts, not documents. Public Open keeps the ordinary representation.
	mappedDocs   *storeMappedDocs
	mappedShapes []*ShapeRecord
	srcChunk     []byte                // current source arena chunk
	entryChunk   []vibejson.IndexEntry // current entry arena chunk
	scratch      []vibejson.IndexEntry // spill tape for documents the entry chunk cannot hold
	// source is the serialized image an Open'd segment borrows its arenas from:
	// a segment reconstructed by Open holds the bytes here so zero-copy document
	// sources and entry tapes viewing into them stay alive for the segment's
	// lifetime, and it is nil for a segment built by Append.
	source []byte

	// Shape-tape state (segment_shape.go): tapeRefs is empty or docs-aligned
	// and holds each document's dedup header; narrow is the slab of 8-byte
	// value entries for narrow-width documents, addressed by each ref's
	// offset; shapes is the ingest conformance cache, allocated on first use
	// and released by sealIngest; widened caches the classic tapes Doc has
	// re-materialized, under widenMu so concurrent reads stay safe once
	// appending stops.
	tapeRefs []ShapeTapeRef
	narrow   []ShapeNarrowValue
	shapes   *ShapeCache
	widened  *segmentWidenedCache

	// postings is the inverted existence/containment layer (segment_postings.go),
	// built at commit under the Postings opt-in and nil until the first indexed
	// document.
	postings *docPostings

	// pools recycles superseded arena generations across Reset for scratch
	// segments. Outlined lazily so published table chunks pay one nil
	// pointer instead of two arenaPool structs (112 B).
	pools *segmentArenaPools

	// valueDict holds opt-in ValueDict state (segment_valuedict.go). Outlined
	// lazily so segments with ValueDict off pay one nil pointer instead of an
	// inline ValueInterner and splice tables (~192 B).
	valueDict *segmentValueDict

	// Non-pointer metadata tail (never scanned by Go GC).
	mappedBase uint64
	widenMu    sync.Mutex
	// Options configures indexing, read at each Append. Set HashKeys before
	// the first Append for lookup-heavy engines: enrichment costs one linear
	// pass over the entries at build time and accelerates every Get after it.
	Options         document.IndexOptions
	mappedCount     int32
	mappedNarrow    int32
	arenaMinSrc     int32
	arenaMinEntries int32
	valueFloor      uint32

	// ShapeTapes opts the segment into shape-deduplicated tapes.
	ShapeTapes bool
	// Postings opts the segment into the inverted existence and containment layer.
	Postings bool
	// ValueDict opts the segment into the corpus-wide value dictionary.
	ValueDict      bool
	wideValueTapes bool
	dropEmptySpill bool
	singleAppend   bool
}

// Len returns the number of stored documents.
func (s *Segment) Len() int {
	if s.mappedDocs != nil {
		return int(s.mappedCount)
	}
	return len(s.docs)
}

// Doc returns the Index over the ith document. The Index borrows the segment's
// arenas and remains valid across later Appends. An out-of-range ordinal
// panics like an out-of-range slice index.
//
// Under ShapeTapes, a shape-taped document's classic tape no longer exists,
// so Doc's first call on it synthesizes one — an allocation and one pass
// over the members — and caches it for the segment's lifetime: later calls
// return the same storage, handles stay stable, and concurrent Doc calls
// remain safe once appending stops. The result is identical to the Index
// classic storage would have returned. The space cost is the honest flip
// side: widening a document re-buys the classic tape the mode dropped, so
// engines wanting the space win extract through the batch primitives, which
// read the deduplicated form directly.
func (s *Segment) Doc(i int) vibejson.Index {
	if template, ok := s.TemplateAt(i); ok {
		return s.widenStoreTemplate(i, template)
	}
	if r := s.ShapeTapeRefAt(i); r.Rec != nil {
		return s.widenShapeTape(i, r)
	}
	return s.DocAt(i)
}

// Reserve makes room for additional document headers, source bytes, and index
// entries. It is a capacity hint, not a limit; Append still grows as needed.
// Small transient query inputs can reserve their known size instead of buying
// the default bulk-ingest arenas. Existing document views remain valid, and
// Reset retains the reserved capacity. Negative counts and published or
// borrowed segments panic, as with Reset.
func (s *Segment) Reserve(documents, sourceBytes, indexEntries int) {
	if documents < 0 || sourceBytes < 0 || indexEntries < 0 {
		panic("vibedb: negative Segment.Reserve capacity")
	}
	if s.source != nil || s.mappedDocs != nil || s.arenaMinSrc != 0 || s.arenaMinEntries != 0 || s.dropEmptySpill || s.singleAppend {
		panic("vibedb: Segment.Reserve on a published or borrowed segment")
	}
	s.docs = slices.Grow(s.docs, documents)
	if sourceBytes > cap(s.srcChunk)-len(s.srcChunk) {
		s.retireSrcChunk(s.srcChunk)
		s.srcChunk = s.takeSrcChunk(sourceBytes, cap(s.srcChunk), 1, segmentMaxSrcChunk)
	}
	if indexEntries > cap(s.entryChunk)-len(s.entryChunk) {
		s.retireEntryChunk(s.entryChunk)
		s.entryChunk = s.takeEntryChunk(indexEntries, cap(s.entryChunk), 1, segmentMaxEntryChunk)
	}
}

// appendSrcBytes ensures s.srcChunk has room for src, copies src into its
// uncommitted tail, and returns the pre-append length so callers can roll back
// with s.srcChunk = s.srcChunk[:mark] on validation failure.
func (s *Segment) appendSrcBytes(src []byte) int {
	if len(s.srcChunk)+len(src) > cap(s.srcChunk) {
		s.retireSrcChunk(s.srcChunk)
		s.srcChunk = s.takeSrcChunk(
			len(src), cap(s.srcChunk),
			s.sourceChunkMinimum(), segmentMaxSrcChunk,
		)
	}
	mark := len(s.srcChunk)
	s.srcChunk = append(s.srcChunk, src...)
	return mark
}

// Append copies src into the segment, validates and indexes the copy, and returns
// the new document's ordinal. src may be reused or discarded after the call.
// Invalid input returns the same error BuildIndexOptions reports and leaves
// the segment unchanged: no partial document is ever visible.
func (s *Segment) Append(src []byte) (int, error) {
	return s.appendDoc(src, nil)
}

// appendDoc builds against the owned copy. Validation happens before shape
// compaction, and only a successful build commits the new source and tape.
func (s *Segment) appendDoc(src []byte, schema *Schema) (int, error) {
	mark := s.appendSrcBytes(src)
	index, ref, err := s.buildDoc(s.srcChunk[mark:len(s.srcChunk):len(s.srcChunk)], schema)
	if err != nil {
		s.srcChunk = s.srcChunk[:mark]
		return 0, err
	}
	return s.commitDoc(index, ref), nil
}

const (
	singleAppendTapeDefaultCap = 256
	singleAppendTapeMaxCap     = 4096
)

var singleAppendTapePool = memlife.NewPool[[]vibejson.IndexEntry](func() *[]vibejson.IndexEntry {
	buf := make([]vibejson.IndexEntry, 0, singleAppendTapeDefaultCap)
	return &buf
}, func(tape *[]vibejson.IndexEntry) bool {
	*tape = memlife.ReuseCap(*tape, singleAppendTapeMaxCap)
	return *tape != nil
})

// appendSingleWithScratch reuses the table writer's private tape. The
// published chunk only retains the exact entries still needed after compaction.
func (s *Segment) appendSingleWithScratch(src []byte, schema *Schema, scratch *[]vibejson.IndexEntry) (int, error) {
	mark := s.appendSrcBytes(src)
	index, ref, err := s.buildSingleDocWithScratch(
		s.srcChunk[mark:len(s.srcChunk):len(s.srcChunk)],
		schema,
		scratch,
	)
	if err != nil {
		s.srcChunk = s.srcChunk[:mark]
		return 0, err
	}
	return s.commitDoc(index, ref), nil
}

func (s *Segment) buildSingleDocWithScratch(src []byte, schema *Schema, scratch *[]vibejson.IndexEntry) (vibejson.Index, ShapeTapeRef, error) {
	buf := *scratch
	if cap(buf) == 0 {
		buf = make([]vibejson.IndexEntry, 0, singleAppendTapeDefaultCap)
	}
	index, err := vibejson.BuildIndexOptions(src, buf[:0], s.Options)
	if errors.Is(err, document.ErrIndexFull) {
		need := len(src) + 2
		if cap(buf) < need {
			buf = make([]vibejson.IndexEntry, 0, need)
		}
		index, err = vibejson.BuildIndexOptions(src, buf[:0], s.Options)
	}
	if cap(buf) <= singleAppendTapeMaxCap {
		*scratch = buf[:0]
	}
	if err != nil {
		return vibejson.Index{}, ShapeTapeRef{}, err
	}
	if schema != nil {
		if err := schema.ValidateIndex(index); err != nil {
			return vibejson.Index{}, ShapeTapeRef{}, err
		}
	}
	index, ref := s.shapeTapeCompact(index)
	// Keep entryChunk available for carried-over template tapes. Never
	// publish a slice backed by the writer's reusable scratch.
	if len(index.Entries) == 0 && s.dropEmptySpill {
		return vibejson.Index{Src: src}, ref, nil
	}
	tape := make([]vibejson.IndexEntry, len(index.Entries))
	copy(tape, index.Entries)
	return vibejson.Index{Src: src, Entries: tape}, ref, nil
}

// buildDoc writes directly into the entry arena when the document fits.
// On overflow it builds in scratch and commits only the compacted entries.
func (s *Segment) buildDoc(src []byte, schema *Schema) (vibejson.Index, ShapeTapeRef, error) {
	if s.singleAppend {
		scratch := singleAppendTapePool.Get()
		index, ref, err := s.buildSingleDocWithScratch(src, schema, scratch)
		singleAppendTapePool.Put(scratch)
		return index, ref, err
	}
	if cap(s.entryChunk) == 0 {
		s.entryChunk = make([]vibejson.IndexEntry, 0, s.entryChunkMinimum())
	}
	used := len(s.entryChunk)
	free := s.entryChunk[used:]
	index, err := vibejson.BuildIndexOptions(src, free, s.Options)
	if err == nil {
		if schema != nil {
			if err := schema.ValidateIndex(index); err != nil {
				return vibejson.Index{}, ShapeTapeRef{}, err
			}
		}
		n := len(index.Entries)
		if n > 0 &&
			unsafe.SliceData(index.Entries) != unsafe.SliceData(free) {
			// Both builders write into the storage they are handed; the
			// commit below extends the chunk over exactly those entries. If
			// the invariant ever broke, extending would expose garbage, so
			// fail closed: the document keeps the storage it was built in and
			// the chunk stays unchanged.
			return index, ShapeTapeRef{}, nil
		}
		index.Entries = index.Entries[:n:n]
		index, ref := s.shapeTapeCompact(index)
		s.entryChunk = s.entryChunk[:used+len(index.Entries)]
		return index, ref, nil
	}
	if !errors.Is(err, document.ErrIndexFull) {
		return vibejson.Index{}, ShapeTapeRef{}, err
	}
	// One entry is recorded per value or key, and each spans at least one
	// distinct source byte, so len(src)+2 entries always suffice.
	if cap(s.scratch) < len(src)+2 {
		s.scratch = make([]vibejson.IndexEntry, 0, len(src)+2)
	}
	index, err = vibejson.BuildIndexOptions(src, s.scratch[:0], s.Options)
	if err != nil {
		return vibejson.Index{}, ShapeTapeRef{}, err
	}
	if schema != nil {
		if err := schema.ValidateIndex(index); err != nil {
			return vibejson.Index{}, ShapeTapeRef{}, err
		}
	}
	index, ref := s.shapeTapeCompact(index)
	n := len(index.Entries)
	if n == 0 && s.dropEmptySpill {
		return vibejson.Index{Src: src}, ref, nil
	}
	s.retireEntryChunk(s.entryChunk)
	chunk := s.takeEntryChunk(
		n, cap(s.entryChunk),
		s.entryChunkMinimum(), segmentMaxEntryChunk,
	)[:n]
	copy(chunk, index.Entries)
	s.entryChunk = chunk
	return vibejson.Index{Src: src, Entries: chunk[:n:n]}, ref, nil
}

// committedEntries totals the structural entries the segment's documents own.
// It is not len(entryChunk): that is one arena generation, and after any growth
// the earlier generations still back the tapes of the documents built into
// them. Summing the tapes is the only count that survives growth, and it is
// bounded by the segment's document count rather than by its bytes.
func (s *Segment) committedEntries() int {
	total := 0
	for i := range s.docs {
		total += len(s.docs[i].Entries)
	}
	return total
}

// ensureShapeCache returns the ingest conformance cache, allocating a
// bulk-policy cache on first use. Table chunks arrive with an
// exact-minima cache from initForChunk when ShapeTapes is enabled;
// raw scratch Segments grow one here on their first conforming document.
// Reads never touch the cache — Doc widens through each ref's Rec pointer —
// so sealIngest releases it and no read path pays this branch.
func (s *Segment) ensureShapeCache() *ShapeCache {
	if s.shapes == nil {
		s.shapes = &ShapeCache{}
	}
	return s.shapes
}

// sealIngest releases scratch and empty arenas before publishing the chunk.
// Any nonempty entry arena may still back committed document tapes.
func (s *Segment) sealIngest() {
	s.scratch = nil
	if s.valueDict != nil {
		s.valueDict.seen = valueSeenSet{}
	}
	// The conformance cache compiled shapes for the ingest this seal closes.
	// Rebuilds re-seed from the surviving rows' Rec pointers and reads never
	// consult the cache, so retaining its table and arenas would pin
	// page-local compilation memory for the chunk's whole published lifetime.
	s.shapes = nil
	// The arena free lists go unconditionally. They exist only to serve a later
	// fill, and a sealed chunk takes no further document.
	s.pools = nil
	if len(s.entryChunk) == 0 {
		s.entryChunk = nil
	}
}

// Reset empties a scratch segment for refilling, retaining the source and entry
// arenas, the document and shape-header tables, the spill build buffer, and the
// compiled shape cache so the next fill reuses that storage instead of growing
// it again from nothing. It is the counterpart of sealIngest: sealIngest
// releases ingest state a published chunk will never use again, while Reset
// keeps exactly that state and drops the documents.
//
// It supports allocation-stable consumers that repeatedly index, read, and
// discard bounded batches, such as batched query executors, streaming reducers,
// and fixed-window aggregators. The arenas reach the batch high-water mark once
// and stay there.
//
// # Ownership contract
//
// Reset invalidates every view the segment has handed out. An Index from Doc or
// DocAt, a Node or RawValue derived from one, a tape from any batch primitive, a
// key or value slice, a ShapeTapeRef, and anything reachable from them all point
// into arenas Reset keeps and the next Append overwrites in place. Reading any
// of them after a Reset is a use-after-free that Go's memory safety cannot
// catch: the memory is still mapped and still owned by this segment, so a stale
// Index does not fault — it silently reports a later document's bytes as an
// earlier document's value. This is the same destination-reuse boundary as
// KeyInterner.Reset and the append-style APIs, and it is the whole reason the
// method is opt-in rather than automatic: the ordinary Segment contract promises
// that an Index outlives later Appends, and a caller who has published views to
// anyone else must not call Reset. A caller who detaches what it keeps — copying
// the bytes out before the next batch, as the query executor's ownScalars does —
// is safe, and TestSegmentResetInvalidatesRetainedViews pins that the
// invalidation is exactly the arena reuse and nothing wider.
//
// # Sealed segments are refused
//
// Reset is for a scratch segment being refilled and never for one whose contents
// have been published, so it panics rather than trusting the caller when the
// segment is not scratch. Two families are refused. A segment reopened from a
// serialized image (Open) or reconstructed as a table page borrows its
// arenas from storage it does not own, so truncating them would claim length
// over bytes belonging to a mapping. A table chunk — every segment built
// through initForChunk, identified here by the arena-minimum and
// single-append construction hints only that path sets — is published once and
// then read by snapshots this segment cannot see; refilling it in place would
// rewrite live readers' documents under them. That is also what keeps
// TestStoreChunkRetainsNoIngestScratch's sealed-chunk invariant safe from this
// method: a sealed chunk can never reach it.
func (s *Segment) Reset() {
	if s.source != nil || s.mappedDocs != nil {
		panic("vibedb: Segment.Reset on a segment borrowing storage it does not own")
	}
	if s.arenaMinSrc != 0 || s.arenaMinEntries != 0 || s.dropEmptySpill || s.singleAppend {
		panic("vibedb: Segment.Reset on a published table chunk")
	}
	// The document and header tables are cleared before truncation, not merely
	// truncated. Each Index holds slice headers into the arena generation it was
	// built in, and an arena generation is dropped from the segment the moment a
	// document outgrows it, so a stale header past the new length would pin every
	// superseded generation for as long as the segment lives — turning the
	// reuse this method exists for into an unbounded leak. Clearing at length
	// each time keeps the whole retained capacity clean inductively: everything
	// past the current length was already cleared by the previous Reset.
	clear(s.docs)
	s.docs = s.docs[:0]
	clear(s.tapeRefs)
	s.tapeRefs = s.tapeRefs[:0]
	// The arenas keep their capacity: this is the allocation the method exists
	// to remove. The newest generation of each stays installed, and every
	// generation this fill superseded joins the free list the next fill draws
	// from — which is what makes the removal hold for a batch too large for one
	// chunk. Chunks stop doubling at segmentMaxSrcChunk and segmentMaxEntryChunk,
	// so such a batch supersedes its chunk at the same point every time; keeping
	// only the newest generation meant re-buying the replacement on every single
	// fill. See srcFree/entryFree for the measurement.
	if s.pools != nil {
		s.pools.src.recycle(cap(s.srcChunk))
		s.pools.entry.recycle(cap(s.entryChunk))
	}
	s.srcChunk = s.srcChunk[:0]
	s.entryChunk = s.entryChunk[:0]
	// The narrow value slab holds no pointers, so truncation alone releases
	// everything; ShapeTapeRef.off readdresses it from zero on the next fill.
	s.narrow = s.narrow[:0]
	// The widened tape cache is keyed by document ordinal, and ordinals restart
	// at zero. Left in place it would answer Doc(0) on the next batch with the
	// previous batch's document — a wrong-answer bug, not a space one. Reset
	// clears entry slice headers while retaining backing capacity.
	s.widened.reset()
	// The postings index is dropped rather than emptied.
	s.postings = nil
	// The value dictionary is cleared while retaining its arena and table
	// capacity for refill; refs and splices are pointer-free.
	if s.valueDict != nil {
		s.valueDict.values.Reset()
		s.valueDict.refs = s.valueDict.refs[:0]
		s.valueDict.splices = s.valueDict.splices[:0]
		s.valueDict.seen.reset()
	}
	// scratch and shapes deliberately survive. scratch is the spill build buffer,
	// whose contents are always copied into a document's own tape and never
	// handed out, so it is pure reusable capacity. The ShapeCache owns its own
	// arena — key spellings are interned into it, never viewed out of document
	// source — so its compiled records stay valid across a Reset, and keeping
	// them means a corpus whose layouts repeat across batches compiles each
	// exactly once instead of once per batch. The one visible consequence is a
	// storage choice, not a semantic one: a layout the cache compiled before the
	// Reset is resolved on its first sighting after it, so a refilled segment can
	// store in dedup form a document a freshly built segment would still have
	// stored classic. Every read is identical either way — the ingest-time key
	// proof runs per document regardless — so only Stats can tell.
}
