package store

import (
	"cmp"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"runtime"
	"slices"
	"unsafe"

	"github.com/thesyncim/vibejson"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/storemem"
)

const (
	storePackedIndexPageSize       = 4096
	storePackedIndexFirstLogicalID = uint64(2)
	storePackedIndexMaxSegments    = 82
	storePackedIndexMaxEntries     = 4096
)

type storePackedIndexRef struct {
	hash    uint64
	page    uint32
	segment uint16
	_       uint16
}

const storePackedIndexRefBytes = 16

// IndexStats charges the concrete in-memory layout on this architecture.
const (
	storeIndexSnapshotBytes    = uint64(unsafe.Sizeof(storeIndexSnapshot{}))
	exactIndexBytes            = uint64(unsafe.Sizeof(ExactIndex{}))
	compiledPointerTokenBytes  = uint64(unsafe.Sizeof(vibejson.CompiledPointerToken{}))
	storeIndexPostingNodeBytes = uint64(unsafe.Sizeof(storeIndexPostingNode{}))
	storeIndexPostingLeafBytes = uint64(unsafe.Sizeof(storeIndexPostingLeaf{}))
	storeIndexMaskLeafBytes    = uint64(unsafe.Sizeof(storeIndexMaskLeaf{}))
	storeIndexMaskBranchBytes  = uint64(unsafe.Sizeof(storeIndexMaskBranch{}))
)

var _ [storePackedIndexRefBytes - unsafe.Sizeof(storePackedIndexRef{})]byte
var _ [unsafe.Sizeof(storePackedIndexRef{}) - storePackedIndexRefBytes]byte

// storePackedIndex is an immutable exact-index base. Page bytes and the sorted
// hash directory share one pointer-free anonymous block; the sole Go slice of
// admitted views contributes one pointer per physical page, never per value,
// posting, or document.
type storePackedIndex struct {
	refs          []storePackedIndexRef
	views         []storeio.PostingPageView
	block         *storemem.Block
	fingerprints  uint64
	chunkWords    uint64
	candidateRows uint64
}

// storePackedIndexIterator walks one immutable tuple-hash stream across page
// segments. Keeping the cursor as a value lets callers merge it with a mutable
// posting in one loop, without closure capture or a second root lookup.
type storePackedIndexIterator struct {
	index    *storePackedIndex
	segment  storeio.PostingSegmentView
	entries  storeio.PostingIterator
	hash     uint64
	streamID uint32
}

type storePackedStreamSpan struct {
	hash  uint64
	start uint32
	count uint32
}

func sortStorePackedStreamSpans(spans []storePackedStreamSpan) {
	slices.SortFunc(spans, func(a, b storePackedStreamSpan) int {
		return cmp.Compare(a.hash, b.hash)
	})
}

func (node *storeIndexPostingNode) countPostings(streams, words *uint64) {
	if node == nil {
		return
	}
	for i := range node.slots {
		slot := node.slots[i]
		if slot.child != nil {
			slot.child.countPostings(streams, words)
		}
		if slot.leaf != nil {
			*streams++
			*words += uint64(slot.leaf.masks.n) + uint64(slot.leaf.masks.wide.words)
		}
	}
}

func (node *storeIndexPostingNode) collectSpans(
	spans *[]storePackedStreamSpan,
	arena *[]storeIndexChunkMask,
) {
	if node == nil {
		return
	}
	for i := range node.slots {
		slot := node.slots[i]
		if slot.child != nil {
			slot.child.collectSpans(spans, arena)
		}
		if slot.leaf == nil {
			continue
		}
		start := uint32(len(*arena))
		m := slot.leaf.masks
		if m.wide.root == nil {
			for j := 0; j < int(m.n); j++ {
				*arena = append(*arena, storeIndexChunkMask{chunk: m.chunks[j], mask: m.masks[j]})
			}
		} else {
			m.wide.root.appendMasks(m.wide.depth, 0, arena)
		}
		count := uint32(len(*arena)) - start
		*spans = append(*spans, storePackedStreamSpan{hash: slot.leaf.hash, start: start, count: count})
	}
}

func (node *storeIndexMaskBranch) appendMasks(level uint8, prefix uint32, dst *[]storeIndexChunkMask) {
	if node == nil {
		return
	}
	if level == 1 {
		leaves := &node.leaves
		for i := range leaves {
			leaf := leaves[i]
			if leaf == nil {
				continue
			}
			leafPrefix := prefix | uint32(i)<<5
			m := &leaf.masks
			for j := 0; j < 32; j += 4 {
				if m[j]|m[j+1]|m[j+2]|m[j+3] == 0 {
					continue
				}
				if w := m[j]; w != 0 {
					*dst = append(*dst, storeIndexChunkMask{chunk: leafPrefix | uint32(j), mask: w})
				}
				if w := m[j+1]; w != 0 {
					*dst = append(*dst, storeIndexChunkMask{chunk: leafPrefix | uint32(j+1), mask: w})
				}
				if w := m[j+2]; w != 0 {
					*dst = append(*dst, storeIndexChunkMask{chunk: leafPrefix | uint32(j+2), mask: w})
				}
				if w := m[j+3]; w != 0 {
					*dst = append(*dst, storeIndexChunkMask{chunk: leafPrefix | uint32(j+3), mask: w})
				}
			}
		}
		return
	}
	shift := uint(level) * 5
	children := &node.children
	for i := range children {
		if child := children[i]; child != nil {
			child.appendMasks(level-1, prefix|uint32(i)<<shift, dst)
		}
	}
}

// storePackedSpanBuf and storePackedMaskBuf hold transient span and chunk-mask
// arrays during packIndex. Buffers at or above storeSlabMinBytes are backed by
// bounded memlife off-heap slabs or mmap regions and released deterministically.
type storePackedSpanBuf struct {
	heap []storePackedStreamSpan
	slab memlife.SlabLease
	n    int
}

func newStorePackedSpanBuf(n int) storePackedSpanBuf {
	if n <= 0 {
		return storePackedSpanBuf{}
	}
	if n <= math.MaxInt/16 && n*16 >= storeSlabMinBytes {
		if slab := acquireStoreSlab(n * 16); slab.Bytes() != nil {
			return storePackedSpanBuf{slab: slab, n: n}
		}
	}
	return storePackedSpanBuf{heap: make([]storePackedStreamSpan, n), n: n}
}

func (b storePackedSpanBuf) len() int { return b.n }

func (b storePackedSpanBuf) get(i int) storePackedStreamSpan {
	if buf := b.slab.Bytes(); buf != nil {
		off := i * 16
		raw := buf[off : off+16]
		return storePackedStreamSpan{
			hash:  binary.LittleEndian.Uint64(raw[0:8]),
			start: binary.LittleEndian.Uint32(raw[8:12]),
			count: binary.LittleEndian.Uint32(raw[12:16]),
		}
	}
	return b.heap[i]
}

func (b storePackedSpanBuf) set(i int, s storePackedStreamSpan) {
	if buf := b.slab.Bytes(); buf != nil {
		off := i * 16
		raw := buf[off : off+16]
		binary.LittleEndian.PutUint64(raw[0:8], s.hash)
		binary.LittleEndian.PutUint32(raw[8:12], s.start)
		binary.LittleEndian.PutUint32(raw[12:16], s.count)
		return
	}
	b.heap[i] = s
}

func (b *storePackedSpanBuf) release() {
	b.slab.Release()
	b.heap = nil
	b.n = 0
}

type storePackedMaskBuf struct {
	heap []storeIndexChunkMask
	slab memlife.SlabLease
	n    int
}

func newStorePackedMaskBuf(capacity int) storePackedMaskBuf {
	if capacity <= 0 {
		return storePackedMaskBuf{}
	}
	if capacity <= math.MaxInt/16 && capacity*16 >= storeSlabMinBytes {
		if slab := acquireStoreSlab(capacity * 16); slab.Bytes() != nil {
			return storePackedMaskBuf{slab: slab}
		}
	}
	return storePackedMaskBuf{heap: make([]storeIndexChunkMask, 0, capacity)}
}

func (b storePackedMaskBuf) len() int { return b.n }

func (b *storePackedMaskBuf) append(v storeIndexChunkMask) {
	if buf := b.slab.Bytes(); buf != nil {
		off := b.n * 16
		raw := buf[off : off+16]
		binary.LittleEndian.PutUint32(raw[0:4], v.chunk)
		binary.LittleEndian.PutUint64(raw[8:16], v.mask)
		b.n++
		return
	}
	b.heap = append(b.heap, v)
	b.n++
}

func (b storePackedMaskBuf) loadRange(start, count uint32, scratch []storeIndexChunkMask) (out, nextScratch []storeIndexChunkMask) {
	buf := b.slab.Bytes()
	if buf == nil {
		return b.heap[start : start+count], scratch
	}
	s := scratch[:0]
	if cap(s) < int(count) {
		s = make([]storeIndexChunkMask, 0, int(count))
	}
	for i := uint32(0); i < count; i++ {
		off := int(start+i) * 16
		raw := buf[off : off+16]
		s = append(s, storeIndexChunkMask{
			chunk: binary.LittleEndian.Uint32(raw[0:4]),
			mask:  binary.LittleEndian.Uint64(raw[8:16]),
		})
	}
	return s, s
}

func (b *storePackedMaskBuf) release() {
	b.slab.Release()
	b.heap = nil
	b.n = 0
}

// packIndex folds a completed transient posting HAMT directly
// into an immutable packed base using two pointer-free flat slices (spans and
// chunk-mask arena), eliminating the intermediate map and per-stream slices.
func (root *storeIndexPostingNode) packIndex() (*storePackedIndex, error) {
	if root == nil {
		return nil, nil
	}
	var totalStreams, totalWords uint64
	root.countPostings(&totalStreams, &totalWords)
	if totalStreams == 0 {
		return nil, nil
	}
	if totalStreams > uint64(^uint32(0)) || totalWords > uint64(^uint32(0)) {
		return nil, ErrCheckpointTooLarge
	}
	spans := make([]storePackedStreamSpan, 0, totalStreams)
	arena := make([]storeIndexChunkMask, 0, totalWords)
	root.collectSpans(&spans, &arena)
	sortStorePackedStreamSpans(spans)
	return newStorePackedIndexFromSpans(spans, arena)
}

// packIndex builds an immutable packed base directly from
// an O(1)-grouped pointer-free backfill table, sorting only the distinct
// tuple hashes and reusing the single span encoder. Transient span and arena
// buffers at or above storeSlabMinBytes are backed off-heap and released
// before return.
func (m *storeIndexBulkMap) packIndex() (*storePackedIndex, error) {
	if m == nil || len(m.groups) == 0 {
		return nil, nil
	}
	if uint64(len(m.groups)) > uint64(^uint32(0)) || uint64(len(m.nodes)) > uint64(^uint32(0)) {
		return nil, ErrCheckpointTooLarge
	}
	slices.SortFunc(m.groups, func(a, b storeIndexBulkGroup) int {
		return cmp.Compare(a.hash, b.hash)
	})
	spans := newStorePackedSpanBuf(len(m.groups))
	defer spans.release()
	arena := newStorePackedMaskBuf(len(m.nodes))
	defer arena.release()
	nodes := m.nodes
	for i := range m.groups {
		g := m.groups[i]
		start := uint32(arena.len())
		for cur := g.head; cur != 0; cur = nodes[cur-1].next {
			n := nodes[cur-1]
			arena.append(storeIndexChunkMask{chunk: n.chunk, mask: n.mask})
		}
		spans.set(i, storePackedStreamSpan{hash: g.hash, start: start, count: g.count})
	}
	return newStorePackedIndexFromBufs(spans, arena)
}

func newStorePackedIndexFromSpans(spans []storePackedStreamSpan, arena []storeIndexChunkMask) (*storePackedIndex, error) {
	return newStorePackedIndexFromBufs(
		storePackedSpanBuf{heap: spans, n: len(spans)},
		storePackedMaskBuf{heap: arena, n: len(arena)},
	)
}

func newStorePackedIndexFromBufs(spans storePackedSpanBuf, arena storePackedMaskBuf) (*storePackedIndex, error) {
	if spans.len() == 0 {
		return nil, nil
	}
	pageCount, err := storePackedIndexPageCountSpans(spans, arena)
	if err != nil {
		return nil, err
	}
	if uint64(pageCount) > uint64(^uint32(0)) {
		return nil, ErrCheckpointTooLarge
	}
	if pageCount < 0 || pageCount > math.MaxInt/storePackedIndexPageSize ||
		spans.len() > math.MaxInt/storePackedIndexRefBytes {
		return nil, ErrCheckpointTooLarge
	}
	pageBytes := pageCount * storePackedIndexPageSize
	refBytes := spans.len() * storePackedIndexRefBytes
	if pageBytes > math.MaxInt-refBytes {
		return nil, ErrCheckpointTooLarge
	}
	block, err := storemem.Allocate(pageBytes + refBytes)
	if err != nil {
		return nil, err
	}
	data := block.Bytes()
	refs := unsafe.Slice((*storePackedIndexRef)(unsafe.Pointer(&data[pageBytes])), spans.len())
	packed := &storePackedIndex{
		refs: refs, views: make([]storeio.PostingPageView, pageCount), block: block,
		fingerprints: uint64(spans.len()),
	}
	runtime.SetFinalizer(packed, (*storePackedIndex).release)
	if err := packed.encodeSpans(data[:pageBytes], spans, arena); err != nil {
		packed.release()
		return nil, err
	}
	return packed, nil
}

func (p *storePackedIndex) release() {
	if p == nil {
		return
	}
	runtime.SetFinalizer(p, nil)
	if p.block != nil {
		_ = p.block.Close()
		p.block = nil
	}
	p.refs = nil
	p.views = nil
	p.fingerprints = 0
	p.chunkWords = 0
	p.candidateRows = 0
}

func (p *storePackedIndex) externalBytes() uint64 {
	if p == nil || p.block == nil || !p.block.OutsideHeap() {
		return 0
	}
	return uint64(p.block.Len())
}

func storePackedIndexPageCountSpans(spans storePackedSpanBuf, arena storePackedMaskBuf) (int, error) {
	pages := 0
	used := storeio.PostingPagePayloadHeaderSize
	flush := func() {
		if used != storeio.PostingPagePayloadHeaderSize {
			pages++
			used = storeio.PostingPagePayloadHeaderSize
		}
	}
	var scratchBuf [MaxChunkDocuments]storeIndexChunkMask
	scratch := scratchBuf[:0]
	for i := range spans.len() {
		span := spans.get(i)
		var remaining []storeIndexChunkMask
		remaining, scratch = arena.loadRange(span.start, span.count, scratch)
		for len(remaining) != 0 {
			capacity := storePackedIndexPageSize - storeio.PageHeaderSize - storeio.PageTrailerSize -
				used - storeio.PostingSegmentHeaderSize
			count, encoded, err := storePackedIndexPrefix(remaining, capacity)
			if err != nil {
				if used != storeio.PostingPagePayloadHeaderSize {
					flush()
					continue
				}
				return 0, err
			}
			used += storeio.PostingSegmentHeaderSize + encoded
			remaining = remaining[count:]
			if len(remaining) != 0 {
				flush()
			}
		}
	}
	flush()
	return pages, nil
}

func storePackedIndexPrefix(entries []storeIndexChunkMask, capacity int) (count, encoded int, err error) {
	if len(entries) == 0 || capacity <= 0 {
		return 0, 0, storeio.ErrInvalidWrite
	}
	previous := entries[0].chunk
	limit := min(len(entries), int(^uint16(0)))
	for i := range limit {
		entry := storeio.PostingEntry{Chunk: entries[i].chunk, Bits: entries[i].mask}
		size, sizeErr := storeio.PostingEntryEncodedSize(previous, entry, i == 0)
		if sizeErr != nil {
			return 0, 0, sizeErr
		}
		if encoded+size > capacity {
			break
		}
		encoded += size
		count++
		previous = entry.Chunk
	}
	if count == 0 {
		return 0, 0, storeio.ErrInvalidWrite
	}
	return count, encoded, nil
}

func (p *storePackedIndex) encodeSpans(pageBytes []byte, spans storePackedSpanBuf, arena storePackedMaskBuf) error {
	var storeID [16]byte
	if _, err := rand.Read(storeID[:]); err != nil {
		return fmt.Errorf("vibedb: packed exact-index identity: %w", err)
	}
	segments := make([]storeio.PostingSegment, 0, min(spans.len(), storePackedIndexMaxSegments))
	entries := make([]storeio.PostingEntry, 0, min(arena.len(), storePackedIndexMaxEntries))
	pageIndex := 0
	used := storeio.PostingPagePayloadHeaderSize
	nextLogicalID := storePackedIndexFirstLogicalID + uint64(len(p.views))
	flush := func() error {
		if len(segments) == 0 {
			return nil
		}
		start := pageIndex * storePackedIndexPageSize
		page := pageBytes[start : start+storePackedIndexPageSize]
		if _, err := storeio.EncodePostingPage(page, storeio.PostingPageHeader{
			StoreID: storeID, Generation: 1,
			LogicalID: storePackedIndexFirstLogicalID + uint64(pageIndex),
			PageSize:  storePackedIndexPageSize, IndexID: 0,
		}, segments, nextLogicalID, 1); err != nil {
			return err
		}
		view, err := storeio.OpenPostingPage(page, nextLogicalID, 1)
		if err != nil {
			return err
		}
		p.views[pageIndex] = view
		pageIndex++
		segments = segments[:0]
		entries = entries[:0]
		used = storeio.PostingPagePayloadHeaderSize
		return nil
	}

	var scratchBuf [MaxChunkDocuments]storeIndexChunkMask
	scratch := scratchBuf[:0]
	for streamIndex := range spans.len() {
		span := spans.get(streamIndex)
		var remaining []storeIndexChunkMask
		remaining, scratch = arena.loadRange(span.start, span.count, scratch)
		first := true
		for len(remaining) != 0 {
			capacity := storePackedIndexPageSize - storeio.PageHeaderSize - storeio.PageTrailerSize -
				used - storeio.PostingSegmentHeaderSize
			count, encoded, err := storePackedIndexPrefix(remaining, capacity)
			if err != nil {
				if len(segments) != 0 {
					if err := flush(); err != nil {
						return err
					}
					continue
				}
				return err
			}
			if first {
				p.refs[streamIndex] = storePackedIndexRef{
					hash: span.hash, page: uint32(pageIndex), segment: uint16(len(segments)),
				}
				first = false
			}
			entryStart := len(entries)
			for _, entry := range remaining[:count] {
				entries = append(entries, storeio.PostingEntry{Chunk: entry.chunk, Bits: entry.mask})
				p.chunkWords++
				p.candidateRows += uint64(bits.OnesCount64(entry.mask))
			}
			segment := storeio.PostingSegment{
				StreamID: uint32(streamIndex + 1), TupleHash: span.hash,
				Entries: entries[entryStart:],
			}
			remaining = remaining[count:]
			if len(remaining) != 0 {
				segment.Next = storeio.PostingLink{
					LogicalID: storePackedIndexFirstLogicalID + uint64(pageIndex+1), Segment: 0,
				}
			}
			segments = append(segments, segment)
			used += storeio.PostingSegmentHeaderSize + encoded
			if len(remaining) != 0 {
				if err := flush(); err != nil {
					return err
				}
			}
		}
	}
	if err := flush(); err != nil {
		return err
	}
	if pageIndex != len(p.views) {
		return fmt.Errorf("vibedb: packed exact-index page-count invariant")
	}
	return nil
}

func (p *storePackedIndex) lookup(hash uint64) (storeio.PostingSegmentView, bool) {
	if p == nil || len(p.refs) == 0 {
		return storeio.PostingSegmentView{}, false
	}
	refs := p.refs
	low, high := 0, len(refs)
	if high > 16 {
		// Hashes are avalanche-mixed over uint64, so one high-word multiply
		// predicts the target position in O(1), followed by an exponential
		// bracket around the guess to stay cache-local while preserving O(log N)
		// worst-case binary search on skewed inputs.
		guess, _ := bits.Mul64(hash, uint64(high))
		g := int(guess)
		gh := refs[g].hash
		if gh == hash {
			low, high = g, g
		} else if gh < hash {
			low = g + 1
			for step := 8; step > 0 && step < high-low; step <<= 1 {
				hi := low + step
				if refs[hi].hash < hash {
					low = hi + 1
				} else if refs[hi].hash == hash {
					low, high = hi, hi
					break
				} else {
					high = hi
					break
				}
			}
		} else {
			high = g
			for step := 8; step > 0 && step < high-low; step <<= 1 {
				lo := high - step
				if refs[lo].hash > hash {
					high = lo
				} else if refs[lo].hash == hash {
					low, high = lo, lo
					break
				} else {
					low = lo + 1
					break
				}
			}
		}
	}
	for low < high {
		middle := int(uint(low+high) >> 1)
		if refs[middle].hash < hash {
			low = middle + 1
		} else {
			high = middle
		}
	}
	if low == len(refs) || refs[low].hash != hash {
		runtime.KeepAlive(p)
		return storeio.PostingSegmentView{}, false
	}
	ref := refs[low]
	if int(ref.page) >= len(p.views) {
		runtime.KeepAlive(p)
		return storeio.PostingSegmentView{}, false
	}
	segment, ok := p.views[ref.page].SegmentAt(int(ref.segment))
	if !ok || segment.Header().StreamID != uint32(low+1) || segment.Header().TupleHash != hash {
		runtime.KeepAlive(p)
		return storeio.PostingSegmentView{}, false
	}
	runtime.KeepAlive(p)
	return segment, true
}

func (p *storePackedIndex) eachAll(hash uint64, visit func(uint32, uint64)) {
	it, ok := p.iterator(hash)
	if !ok {
		return
	}
	for {
		chunk, mask, next := it.next()
		if !next {
			return
		}
		visit(chunk, mask)
	}
}

func (p *storePackedIndex) iterator(hash uint64) (storePackedIndexIterator, bool) {
	segment, ok := p.lookup(hash)
	if !ok {
		return storePackedIndexIterator{}, false
	}
	return storePackedIndexIterator{
		index: p, segment: segment, entries: segment.Iterator(), hash: hash,
		streamID: segment.Header().StreamID,
	}, true
}

func (it *storePackedIndexIterator) next() (uint32, uint64, bool) {
	if it == nil || it.index == nil {
		return 0, 0, false
	}
	for {
		if entry, ok := it.entries.Next(); ok {
			return entry.Chunk, entry.Bits, true
		}
		link := it.segment.Header().Next
		if link == (storeio.PostingLink{}) ||
			link.LogicalID < storePackedIndexFirstLogicalID {
			runtime.KeepAlive(it.index)
			it.index = nil
			return 0, 0, false
		}
		page := link.LogicalID - storePackedIndexFirstLogicalID
		if page >= uint64(len(it.index.views)) {
			runtime.KeepAlive(it.index)
			it.index = nil
			return 0, 0, false
		}
		segment, ok := it.index.views[page].SegmentAt(int(link.Segment))
		if !ok || segment.Header().StreamID != it.streamID || segment.Header().TupleHash != it.hash {
			runtime.KeepAlive(it.index)
			it.index = nil
			return 0, 0, false
		}
		it.segment = segment
		it.entries = segment.Iterator()
	}
}
