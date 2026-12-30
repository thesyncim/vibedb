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

	"github.com/thesyncim/vibedb/internal/storemem"
	"github.com/thesyncim/vibedb/pkg/storeio"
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
var _ [storePackedIndexPageSize % unsafe.Alignof(storePackedIndexRef{})]byte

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
			m.wide.eachAll(func(chunk uint32, mask uint64) {
				*arena = append(*arena, storeIndexChunkMask{chunk: chunk, mask: mask})
			})
		}
		count := uint32(len(*arena)) - start
		*spans = append(*spans, storePackedStreamSpan{hash: slot.leaf.hash, start: start, count: count})
	}
}

// storePackedSpanBuf and storePackedMaskBuf hold transient span and chunk-mask
// arrays during packIndex, backed by storeSlabBuf when >= storeSlabMinBytes.
type storePackedSpanBuf struct {
	storeSlabBuf[storePackedStreamSpan]
}

func newStorePackedSpanBuf(n int) storePackedSpanBuf {
	return storePackedSpanBuf{newStoreSlabBuf[storePackedStreamSpan](n, 16, true)}
}

func (b storePackedSpanBuf) get(i int) storePackedStreamSpan {
	if buf := b.slab.Bytes(); buf != nil {
		raw := buf[i*16 : i*16+16]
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
		raw := buf[i*16 : i*16+16]
		binary.LittleEndian.PutUint64(raw[0:8], s.hash)
		binary.LittleEndian.PutUint32(raw[8:12], s.start)
		binary.LittleEndian.PutUint32(raw[12:16], s.count)
		return
	}
	b.heap[i] = s
}

type storePackedMaskBuf struct {
	storeSlabBuf[storeIndexChunkMask]
}

func newStorePackedMaskBuf(capacity int) storePackedMaskBuf {
	return storePackedMaskBuf{newStoreSlabBuf[storeIndexChunkMask](capacity, 16, false)}
}

func (b *storePackedMaskBuf) append(v storeIndexChunkMask) {
	if buf := b.slab.Bytes(); buf != nil {
		raw := buf[b.n*16 : b.n*16+16]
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
		storePackedSpanBuf{storeSlabBuf[storePackedStreamSpan]{heap: spans, n: len(spans)}},
		storePackedMaskBuf{storeSlabBuf[storeIndexChunkMask]{heap: arena, n: len(arena)}},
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
	if p == nil {
		return 0
	}
	return externalBlockBytes(p.block)
}

func visitPackedSegments(
	spans storePackedSpanBuf,
	arena storePackedMaskBuf,
	onSegment func(streamIndex int, hash uint64, chunk []storeIndexChunkMask, more, first bool) error,
	onFlush func() error,
) error {
	used := storeio.PostingPagePayloadHeaderSize
	dirty := false
	flush := func() error {
		if !dirty {
			return nil
		}
		if err := onFlush(); err != nil {
			return err
		}
		used = storeio.PostingPagePayloadHeaderSize
		dirty = false
		return nil
	}
	var scratch []storeIndexChunkMask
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
				if dirty {
					if err := flush(); err != nil {
						return err
					}
					continue
				}
				return err
			}
			chunk := remaining[:count]
			remaining = remaining[count:]
			if err := onSegment(streamIndex, span.hash, chunk, len(remaining) != 0, first); err != nil {
				return err
			}
			first = false
			dirty = true
			used += storeio.PostingSegmentHeaderSize + encoded
			if len(remaining) != 0 {
				if err := flush(); err != nil {
					return err
				}
			}
		}
	}
	return flush()
}

func storePackedIndexPageCountSpans(spans storePackedSpanBuf, arena storePackedMaskBuf) (int, error) {
	pages := 0
	err := visitPackedSegments(spans, arena,
		func(int, uint64, []storeIndexChunkMask, bool, bool) error { return nil },
		func() error { pages++; return nil },
	)
	return pages, err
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
	nextLogicalID := storePackedIndexFirstLogicalID + uint64(len(p.views))
	err := visitPackedSegments(spans, arena,
		func(streamIndex int, hash uint64, chunk []storeIndexChunkMask, more, first bool) error {
			if first {
				p.refs[streamIndex] = storePackedIndexRef{
					hash: hash, page: uint32(pageIndex), segment: uint16(len(segments)),
				}
			}
			entryStart := len(entries)
			for _, entry := range chunk {
				entries = append(entries, storeio.PostingEntry{Chunk: entry.chunk, Bits: entry.mask})
				p.chunkWords++
				p.candidateRows += uint64(bits.OnesCount64(entry.mask))
			}
			segment := storeio.PostingSegment{
				StreamID: uint32(streamIndex + 1), TupleHash: hash,
				Entries: entries[entryStart:],
			}
			if more {
				segment.Next = storeio.PostingLink{
					LogicalID: storePackedIndexFirstLogicalID + uint64(pageIndex+1), Segment: 0,
				}
			}
			segments = append(segments, segment)
			return nil
		},
		func() error {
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
			return nil
		},
	)
	if err != nil {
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
		guess, _ := bits.Mul64(hash, uint64(high))
		g := int(guess)
		switch gh := refs[g].hash; {
		case gh == hash:
			low, high = g, g
		case gh < hash:
			low, high = gallopHash(refs, g+1, high, hash, true)
		default:
			low, high = gallopHash(refs, low, g, hash, false)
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

func gallopHash(refs []storePackedIndexRef, low, high int, hash uint64, forward bool) (int, int) {
	for step := 8; step > 0 && step < high-low; step <<= 1 {
		idx := high - step
		if forward {
			idx = low + step
		}
		h := refs[idx].hash
		if h == hash {
			return idx, idx
		}
		if forward {
			if h < hash {
				low = idx + 1
			} else {
				return low, idx
			}
		} else {
			if h > hash {
				high = idx
			} else {
				return idx + 1, high
			}
		}
	}
	return low, high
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
	idx := it.index
	for {
		if entry, ok := it.entries.Next(); ok {
			runtime.KeepAlive(idx)
			return entry.Chunk, entry.Bits, true
		}
		link := it.segment.Header().Next
		if link == (storeio.PostingLink{}) ||
			link.LogicalID < storePackedIndexFirstLogicalID {
			it.index = nil
			runtime.KeepAlive(idx)
			return 0, 0, false
		}
		page := link.LogicalID - storePackedIndexFirstLogicalID
		if page >= uint64(len(idx.views)) {
			it.index = nil
			runtime.KeepAlive(idx)
			return 0, 0, false
		}
		segment, ok := idx.views[page].SegmentAt(int(link.Segment))
		if !ok || segment.Header().StreamID != it.streamID || segment.Header().TupleHash != it.hash {
			it.index = nil
			runtime.KeepAlive(idx)
			return 0, 0, false
		}
		it.segment = segment
		it.entries = segment.Iterator()
	}
}
