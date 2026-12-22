package seglog

import (
	"encoding/binary"
	"io"

	pb "go.etcd.io/raft/v3/raftpb"
)

// sealedRunRef is the only per-segment/group entry routing state retained by
// Open. Final semantic summaries are streamed into the group's single current
// state and are deliberately absent here.
type sealedRunRef struct {
	SegmentID, GroupID, First, Last uint64
	RouteFirst, RouteLast           uint64
	DescriptorBase                  uint64
	DescriptorCount, BlockEntries   uint32
	ExtentOffset, ExtentBytes       uint64
	Inline                          routeEntry
}

type routeCacheSlot struct {
	segmentID uint64
	groupID   uint64
	stamp     uint64 // 0 = unused; >= 1 = occupied
	ordinal   uint32
	entryLen  uint32
}

// RouteCache charges both pointer-free descriptors and decoded route entries
// at Reserve. Its slots contain zero Go pointers (noscan) and use a bounded
// linear LRU with an optional pointer-free open-addressed hash table (for
// >8 slots) so lookups run in O(1) with zero allocations.
type RouteCache struct {
	slots        []routeCacheSlot
	hash         []uint32 // 0 = empty, slotIndex+1 = occupied; nil when len(slots) <= 8
	arena        []routeEntry
	entriesBlock int
	clock        uint64
	freeCursor   int // next slot to try before scanning for LRU victim
}

func routeCacheKeyHash(segmentID, groupID uint64, ordinal uint32) uint64 {
	h := segmentID ^ (groupID * 0x9e3779b97f4a7c15) ^ (uint64(ordinal) * 0xbf58476d1ce4e5b9)
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	return h ^ (h >> 31)
}

func (c *RouteCache) Reserve(slots, entriesPerBlock int) error {
	if slots < 0 || entriesPerBlock <= 0 || slots > 1<<16 || entriesPerBlock > 1<<20 || slots != 0 && entriesPerBlock > int(^uint(0)>>1)/slots {
		return ErrBounds
	}
	c.slots = make([]routeCacheSlot, slots)
	c.arena = make([]routeEntry, slots*entriesPerBlock)
	c.entriesBlock = entriesPerBlock
	c.clock = 0
	c.freeCursor = 0
	if slots > 8 {
		size := 16
		for size < slots*2 {
			size <<= 1
		}
		c.hash = make([]uint32, size)
	} else {
		c.hash = nil
	}
	return nil
}

func (c *RouteCache) slotEntries(i int) []routeEntry {
	base := i * c.entriesBlock
	n := int(c.slots[i].entryLen)
	return c.arena[base : base+n : base+n]
}

func (c *RouteCache) get(segmentID, groupID uint64, ordinal uint32) ([]routeEntry, bool) {
	if len(c.hash) != 0 {
		mask := uint64(len(c.hash) - 1)
		for at := routeCacheKeyHash(segmentID, groupID, ordinal) & mask; ; at = (at + 1) & mask {
			v := c.hash[at]
			if v == 0 {
				return nil, false
			}
			i := int(v - 1)
			slot := &c.slots[i]
			if slot.stamp != 0 && slot.segmentID == segmentID && slot.groupID == groupID && slot.ordinal == ordinal {
				slot.stamp = c.tick()
				return c.slotEntries(i), true
			}
		}
	}
	for i := range c.slots {
		slot := &c.slots[i]
		if slot.stamp != 0 && slot.segmentID == segmentID && slot.groupID == groupID && slot.ordinal == ordinal {
			slot.stamp = c.tick()
			return c.slotEntries(i), true
		}
	}
	return nil, false
}

func (c *RouteCache) put(segmentID, groupID uint64, ordinal uint32, decoded []routeEntry) []routeEntry {
	i := c.victimIndex(len(decoded))
	if i < 0 {
		return decoded
	}
	slot := &c.slots[i]
	if slot.stamp != 0 && len(c.hash) != 0 {
		c.hashDelete(slot.segmentID, slot.groupID, slot.ordinal, i)
	}
	base := i * c.entriesBlock
	copy(c.arena[base:base+len(decoded)], decoded)
	slot.segmentID = segmentID
	slot.groupID = groupID
	slot.ordinal = ordinal
	slot.entryLen = uint32(len(decoded))
	slot.stamp = c.tick()
	if len(c.hash) != 0 {
		c.hashInsert(segmentID, groupID, ordinal, i)
	}
	return c.arena[base : base+len(decoded) : base+len(decoded)]
}

func (c *RouteCache) victimIndex(entries int) int {
	if entries > c.entriesBlock || len(c.slots) == 0 {
		return -1
	}
	for c.freeCursor < len(c.slots) {
		i := c.freeCursor
		c.freeCursor++
		if c.slots[i].stamp == 0 {
			return i
		}
	}
	victim := 0
	for i := range c.slots {
		if c.slots[i].stamp == 0 {
			return i
		}
		if c.slots[i].stamp < c.slots[victim].stamp {
			victim = i
		}
	}
	return victim
}

func (c *RouteCache) hashInsert(segmentID, groupID uint64, ordinal uint32, slotIdx int) {
	mask := uint64(len(c.hash) - 1)
	at := routeCacheKeyHash(segmentID, groupID, ordinal) & mask
	for c.hash[at] != 0 {
		at = (at + 1) & mask
	}
	c.hash[at] = uint32(slotIdx) + 1
}

// hashDelete removes slotIdx using backward-shift deletion so c.hash never
// accumulates tombstones or requires rehashing.
func (c *RouteCache) hashDelete(segmentID, groupID uint64, ordinal uint32, slotIdx int) {
	mask := uint64(len(c.hash) - 1)
	target := uint32(slotIdx) + 1
	at := routeCacheKeyHash(segmentID, groupID, ordinal) & mask
	for {
		v := c.hash[at]
		if v == 0 {
			return
		}
		if v == target {
			break
		}
		at = (at + 1) & mask
	}
	hole := at
	for {
		next := (at + 1) & mask
		v := c.hash[next]
		if v == 0 {
			c.hash[hole] = 0
			return
		}
		s := &c.slots[v-1]
		home := routeCacheKeyHash(s.segmentID, s.groupID, s.ordinal) & mask
		// Shift entry into hole when hole lies cyclically in [home, next).
		if (next > hole && (home <= hole || home > next)) ||
			(next < hole && (home <= hole && home > next)) {
			c.hash[hole] = v
			hole = next
		}
		at = next
	}
}

func (c *RouteCache) tick() uint64 {
	if c.clock == ^uint64(0) {
		for i := range c.slots {
			c.slots[i].stamp = 0
		}
		clear(c.hash)
		c.clock = 0
		c.freeCursor = 0
	}
	c.clock++
	return c.clock
}

type RouteReadMetrics struct {
	MetadataCalls, MetadataBytes uint64
	CacheHits, CacheMisses       uint64
}

// LazyRouteReader performs exact metadata reads for one exact segment fd.
// It is intentionally single-lane: auth hash, scratch, cache, and metrics are
// mutable. Concurrent schedulers reserve one reader per lane instead of sharing
// a reader behind a lock. routeBuffer is caller-owned
// bounded scratch and must be at least sealedMaxBlockRouteBytes for every valid sealed
// block. Point returns a value copied from bounded cache or the run's inline
// route; it never returns scratch-backed data.
type LazyRouteReader struct {
	reader      io.ReaderAt
	segmentID   uint64
	logID       [16]byte
	auth        routeAuthWorkspace
	descriptor  [sealedRouteDescriptorBytes]byte
	routeBuffer []byte
	decode      []routeEntry
	cache       RouteCache
	metrics     RouteReadMetrics
}

func NewLazyRouteReader(reader io.ReaderAt, key [32]byte, logID [16]byte, segmentID uint64, cacheSlots int) (*LazyRouteReader, error) {
	return newLazyRouteReader(reader, key, logID, segmentID, cacheSlots, false)
}

func newLazyRouteReader(reader io.ReaderAt, key [32]byte, logID [16]byte, segmentID uint64, cacheSlots int, allowZeroKey bool) (*LazyRouteReader, error) {
	if reader == nil || !allowZeroKey && key == ([32]byte{}) || logID == ([16]byte{}) || segmentID == 0 {
		return nil, ErrBounds
	}
	r := &LazyRouteReader{reader: reader, segmentID: segmentID, logID: logID, auth: newRouteAuthWorkspace(key), routeBuffer: make([]byte, sealedMaxBlockRouteBytes), decode: make([]routeEntry, sealedDefaultBlockEntries)}
	if err := r.cache.Reserve(cacheSlots, sealedDefaultBlockEntries); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *LazyRouteReader) Metrics() RouteReadMetrics { return r.metrics }

func (r *LazyRouteReader) loadBlock(run sealedRunRef, routeFirst, routeLast uint64, ordinal uint32) ([]routeEntry, error) {
	if entries, ok := r.cache.get(run.SegmentID, run.GroupID, ordinal); ok {
		r.metrics.CacheHits++
		return entries, nil
	}
	r.metrics.CacheMisses++
	if run.DescriptorBase > sealedMaxSegmentBytes || uint64(ordinal)*sealedRouteDescriptorBytes > sealedMaxSegmentBytes-run.DescriptorBase {
		return nil, ErrCorrupt
	}
	descriptorOffset := run.DescriptorBase + uint64(ordinal)*sealedRouteDescriptorBytes
	if err := r.readAt(r.descriptor[:], descriptorOffset); err != nil {
		return nil, err
	}
	payloadBytes := binary.LittleEndian.Uint32(r.descriptor[4:8])
	if payloadBytes == 0 || payloadBytes > sealedMaxBlockRouteBytes {
		return nil, ErrCorrupt
	}
	payloadOffset := binary.LittleEndian.Uint32(r.descriptor[0:4])
	if uint64(payloadOffset)+uint64(payloadBytes) > sealedMaxSegmentBytes {
		return nil, ErrCorrupt
	}
	payload := r.routeBuffer[:payloadBytes]
	if err := r.readAt(payload, uint64(payloadOffset)); err != nil {
		return nil, err
	}
	descriptor, err := r.auth.unmarshalRouteDescriptor(r.descriptor[:], payload, r.logID, run.SegmentID, run.GroupID, ordinal)
	if err != nil || descriptor.Entries > uint32(len(r.decode)) {
		return nil, ErrCorrupt
	}
	first := routeFirst + uint64(ordinal)*uint64(run.BlockEntries)
	if first > routeLast {
		return nil, ErrCorrupt
	}
	expected := min(uint64(run.BlockEntries), routeLast-first+1)
	descriptorExtentEnd, runExtentEnd := uint64(descriptor.ExtentOffset)+uint64(descriptor.ExtentBytes), run.ExtentOffset+run.ExtentBytes
	if uint64(descriptor.Entries) != expected || uint64(descriptor.ExtentOffset) < run.ExtentOffset || descriptorExtentEnd < uint64(descriptor.ExtentOffset) || runExtentEnd < run.ExtentOffset || descriptorExtentEnd > runExtentEnd {
		return nil, ErrCorrupt
	}
	decoded, err := decodeRoutePayload(payload, descriptor.Entries, r.decode[:0])
	if err != nil {
		return nil, err
	}
	for i := range decoded {
		end := decoded[i].ExtentOffset + decoded[i].ExtentBytes
		if decoded[i].ExtentOffset < uint64(descriptor.ExtentOffset) || end < decoded[i].ExtentOffset || end > descriptorExtentEnd {
			return nil, ErrCorrupt
		}
	}
	return r.cache.put(run.SegmentID, run.GroupID, ordinal, decoded), nil
}

func (r *LazyRouteReader) Point(run sealedRunRef, index uint64) (routeEntry, error) {
	routeFirst, routeLast := run.RouteFirst, run.RouteLast
	if routeFirst == 0 {
		routeFirst, routeLast = run.First, run.Last
	}
	if run.SegmentID != r.segmentID || index < run.First || index > run.Last || run.First == 0 {
		return routeEntry{}, errBoundsRouteRun
	}
	if run.DescriptorCount == 0 {
		if run.First != run.Last || !validRouteEntry(run.Inline) {
			return routeEntry{}, ErrCorrupt
		}
		return run.Inline, nil
	}
	if run.BlockEntries == 0 {
		return routeEntry{}, ErrCorrupt
	}
	if index < routeFirst || index > routeLast {
		return routeEntry{}, ErrCorrupt
	}
	ordinal64 := (index - routeFirst) / uint64(run.BlockEntries)
	if ordinal64 >= uint64(run.DescriptorCount) || ordinal64 > uint64(^uint32(0)) {
		return routeEntry{}, ErrCorrupt
	}
	entries, err := r.loadBlock(run, routeFirst, routeLast, uint32(ordinal64))
	if err != nil {
		return routeEntry{}, err
	}
	position := index - (routeFirst + ordinal64*uint64(run.BlockEntries))
	if position >= uint64(len(entries)) {
		return routeEntry{}, ErrCorrupt
	}
	return entries[position], nil
}

// RangeInto resolves a contiguous index range [lo, hi) within one sealed run
// into dst without per-entry lock/cache overhead. Caller guarantees len(dst) == hi-lo.
func (r *LazyRouteReader) RangeInto(run sealedRunRef, lo, hi uint64, dst []EntryLocation) error {
	if lo >= hi || uint64(len(dst)) != hi-lo {
		return ErrBounds
	}
	routeFirst, routeLast := run.RouteFirst, run.RouteLast
	if routeFirst == 0 {
		routeFirst, routeLast = run.First, run.Last
	}
	if run.SegmentID != r.segmentID || lo < run.First || hi-1 > run.Last || run.First == 0 {
		return errBoundsRouteRun
	}
	if run.DescriptorCount == 0 {
		if run.First != run.Last || lo != run.First || hi != lo+1 || !validRouteEntry(run.Inline) {
			return ErrCorrupt
		}
		route := run.Inline
		dst[0] = EntryLocation{
			SegmentID:  run.SegmentID,
			Offset:     route.ExtentOffset,
			Bytes:      route.ExtentBytes,
			Index:      lo,
			Term:       route.Term,
			Type:       pb.EntryType(route.Type),
			DataOffset: route.DataOffset,
			DataBytes:  route.DataBytes,
			BatchID:    route.BatchID,
			ExtentID:   route.ExtentID,
		}
		return nil
	}
	if run.BlockEntries == 0 || lo < routeFirst || hi-1 > routeLast {
		return ErrCorrupt
	}
	blockSize := uint64(run.BlockEntries)
	out := 0
	for index := lo; index < hi; {
		ordinal64 := (index - routeFirst) / blockSize
		if ordinal64 >= uint64(run.DescriptorCount) || ordinal64 > uint64(^uint32(0)) {
			return ErrCorrupt
		}
		entries, err := r.loadBlock(run, routeFirst, routeLast, uint32(ordinal64))
		if err != nil {
			return err
		}
		blockFirst := routeFirst + ordinal64*blockSize
		pos := index - blockFirst
		if pos >= uint64(len(entries)) {
			return ErrCorrupt
		}
		avail := uint64(len(entries)) - pos
		take := min(avail, hi-index)
		for i := uint64(0); i < take; i++ {
			route := entries[pos+i]
			dst[out] = EntryLocation{
				SegmentID:  run.SegmentID,
				Offset:     route.ExtentOffset,
				Bytes:      route.ExtentBytes,
				Index:      index + i,
				Term:       route.Term,
				Type:       pb.EntryType(route.Type),
				DataOffset: route.DataOffset,
				DataBytes:  route.DataBytes,
				BatchID:    route.BatchID,
				ExtentID:   route.ExtentID,
			}
			out++
		}
		index += take
	}
	return nil
}

func (r *LazyRouteReader) readAt(dst []byte, offset uint64) error {
	if offset > uint64(^uint64(0)>>1) {
		return ErrCorrupt
	}
	n, err := r.reader.ReadAt(dst, int64(offset))
	r.metrics.MetadataCalls++
	r.metrics.MetadataBytes += uint64(n)
	if err != nil {
		return err
	}
	if n != len(dst) {
		return io.ErrUnexpectedEOF
	}
	return nil
}
