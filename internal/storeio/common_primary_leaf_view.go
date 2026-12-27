package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/bits"
)

// CommonPrimaryLeafView is a borrowed, allocation-free read view over one
// admitted leaf image. It is produced by OpenCommonPrimaryLeaf after full
// structural validation, so every read method may trust the layout; the view
// aliases the page bytes and is valid only while that page lease is held.
type CommonPrimaryLeafView struct {
	header     CommonPrimaryLeafHeader
	class      CommonPrimaryLeafClass
	seed       [16]byte
	page       []byte
	payload    []byte
	count      uint16
	stashCount uint8
	layout     commonPrimaryLeafLayout
	bounds     CommonPrimaryLeafBounds
}

// AdmittedCommonPrimaryLeaf reconstructs a leaf whose common framing, exact
// selector, succinct metadata, hash tables, lexical rows, and overflow
// references were already fully validated by PageCache admission. Calling it
// on arbitrary bytes is invalid.
func AdmittedCommonPrimaryLeaf(
	src []byte,
	seed [16]byte,
	bucket BucketID,
	bounds CommonPrimaryLeafBounds,
) CommonPrimaryLeafView {
	pageHeader, _ := decodePageHeader(src)
	payloadEnd := PageHeaderSize + int(pageHeader.PayloadLength)
	payload := src[PageHeaderSize:payloadEnd:payloadEnd]
	class := CommonPrimaryLeafClass(payload[2] & 0x7f)
	count := 0
	if payload[2]&0x80 == 0 {
		count = int(payload[0]) + 1
	}
	layout := commonPrimaryLeafLayoutFor(
		class, count, int(pageHeader.PageSize),
	)
	return CommonPrimaryLeafView{
		header: CommonPrimaryLeafHeader{
			StoreID: pageHeader.StoreID, Generation: pageHeader.Generation,
			Bucket: bucket, PageSize: pageHeader.PageSize,
		},
		class: class, seed: seed,
		page:    src[:int(pageHeader.PageSize):int(pageHeader.PageSize)],
		payload: payload, count: uint16(count), stashCount: payload[1],
		layout: layout, bounds: bounds,
	}
}

func (v *CommonPrimaryLeafView) validate(logicalID uint64) error {
	boundaries := int(v.count) + 1
	stashBitmapBits := v.class.stashSlots()
	if v.class == CommonPrimaryLeafNarrow {
		stashBitmapBits = 0
	}
	ones := 0
	for index := 0; index < v.layout.highBytes; index++ {
		ones += bits.OnesCount8(v.payload[v.layout.highStart+index])
	}
	if ones != boundaries ||
		!commonPrimaryLeafUnusedBitsZero(
			v.payload[v.layout.keyLengthStart:v.layout.overflowStart],
			int(v.count)*7,
		) ||
		!commonPrimaryLeafUnusedBitsZero(
			v.payload[v.layout.overflowStart:v.layout.lowStart],
			int(v.count),
		) ||
		!commonPrimaryLeafUnusedBitsZero(
			v.payload[v.layout.stashBitmap:v.layout.stashBitmap+v.layout.stashBitmapLen],
			stashBitmapBits,
		) {
		return fmt.Errorf("%w: compact metadata", ErrCommonPrimaryLeafCorrupt)
	}
	for index := 0; index < boundaries; index += v.layout.checkpointStride {
		want, ok := commonPrimaryLeafSelectFromStart(
			v.payload, &v.layout, index,
		)
		at := v.layout.checkpointStart +
			(index/v.layout.checkpointStride)*v.layout.checkpointWidth
		got := int(v.payload[at])
		if v.layout.checkpointWidth == 2 {
			got = int(binary.LittleEndian.Uint16(v.payload[at:]))
		}
		if !ok || got != want {
			return fmt.Errorf("%w: checkpoint", ErrCommonPrimaryLeafCorrupt)
		}
	}
	var seen [4]uint64
	var wantFilter [commonPrimaryLeafNarrowFilter]byte
	var wantWide [commonPrimaryLeafWideHash]byte
	live, stash := 0, 0
	for slot := range CommonPrimaryLeafNormalSlots {
		control := v.payload[v.layout.controlStart+slot]
		rank := v.payload[v.layout.normalRankStart+slot]
		if control == 0 {
			if rank != 0 {
				return fmt.Errorf("%w: empty normal rank", ErrCommonPrimaryLeafCorrupt)
			}
			continue
		}
		if control&commonPrimaryLeafControlLive == 0 ||
			int(rank) >= int(v.count) ||
			!v.validateSlotRank(uint8(slot), int(rank), control, &seen) {
			return fmt.Errorf("%w: normal slot", ErrCommonPrimaryLeafCorrupt)
		}
		live++
	}
	for index := 0; index < v.class.stashSlots(); index++ {
		rankCode := v.payload[v.layout.stashRankStart+index]
		isLive := rankCode != 0
		rank := int(rankCode) - 1
		if v.class == CommonPrimaryLeafWide {
			isLive = v.payload[v.layout.stashBitmap+index/8]&
				(byte(1)<<uint(index&7)) != 0
			rank = int(rankCode)
		}
		if !isLive {
			if rankCode != 0 ||
				v.class == CommonPrimaryLeafNarrow &&
					v.payload[v.layout.stashTagStart+index] != 0 {
				return fmt.Errorf("%w: empty stash", ErrCommonPrimaryLeafCorrupt)
			}
			continue
		}
		if rank >= int(v.count) ||
			!v.validateSlotRank(
				uint8(CommonPrimaryLeafNormalSlots+index),
				rank, 0, &seen,
			) {
			return fmt.Errorf("%w: stash slot", ErrCommonPrimaryLeafCorrupt)
		}
		key, _, ok := v.keyAt(rank)
		if !ok {
			return fmt.Errorf("%w: stash key", ErrCommonPrimaryLeafCorrupt)
		}
		hash := commonPrimaryLeafHash(v.seed, key)
		if v.class == CommonPrimaryLeafNarrow {
			if v.payload[v.layout.stashTagStart+index] != byte(hash>>56) {
				return fmt.Errorf("%w: stash tag", ErrCommonPrimaryLeafCorrupt)
			}
			commonPrimaryLeafFilterAdd(wantFilter[:], hash)
		} else {
			home := int(hash>>32) & (commonPrimaryLeafWideHash - 1)
			for probe := range commonPrimaryLeafWideHash {
				at := (home + probe) & (commonPrimaryLeafWideHash - 1)
				if wantWide[at] == 0 {
					wantWide[at] = byte(index + 1)
					break
				}
			}
		}
		stash++
		live++
	}
	if live != int(v.count) || stash != int(v.stashCount) {
		return fmt.Errorf("%w: live counts", ErrCommonPrimaryLeafCorrupt)
	}
	if v.class == CommonPrimaryLeafNarrow &&
		!bytes.Equal(
			wantFilter[:],
			v.payload[v.layout.filterStart:v.layout.filterStart+v.layout.filterLen],
		) {
		return fmt.Errorf("%w: stash filter", ErrCommonPrimaryLeafCorrupt)
	}
	if v.class == CommonPrimaryLeafWide &&
		!bytes.Equal(
			wantWide[:],
			v.payload[v.layout.stashHashStart:v.layout.stashHashStart+v.layout.stashHashLen],
		) {
		return fmt.Errorf("%w: wide stash directory", ErrCommonPrimaryLeafCorrupt)
	}
	var previousKey []byte
	for rank := 0; rank < int(v.count); rank++ {
		if seen[rank>>6]&(uint64(1)<<uint(rank&63)) == 0 {
			return fmt.Errorf("%w: missing rank", ErrCommonPrimaryLeafCorrupt)
		}
		key, valueStart, end, ok := v.keyBounds(rank)
		if !ok || valueStart >= end {
			return fmt.Errorf("%w: lexical record", ErrCommonPrimaryLeafCorrupt)
		}
		if rank != 0 && bytes.Compare(previousKey, key) >= 0 {
			return fmt.Errorf("%w: lexical order", ErrCommonPrimaryLeafCorrupt)
		}
		previousKey = key
		if v.rankOverflow(rank) {
			if end-valueStart != PageRefSize ||
				!pageRefReservedZero(v.payload[valueStart:end]) ||
				!commonPrimaryLeafValidateOverflow(
					decodePageRef(v.payload[valueStart:end]),
					logicalID, v.header.Generation, v.bounds,
				) {
				return fmt.Errorf("%w: overflow descriptor", ErrCommonPrimaryLeafCorrupt)
			}
		}
	}
	first, firstOK := v.boundary(0)
	last, lastOK := v.boundary(int(v.count))
	if !firstOK || int(first) != v.layout.heapStart ||
		!lastOK || int(last) != len(v.payload) {
		return fmt.Errorf("%w: terminal boundaries", ErrCommonPrimaryLeafCorrupt)
	}
	return nil
}

func commonPrimaryLeafUnusedBitsZero(encoded []byte, usedBits int) bool {
	if len(encoded) == 0 {
		return usedBits == 0
	}
	if usedBits&7 == 0 {
		return true
	}
	return encoded[len(encoded)-1]&^byte((1<<uint(usedBits&7))-1) == 0
}

func (v *CommonPrimaryLeafView) validateSlotRank(
	slot uint8, rank int, control byte, seen *[4]uint64,
) bool {
	bit := uint64(1) << uint(rank&63)
	if seen[rank>>6]&bit != 0 {
		return false
	}
	key, _, ok := v.keyAt(rank)
	if !ok {
		return false
	}
	if int(slot) < CommonPrimaryLeafNormalSlots {
		hash := commonPrimaryLeafHash(v.seed, key)
		if control&commonPrimaryLeafControlTag != byte(hash>>57) ||
			!commonPrimaryLeafNormalCandidate(hash, slot) {
			return false
		}
	}
	seen[rank>>6] |= bit
	return true
}

func commonPrimaryLeafNextHighBitAt(
	payload []byte, highStart, highBytes, position int,
) (int, bool) {
	if position < 0 || position >= highBytes*8 {
		return 0, false
	}
	byteIndex := position / 8
	value := payload[highStart+byteIndex] &^
		(byte(1)<<uint(position&7) - 1)
	for {
		if value != 0 {
			return byteIndex*8 + bits.TrailingZeros8(value), true
		}
		byteIndex++
		if byteIndex >= highBytes {
			return 0, false
		}
		value = payload[highStart+byteIndex]
	}
}

func (v *CommonPrimaryLeafView) boundary(index int) (uint16, bool) {
	if index < 0 || index > int(v.count) {
		return 0, false
	}
	checkpoint := index / v.layout.checkpointStride
	baseIndex := checkpoint * v.layout.checkpointStride
	at := v.layout.checkpointStart + checkpoint*v.layout.checkpointWidth
	position := int(v.payload[at])
	if v.layout.checkpointWidth == 2 {
		position = int(binary.LittleEndian.Uint16(v.payload[at:]))
	}
	if position < 0 || position >= v.layout.highBytes*8 ||
		v.payload[v.layout.highStart+position/8]&
			(byte(1)<<uint(position&7)) == 0 {
		return 0, false
	}
	for current := baseIndex; current < index; current++ {
		next, ok := commonPrimaryLeafNextHighBitAt(
			v.payload, v.layout.highStart, v.layout.highBytes, position+1,
		)
		if !ok {
			return 0, false
		}
		position = next
	}
	high := position - index
	if high < 0 ||
		high >= len(v.page)>>commonPrimaryLeafLowerBits {
		return 0, false
	}
	return uint16(high<<commonPrimaryLeafLowerBits) |
		uint16(v.payload[v.layout.lowStart+index]), true
}

func (v *CommonPrimaryLeafView) recordBounds(
	rank int,
) (int, int, bool) {
	if rank < 0 || rank >= int(v.count) {
		return 0, 0, false
	}
	start, ok := v.boundary(rank)
	if !ok {
		return 0, 0, false
	}
	position := int(start>>commonPrimaryLeafLowerBits) + rank
	nextPosition, ok := commonPrimaryLeafNextHighBitAt(
		v.payload, v.layout.highStart, v.layout.highBytes, position+1,
	)
	if !ok {
		return 0, 0, false
	}
	nextRank := rank + 1
	end := uint16(
		(nextPosition-nextRank)<<commonPrimaryLeafLowerBits,
	) | uint16(v.payload[v.layout.lowStart+nextRank])
	return int(start), int(end), end > start
}

func (v *CommonPrimaryLeafView) keyBounds(
	rank int,
) (key []byte, valueStart, end int, ok bool) {
	start, end, ok := v.recordBounds(rank)
	if !ok {
		return nil, 0, 0, false
	}
	length := commonPrimaryLeafKeyCode(v.payload, &v.layout, rank)
	if length == 0 {
		return nil, 0, 0, false
	}
	if length == commonPrimaryLeafEscapeLength {
		if start >= end {
			return nil, 0, 0, false
		}
		length = int(v.payload[start]) + 1
		if length < commonPrimaryLeafEscapeLength ||
			length > CommonPrimaryLeafMaxKeyBytes {
			return nil, 0, 0, false
		}
		start++
	}
	if start+length >= end {
		return nil, 0, 0, false
	}
	return v.payload[start : start+length : start+length],
		start + length, end, true
}

func (v *CommonPrimaryLeafView) keyAt(
	rank int,
) (key []byte, valueStart int, ok bool) {
	key, valueStart, _, ok = v.keyBounds(rank)
	return key, valueStart, ok
}

func (v *CommonPrimaryLeafView) rankOverflow(rank int) bool {
	return v.payload[v.layout.overflowStart+rank/8]&
		(byte(1)<<uint(rank&7)) != 0
}

// HasOverflowRows reports whether any live row stores its value out of line. It
// reads only the overflow bitmap, so the checkpoint fast path can skip the
// per-row rewrite scan for the common all-inline leaf without opening a value.
func (v *CommonPrimaryLeafView) HasOverflowRows() bool {
	if v == nil || v.count == 0 {
		return false
	}
	for _, b := range v.payload[v.layout.overflowStart:v.layout.lowStart] {
		if b != 0 {
			return true
		}
	}
	return false
}

// RewriteOverflowRefs rewrites, in place, every out-of-line value descriptor in
// payload whose head ref resolve maps to a different PageRef. payload must be the
// payload region of a byte-for-byte copy of this view's raw-class leaf page: the
// checkpoint materialize copies the volatile leaf verbatim into a durable page,
// then calls this to swap each volatile chain head for the durable head it minted
// in the checkpoint transaction. Row geometry is taken from the view (identical
// to payload at call time); resolve receives the current head and returns the ref
// to store, returning the same ref to leave a row untouched so a durable head
// carried forward from a prior checkpoint costs only the resolve call. The caller
// reseals the page. It allocates nothing.
func (v *CommonPrimaryLeafView) RewriteOverflowRefs(
	payload []byte,
	resolve func(head PageRef) (PageRef, error),
) error {
	if v == nil {
		return nil
	}
	if len(payload) != len(v.payload) {
		return fmt.Errorf(
			"%w: overflow rewrite payload width", ErrCommonPrimaryLeafCorrupt,
		)
	}
	for rank := 0; rank < int(v.count); rank++ {
		if !v.rankOverflow(rank) {
			continue
		}
		_, valueStart, end, ok := v.keyBounds(rank)
		if !ok || end-valueStart != PageRefSize {
			return fmt.Errorf(
				"%w: overflow descriptor", ErrCommonPrimaryLeafCorrupt,
			)
		}
		head := decodePageRef(payload[valueStart:end])
		next, err := resolve(head)
		if err != nil {
			return err
		}
		if next != head {
			encodePageRef(payload[valueStart:end], next)
		}
	}
	return nil
}

// Header returns the leaf's stable identity; the zero value for a nil view.
func (v *CommonPrimaryLeafView) Header() CommonPrimaryLeafHeader {
	if v == nil {
		return CommonPrimaryLeafHeader{}
	}
	return v.header
}

// Len returns the number of live records in the leaf.
func (v *CommonPrimaryLeafView) Len() int {
	if v == nil {
		return 0
	}
	return int(v.count)
}

// PersistentBytes returns the borrowed on-disk image. It aliases the admitted
// page and must not be mutated or retained past the page's lease.
func (v *CommonPrimaryLeafView) PersistentBytes() []byte {
	if v == nil {
		return nil
	}
	return v.page
}

// Lookup returns the slot and value for key, hashing the key once. The returned
// value borrows the page image and is valid only while the lease is held.
func (v *CommonPrimaryLeafView) Lookup(
	key []byte,
) (uint8, CommonPrimaryLeafValue, bool) {
	if v == nil || len(key) == 0 ||
		len(key) > CommonPrimaryLeafMaxKeyBytes {
		return 0, CommonPrimaryLeafValue{}, false
	}
	return v.LookupHashed(commonPrimaryLeafHash(v.seed, key), key)
}

// LookupHashed is Lookup for a caller that already holds the key's hash and so
// avoids rehashing it.
func (v *CommonPrimaryLeafView) LookupHashed(
	hash uint64, key []byte,
) (uint8, CommonPrimaryLeafValue, bool) {
	slot, raw, overflow, ok := v.LookupRawHashed(hash, key)
	if !ok {
		return 0, CommonPrimaryLeafValue{}, false
	}
	if overflow {
		return slot, CommonPrimaryLeafValue{
			Overflow: decodePageRef(raw),
		}, true
	}
	return slot, CommonPrimaryLeafValue{Inline: raw}, true
}

// LookupRawHashed is the store hot path. Inline bytes and the encoded 32-byte
// overflow descriptor both borrow the admitted page; overflow tells the caller
// whether decoding the descriptor is necessary.
func (v *CommonPrimaryLeafView) LookupRawHashed(
	hash uint64, key []byte,
) (slot uint8, raw []byte, overflow, ok bool) {
	if v == nil || v.count == 0 || len(key) == 0 ||
		len(key) > CommonPrimaryLeafMaxKeyBytes {
		return 0, nil, false, false
	}
	want := commonPrimaryLeafControlLive | byte(hash>>57)
	first, second := commonPrimaryLeafGroups(hash)
	firstHome := uint8(hash>>16) & (commonPrimaryLeafGroupSize - 1)
	secondHome := uint8(hash>>20) & (commonPrimaryLeafGroupSize - 1)
	for groupIndex := range 2 {
		group, home := first, firstHome
		if groupIndex != 0 {
			group, home = second, secondHome
		}
		base := group * commonPrimaryLeafGroupSize
		for ordinal := range uint8(commonPrimaryLeafGroupSize) {
			slot := base + (home+ordinal)&
				(commonPrimaryLeafGroupSize-1)
			if v.payload[v.layout.controlStart+int(slot)] != want {
				continue
			}
			rank := int(v.payload[v.layout.normalRankStart+int(slot)])
			if raw, overflow, ok := v.lookupRankRaw(rank, key); ok {
				return slot, raw, overflow, true
			}
		}
	}
	if v.class == CommonPrimaryLeafWide {
		home := int(hash>>32) & (commonPrimaryLeafWideHash - 1)
		for probe := range commonPrimaryLeafWideHash {
			entry := v.payload[v.layout.stashHashStart+
				(home+probe)&(commonPrimaryLeafWideHash-1)]
			if entry == 0 {
				break
			}
			stash := int(entry) - 1
			rank := int(v.payload[v.layout.stashRankStart+stash])
			if raw, overflow, ok := v.lookupRankRaw(rank, key); ok {
				return uint8(CommonPrimaryLeafNormalSlots + stash),
					raw, overflow, true
			}
		}
		return 0, nil, false, false
	}
	if v.stashCount == 0 ||
		!commonPrimaryLeafFilterMayContain(
			v.payload[v.layout.filterStart:v.layout.filterStart+v.layout.filterLen],
			hash,
		) {
		return 0, nil, false, false
	}
	mask := v.stashMask()
	tag := byte(hash >> 56)
	for mask != 0 {
		stash := bits.TrailingZeros64(mask)
		if v.payload[v.layout.stashTagStart+stash] == tag {
			rank := int(v.payload[v.layout.stashRankStart+stash]) - 1
			if raw, overflow, ok := v.lookupRankRaw(rank, key); ok {
				return uint8(CommonPrimaryLeafNormalSlots + stash),
					raw, overflow, true
			}
		}
		mask &= mask - 1
	}
	return 0, nil, false, false
}

func (v *CommonPrimaryLeafView) lookupRank(
	rank int, key []byte,
) (CommonPrimaryLeafValue, bool) {
	raw, overflow, ok := v.lookupRankRaw(rank, key)
	if !ok {
		return CommonPrimaryLeafValue{}, false
	}
	if overflow {
		return CommonPrimaryLeafValue{Overflow: decodePageRef(raw)}, true
	}
	return CommonPrimaryLeafValue{Inline: raw}, true
}

func (v *CommonPrimaryLeafView) lookupRankRaw(
	rank int, key []byte,
) ([]byte, bool, bool) {
	got, valueStart, end, ok := v.keyBounds(rank)
	if !ok || !bytes.Equal(got, key) {
		return nil, false, false
	}
	return v.payload[valueStart:end:end], v.rankOverflow(rank), true
}

func (v *CommonPrimaryLeafView) stashMask() uint64 {
	if v.class == CommonPrimaryLeafNarrow {
		var mask uint64
		for stash := 0; stash < v.class.stashSlots(); stash++ {
			if v.payload[v.layout.stashRankStart+stash] != 0 {
				mask |= uint64(1) << uint(stash)
			}
		}
		return mask
	}
	if v.layout.stashBitmapLen == 4 {
		return uint64(binary.LittleEndian.Uint32(
			v.payload[v.layout.stashBitmap:],
		))
	}
	return binary.LittleEndian.Uint64(v.payload[v.layout.stashBitmap:])
}

func (v *CommonPrimaryLeafView) slotRank(slot uint8) (int, bool) {
	if v == nil || int(slot) >= v.class.slots() {
		return 0, false
	}
	if int(slot) < CommonPrimaryLeafNormalSlots {
		if v.payload[v.layout.controlStart+int(slot)] == 0 {
			return 0, false
		}
		return int(v.payload[v.layout.normalRankStart+int(slot)]), true
	}
	stash := int(slot) - CommonPrimaryLeafNormalSlots
	if v.class == CommonPrimaryLeafNarrow {
		rank := v.payload[v.layout.stashRankStart+stash]
		if rank == 0 {
			return 0, false
		}
		return int(rank) - 1, true
	}
	if v.payload[v.layout.stashBitmap+stash/8]&
		(byte(1)<<uint(stash&7)) == 0 {
		return 0, false
	}
	return int(v.payload[v.layout.stashRankStart+stash]), true
}

// LookupSlot returns the value at a known stable slot, verifying key still
// occupies it. It is the slot-addressed read used once a caller already holds
// the slot from a prior lookup or a locator.
func (v *CommonPrimaryLeafView) LookupSlot(
	slot uint8, key []byte,
) (CommonPrimaryLeafValue, bool) {
	rank, ok := v.slotRank(slot)
	if !ok {
		return CommonPrimaryLeafValue{}, false
	}
	return v.lookupRank(rank, key)
}

// LowerBound returns the lexical rank of the first key greater than or equal to
// key, in [0, Len]. It is the entry point for ordered range and prefix scans.
func (v *CommonPrimaryLeafView) LowerBound(key []byte) int {
	if v == nil {
		return 0
	}
	low, high := 0, int(v.count)
	for low < high {
		middle := int(uint(low+high) >> 1)
		got, _, _ := v.keyAt(middle)
		if bytes.Compare(got, key) < 0 {
			low = middle + 1
		} else {
			high = middle
		}
	}
	return low
}

// CommonPrimaryLeafIterator is an allocation-free cursor over a leaf's rows in
// ascending key order. It decodes each key and value lazily against the borrowed
// page image; results are valid only until the next advance or page release.
type CommonPrimaryLeafIterator struct {
	payload  []byte
	layout   commonPrimaryLeafLayout
	upper    []byte
	prefix   []byte
	count    uint16
	rank     uint16
	bitPos   uint16
	offset   uint16
	finished bool
}

// AllRows returns an iterator over every row in ascending key order.
func (v *CommonPrimaryLeafView) AllRows() CommonPrimaryLeafIterator {
	return v.iteratorAt(0, nil, nil)
}

// Range returns an iterator over rows with key in [lower, upper). A nil upper
// runs to the end of the leaf.
func (v *CommonPrimaryLeafView) Range(
	lower, upper []byte,
) CommonPrimaryLeafIterator {
	return v.iteratorAt(v.LowerBound(lower), upper, nil)
}

func (v *CommonPrimaryLeafView) iteratorAt(
	rank int, upper, prefix []byte,
) CommonPrimaryLeafIterator {
	it := CommonPrimaryLeafIterator{
		upper: upper, prefix: prefix, rank: uint16(rank),
	}
	if v == nil || rank >= int(v.count) {
		it.finished = true
		return it
	}
	offset, ok := v.boundary(rank)
	if !ok {
		it.finished = true
		return it
	}
	it.payload = v.payload
	it.layout = v.layout
	it.count = v.count
	it.offset = offset
	it.bitPos = uint16(int(offset>>commonPrimaryLeafLowerBits) + rank)
	return it
}

// Next returns the next row, or false when the iterator is exhausted. The row's
// Key and inline bytes borrow the page image and are valid only until the next
// call or page release.
func (it *CommonPrimaryLeafIterator) Next() (
	CommonPrimaryLeafRow, bool,
) {
	key, inline, overflow, ok := it.NextBorrowed()
	return CommonPrimaryLeafRow{
		Key: key,
		Value: CommonPrimaryLeafValue{
			Inline: inline, Overflow: overflow,
		},
	}, ok
}

// NextBorrowed is the scan hot path. It avoids constructing the larger tagged
// value wrapper when callers consume inline JSON directly.
func (it *CommonPrimaryLeafIterator) NextBorrowed() (
	key, inline []byte, overflow PageRef, ok bool,
) {
	key, raw, isOverflow, ok := it.NextRawBorrowed()
	if !ok {
		return nil, nil, PageRef{}, false
	}
	if isOverflow {
		return key, nil, decodePageRef(raw), true
	}
	return key, raw, PageRef{}, true
}

// NextRawBorrowed is the lowest-level scan step: it yields the next key and its
// raw bytes (inline JSON or the encoded overflow descriptor, distinguished by
// overflow) without decoding, so a scan that only needs inline values never
// constructs a value wrapper. All slices borrow the page image.
func (it *CommonPrimaryLeafIterator) NextRawBorrowed() (
	key, raw []byte, overflow, ok bool,
) {
	if it == nil || it.finished || it.rank >= it.count {
		return nil, nil, false, false
	}
	rank := int(it.rank)
	nextPosition, ok := commonPrimaryLeafNextHighBitAt(
		it.payload, it.layout.highStart, it.layout.highBytes,
		int(it.bitPos)+1,
	)
	if !ok {
		it.finished = true
		return nil, nil, false, false
	}
	nextRank := rank + 1
	end := uint16(
		(nextPosition-nextRank)<<commonPrimaryLeafLowerBits,
	) | uint16(it.payload[it.layout.lowStart+nextRank])
	keyLength := commonPrimaryLeafKeyCode(
		it.payload, &it.layout, rank,
	)
	start := int(it.offset)
	if keyLength == commonPrimaryLeafEscapeLength {
		keyLength = int(it.payload[start]) + 1
		start++
	}
	key = it.payload[start : start+keyLength : start+keyLength]
	if len(it.upper) != 0 && bytes.Compare(key, it.upper) >= 0 ||
		len(it.prefix) != 0 && !bytes.HasPrefix(key, it.prefix) {
		it.finished = true
		return nil, nil, false, false
	}
	valueStart := start + keyLength
	if it.payload[it.layout.overflowStart+rank/8]&
		(byte(1)<<uint(rank&7)) != 0 {
		overflow = true
	}
	raw = it.payload[valueStart:int(end):int(end)]
	it.rank++
	it.bitPos = uint16(nextPosition)
	it.offset = end
	if it.rank >= it.count {
		it.finished = true
	}
	return key, raw, overflow, true
}

func (v *CommonPrimaryLeafView) rankSlots() (
	[CommonPrimaryLeafWideSlots]uint8, bool,
) {
	var slots [CommonPrimaryLeafWideSlots]uint8
	var seen [4]uint64
	for slot := range CommonPrimaryLeafNormalSlots {
		if v.payload[v.layout.controlStart+slot] == 0 {
			continue
		}
		rank := v.payload[v.layout.normalRankStart+slot]
		bit := uint64(1) << uint(rank&63)
		if int(rank) >= int(v.count) || seen[rank>>6]&bit != 0 {
			return slots, false
		}
		seen[rank>>6] |= bit
		slots[rank] = uint8(slot)
	}
	mask := v.stashMask()
	for mask != 0 {
		stash := bits.TrailingZeros64(mask)
		rank := v.payload[v.layout.stashRankStart+stash]
		if v.class == CommonPrimaryLeafNarrow {
			rank--
		}
		bit := uint64(1) << uint(rank&63)
		if int(rank) >= int(v.count) || seen[rank>>6]&bit != 0 {
			return slots, false
		}
		seen[rank>>6] |= bit
		slots[rank] = uint8(CommonPrimaryLeafNormalSlots + stash)
		mask &= mask - 1
	}
	for rank := 0; rank < int(v.count); rank++ {
		if seen[rank>>6]&(uint64(1)<<uint(rank&63)) == 0 {
			return slots, false
		}
	}
	return slots, true
}
