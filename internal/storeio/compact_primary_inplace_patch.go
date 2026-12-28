package storeio

import (
	"bytes"
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/memlife"
)

type inplaceDupScratch struct {
	slots  []uint32 // 1-based index into replacements
	epochs []uint32
	epoch  uint32
	writes []inplaceColumnWrite
}

// Allow two hash slots and four common scalar changes per row. Wider
// patches can grow the write list for one call without pinning it.
const inplaceMaxRetainedWrites = 4 * CompactPrimaryStripeMaxRows

var inplaceDupPool = memlife.NewPool(nil, (*inplaceDupScratch).resetForPool)

func (s *inplaceDupScratch) resetForPool() bool {
	// Slots and epochs are a pair. Keep their lengths for epoch-based reuse.
	const maxSlots = 2 * CompactPrimaryStripeMaxRows
	if cap(s.slots) > maxSlots || cap(s.epochs) > maxSlots {
		s.slots, s.epochs = nil, nil
	}
	s.writes = memlife.ReuseCap(s.writes, inplaceMaxRetainedWrites)
	return true
}

func (s *inplaceDupScratch) reset(minCap int) {
	if len(s.slots) < minCap {
		size := len(s.slots)
		if size < 1024 {
			size = 1024
		}
		for size < minCap {
			size <<= 1
		}
		s.slots = make([]uint32, size)
		s.epochs = make([]uint32, size)
		s.epoch = 1
		return
	}
	s.epoch++
	if s.epoch == 0 {
		clear(s.epochs)
		s.epoch = 1
	}
}

func inplaceKeyHash(key []byte) uint64 {
	const (
		offset64 = uint64(14695981039346656037)
		prime64  = uint64(1099511628211)
	)
	h := offset64
	i := 0
	for ; i+8 <= len(key); i += 8 {
		h ^= binary.LittleEndian.Uint64(key[i:])
		h *= prime64
	}
	for ; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= prime64
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return h
}

type inplaceColumnWrite struct {
	dataOff int // byte offset of packed bit-array relative to page payload start
	bitOff  int // bit offset within page[PageHeaderSize+dataOff:]
	value   uint64
	width   uint8 // bit width (> 0)
	// rows is the column's row count when the write replaces a dictionary entry
	// of at least inplaceLongDictEntry bytes, else 0.
	rows uint16
}

// inplaceLongDictEntry is the length from which a dictionary entry that no row
// uses any more is worth encoding the leaf again to free.
const inplaceLongDictEntry = 32

// TryPatchCompactLeafInPlace patches pure same-shape inline updates directly
// into a copy of stripe.page when every modified column value fits inside its
// existing fixed-width FOR, Date, or Dictionary bit-slot without widening,
// adding dictionary entries, changing shapes, inserting, deleting, or touching
// overflow rows. On VCC1 leaves, independent holes may still be patched in
// place as long as no modified hole is CrossDelta/CrossFD or referenced by one,
// and every CrossDelta/CrossFD hole verifies unchanged against its cached
// reference. On success it updates the page header generation, recomputes the
// page CRC32C trailer, and returns the patched page slice and row count with
// zero full-leaf decode or retraining.
//
// Any ineligible change (insert, delete, overflow, shape change, bit-width
// overflow, missing dictionary entry, stamped/union stripe, duplicate/unsorted
// key, or invalid metadata) fails closed and returns (nil, 0, false, nil) so
// callers fall back cleanly to PatchCompactPrimaryStripeReplacements or
// MergeCompactPrimaryStripe without mutating dst.
func TryPatchCompactLeafInPlace(
	dst []byte,
	header CommonPrimaryLeafHeader,
	stripe *CompactPrimaryStripeView,
	changes []CompactPrimaryChange,
	builder *UnifiedPrimaryLeafBuilder,
) (page []byte, rows int, ok bool, err error) {
	if stripe == nil || builder == nil || stripe.hasUnion || stripe.stamped ||
		len(stripe.page) < PageHeaderSize+PageTrailerSize ||
		len(dst) < len(stripe.page) || len(changes) == 0 || len(changes) > stripe.rows ||
		header.Generation < stripe.header.Generation ||
		header.Generation >= uint64(1)<<48 ||
		commonPrimaryLeafOverlaps(dst[:len(stripe.page)], stripe.page) {
		return nil, 0, false, nil
	}
	if header.StoreID != ([16]byte{}) && header.StoreID != stripe.header.StoreID {
		return nil, 0, false, nil
	}
	var writeStack [64]inplaceColumnWrite
	writes := writeStack[:0]
	var valueBuf [256]byte
	var shapeCache [inplaceCacheMaxShapes]inplaceShapeCache
	var dup *inplaceDupScratch
	// Changes are strictly ascending by key; keep a monotonic rank cursor so
	// subsequent FindKey lookups avoid rescanning [0, minRank).
	minRank := 0
	for i := range changes {
		change := &changes[i]
		if change.Remove || change.Value.IsOverflow() ||
			len(change.Key) == 0 || len(change.Value.Inline) == 0 {
			inplaceDupPool.Put(dup)
			return nil, 0, false, nil
		}
		if i != 0 && bytes.Compare(changes[i-1].Key, change.Key) >= 0 {
			inplaceDupPool.Put(dup)
			return nil, 0, false, nil
		}
		if dup == nil && len(writes)+inplaceCacheMaxHoles > cap(writes) && len(changes) > 8 {
			dup = inplaceDupPool.Get()
			need := min(inplaceMaxRetainedWrites, len(writes)+(len(changes)-i)*4)
			if cap(dup.writes) < need {
				dup.writes = make([]inplaceColumnWrite, 0, need)
			}
			dup.writes = append(dup.writes[:0], writes...)
		}
		var ok bool
		var err error
		var nextMinRank int
		if dup != nil {
			dup.writes, nextMinRank, ok, err = stripe.collectInplaceColumnWritesCached(
				change.Key, change.Value.Inline, builder, &shapeCache, minRank, dup.writes, valueBuf[:0],
			)
		} else {
			writes, nextMinRank, ok, err = stripe.collectInplaceColumnWritesCached(
				change.Key, change.Value.Inline, builder, &shapeCache, minRank, writes, valueBuf[:0],
			)
		}
		if err != nil || !ok {
			inplaceDupPool.Put(dup)
			return nil, 0, false, err
		}
		minRank = nextMinRank
	}
	if dup != nil {
		page, rows, ok, err = applyInplaceColumnWrites(dst, header.Generation, stripe, dup.writes)
		inplaceDupPool.Put(dup)
		return page, rows, ok, err
	}
	return applyInplaceColumnWrites(dst, header.Generation, stripe, writes)
}

const (
	inplaceCacheMaxShapes = 4
	inplaceCacheMaxHoles  = 32
)

type inplaceHoleMeta struct {
	stream   compactStreamView
	dataOff  int
	refHole  int16
	isRef    bool
	isVCCDep bool
	ok       bool
}

type inplaceShapeCache struct {
	loaded   bool
	valid    bool
	hasVCC1  bool
	rows     int
	numHoles int
	template compactPrimaryTemplateView
	holes    [inplaceCacheMaxHoles]inplaceHoleMeta
}

func (stripe *CompactPrimaryStripeView) loadInplaceShapeCache(shape int, out *inplaceShapeCache) bool {
	if out.loaded {
		return out.valid
	}
	out.loaded = true
	entry, entryOK := stripe.shapeEntry(shape)
	if !entryOK || entry.template.holes > inplaceCacheMaxHoles {
		return false
	}
	shapeOff := 0
	if shape != 0 {
		shapeOff = int(binary.LittleEndian.Uint32(stripe.shapeDir[(shape-1)*4:]))
	}
	if shapeOff < 0 || shapeOff+compactPrimaryShapeHeader > len(stripe.shapeData) {
		return false
	}
	templateBytes := int(binary.LittleEndian.Uint32(stripe.shapeData[shapeOff+8:]))
	streamBaseOff := stripe.shapeStart + shapeOff + compactPrimaryShapeHeader + templateBytes
	payloadLen := len(stripe.payload)
	hasVCC1Flag := stripe.payload[11]&compactPrimaryHasVCC1 != 0
	out.hasVCC1 = hasVCC1Flag
	out.template = entry.template
	var refUsedMask uint16
	streamRaw := entry.streamRaw
	holeStreamOff := 0
	for h := 0; h < entry.template.holes; h++ {
		st, adm := admittedCompactStreamWithDict(streamRaw, stripe.dict)
		if !adm || !st.matchesShapeRows(entry.rows, stripe.rows) {
			return false
		}
		refHole := int16(-1)
		isDep := st.kind == compactStreamCrossDelta || st.kind == compactStreamCrossFD
		if hasVCC1Flag && isDep {
			minHdr := vccCrossDeltaHdrBytes
			if st.kind == compactStreamCrossFD {
				minHdr = vccCrossFDHdrBytes
			}
			if len(st.data) < minHdr {
				return false
			}
			rh := int(binary.LittleEndian.Uint16(st.data[0:]))
			if rh >= h || rh >= vccMaxRefHoles {
				return false
			}
			refHole = int16(rh)
			refUsedMask |= 1 << uint(rh)
		}
		dataOff := streamBaseOff + holeStreamOff +
			compactStreamHeader + 2*st.dictCount + len(st.dictData)
		ok := dataOff >= 0 && dataOff+len(st.data) <= payloadLen && !isDep
		out.holes[h] = inplaceHoleMeta{
			stream:   st,
			dataOff:  dataOff,
			refHole:  refHole,
			isVCCDep: isDep,
			ok:       ok,
		}
		streamRaw = streamRaw[st.encoded:]
		holeStreamOff += st.encoded
	}
	if hasVCC1Flag {
		for h := 0; h < min(entry.template.holes, vccMaxRefHoles); h++ {
			if refUsedMask&(1<<uint(h)) != 0 {
				out.holes[h].isRef = true
			}
		}
	}
	out.rows = entry.rows
	out.numHoles = entry.template.holes
	out.valid = true
	return true
}

// findKeyFrom locates key in [minRank, stripe.rows) when minRank > 0
// and falls back cleanly to stripe.FindKey when keys are unsorted.
func (stripe *CompactPrimaryStripeView) findKeyFrom(key []byte, minRank int) (int, bool) {
	if minRank <= 0 || stripe.key.kind == compactStreamFront || stripe.key.kind == compactStreamPrefixInt ||
		stripe.key.kind == compactStreamAlphabet || stripe.key.kind == compactStreamDelta || stripe.key.kind == compactStreamDeltaPack {
		return stripe.FindKey(key)
	}
	var scratch [CommonPrimaryLeafMaxKeyBytes]byte
	lo, hi := minRank, stripe.rows
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		candidate, ok := stripe.key.appendValue(scratch[:0], mid)
		if !ok {
			return 0, false
		}
		if bytes.Compare(candidate, key) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= stripe.rows {
		return 0, false
	}
	candidate, ok := stripe.key.appendValue(scratch[:0], lo)
	return lo, ok && bytes.Equal(candidate, key)
}

func (stripe *CompactPrimaryStripeView) collectInplaceScalarPatchWrite(
	key, value []byte,
	patch CommonPrimaryUnifiedScalarPatch,
	cache *[inplaceCacheMaxShapes]inplaceShapeCache,
	writes []inplaceColumnWrite,
	valueBuf []byte,
) (out []inplaceColumnWrite, handled bool, ok bool) {
	if patch.exact() {
		// Certified byte-identical to immutable stripe base: zero column writes.
		return writes, true, true
	}
	hole := int(patch.bodyOffset)
	start := int(patch.canonicalOffset)
	end := start + int(patch.canonicalLength)
	if start < 0 || end < start || end > len(value) || hole >= inplaceCacheMaxHoles {
		return writes, false, false
	}
	rank, found := stripe.FindKey(key)
	if !found || stripe.IsOverflow(rank) {
		return writes, true, false
	}
	// A row stored out of line has no place in its shape's columns, so even with
	// one shape a row's ordinal can be below its rank.
	shape := stripe.rowShape(rank)
	ordinal := stripe.shapeOrdinal(rank, shape)
	if shape < 0 || shape >= inplaceCacheMaxShapes {
		return writes, false, false
	}
	sc := &cache[shape]
	if !stripe.loadInplaceShapeCache(shape, sc) || ordinal < 0 || ordinal >= sc.rows || hole >= sc.numHoles {
		return writes, false, false
	}
	hm := &sc.holes[hole]
	if !hm.ok {
		return writes, false, false
	}
	coord := hm.stream.shapeCoordinate(rank, ordinal)
	w, needsWrite, canPatch := hm.stream.computeInplaceColumnWrite(
		hm.dataOff, coord, value[start:end], valueBuf,
	)
	if !canPatch {
		return writes, true, false
	}
	if needsWrite {
		if hm.isRef {
			return writes, true, false
		}
		writes = append(writes, w)
	}
	return writes, true, true
}

// TryPatchCompactLeafInPlaceReplacements is the unsorted-slice sibling of
// TryPatchCompactLeafInPlace for parallel checkpoint fold workers whose
// coalesced replacement slice retains overlay slot order. It rejects any
// stamped/union stripe, duplicate key, non-zero stamp, insert, delete,
// overflow, shape change, bit-width overflow, or missing dictionary entry.
func TryPatchCompactLeafInPlaceReplacements(
	dst []byte,
	header CommonPrimaryLeafHeader,
	stripe *CompactPrimaryStripeView,
	replacements []CommonPrimaryUnifiedReplacement,
	builder *UnifiedPrimaryLeafBuilder,
) (page []byte, rows int, ok bool, err error) {
	if stripe == nil || builder == nil || stripe.hasUnion || stripe.stamped ||
		len(stripe.page) < PageHeaderSize+PageTrailerSize ||
		len(dst) < len(stripe.page) || len(replacements) == 0 || len(replacements) > stripe.rows ||
		header.Generation < stripe.header.Generation ||
		header.Generation >= uint64(1)<<48 ||
		commonPrimaryLeafOverlaps(dst[:len(stripe.page)], stripe.page) {
		return nil, 0, false, nil
	}
	if header.StoreID != ([16]byte{}) && header.StoreID != stripe.header.StoreID {
		return nil, 0, false, nil
	}
	var writeStack [64]inplaceColumnWrite
	writes := writeStack[:0]
	var valueBuf [256]byte
	var shapeCache [inplaceCacheMaxShapes]inplaceShapeCache
	var dup *inplaceDupScratch
	if len(replacements) > 32 {
		dup = inplaceDupPool.Get()
		dup.reset(len(replacements) * 2)
		if cap(dup.writes) < len(replacements) {
			dup.writes = make([]inplaceColumnWrite, 0, len(replacements))
		}
		defer inplaceDupPool.Put(dup)
	}
	for i := range replacements {
		rep := &replacements[i]
		if len(rep.Key) == 0 || len(rep.Value) == 0 || !rep.Stamp.IsZero() {
			return nil, 0, false, nil
		}
		if dup == nil {
			for prev := 0; prev < i; prev++ {
				if bytes.Equal(replacements[prev].Key, rep.Key) {
					return nil, 0, false, nil
				}
			}
		} else {
			mask := uint64(len(dup.slots) - 1)
			slot := inplaceKeyHash(rep.Key) & mask
			for dup.epochs[slot] == dup.epoch {
				prev := dup.slots[slot] - 1
				if bytes.Equal(replacements[prev].Key, rep.Key) {
					return nil, 0, false, nil
				}
				slot = (slot + 1) & mask
			}
			dup.epochs[slot] = dup.epoch
			dup.slots[slot] = uint32(i + 1)
		}
		var ok bool
		var err error
		if rep.ScalarPatch.valid() {
			var handled bool
			if dup != nil {
				dup.writes, handled, ok = stripe.collectInplaceScalarPatchWrite(
					rep.Key, rep.Value, rep.ScalarPatch, &shapeCache, dup.writes, valueBuf[:0],
				)
			} else {
				writes, handled, ok = stripe.collectInplaceScalarPatchWrite(
					rep.Key, rep.Value, rep.ScalarPatch, &shapeCache, writes, valueBuf[:0],
				)
			}
			if handled {
				if !ok {
					return nil, 0, false, nil
				}
				continue
			}
		}
		if dup != nil {
			dup.writes, _, ok, err = stripe.collectInplaceColumnWritesCached(
				rep.Key, rep.Value, builder, &shapeCache, 0, dup.writes, valueBuf[:0],
			)
		} else {
			writes, _, ok, err = stripe.collectInplaceColumnWritesCached(
				rep.Key, rep.Value, builder, &shapeCache, 0, writes, valueBuf[:0],
			)
		}
		if err != nil || !ok {
			return nil, 0, false, err
		}
	}
	if dup != nil {
		return applyInplaceColumnWrites(dst, header.Generation, stripe, dup.writes)
	}
	return applyInplaceColumnWrites(dst, header.Generation, stripe, writes)
}
