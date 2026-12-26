package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"sync"
)

type inplaceDupScratch struct {
	slots  []uint32 // 1-based index into replacements
	epochs []uint32
	epoch  uint32
	writes []inplaceColumnWrite
}

var inplaceDupPool = sync.Pool{
	New: func() any {
		return &inplaceDupScratch{
			slots:  make([]uint32, 1024),
			epochs: make([]uint32, 1024),
		}
	},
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
	dataOff int   // byte offset of packed bit-array relative to page payload start
	bitOff  int   // bit offset within page[PageHeaderSize+dataOff:]
	width   uint8 // bit width (> 0)
	value   uint64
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
		len(dst) < len(stripe.page) || len(changes) == 0 ||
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
	var poolWrites []inplaceColumnWrite
	// Changes are strictly ascending by key; keep a monotonic rank cursor so
	// subsequent FindKey lookups avoid rescanning [0, minRank).
	minRank := 0
	for i := range changes {
		change := &changes[i]
		if change.Remove || change.Value.IsOverflow() ||
			len(change.Key) == 0 || len(change.Value.Inline) == 0 {
			if dup != nil {
				dup.writes = poolWrites[:0]
				inplaceDupPool.Put(dup)
			}
			return nil, 0, false, nil
		}
		if i != 0 && bytes.Compare(changes[i-1].Key, change.Key) >= 0 {
			if dup != nil {
				dup.writes = poolWrites[:0]
				inplaceDupPool.Put(dup)
			}
			return nil, 0, false, nil
		}
		if dup == nil && len(writes)+inplaceCacheMaxHoles > cap(writes) && len(changes) > 8 {
			dup = inplaceDupPool.Get().(*inplaceDupScratch)
			need := max(cap(dup.writes), len(writes)+max(len(changes)-i, 1)*4)
			if cap(dup.writes) < need {
				dup.writes = make([]inplaceColumnWrite, 0, need)
			}
			poolWrites = append(dup.writes[:0], writes...)
		}
		var ok bool
		var err error
		var nextMinRank int
		if dup != nil {
			poolWrites, nextMinRank, ok, err = collectInplaceColumnWritesCached(
				stripe, change.Key, change.Value.Inline, builder, &shapeCache, minRank, poolWrites, valueBuf[:0],
			)
		} else {
			writes, nextMinRank, ok, err = collectInplaceColumnWritesCached(
				stripe, change.Key, change.Value.Inline, builder, &shapeCache, minRank, writes, valueBuf[:0],
			)
		}
		if err != nil || !ok {
			if dup != nil {
				dup.writes = poolWrites[:0]
				inplaceDupPool.Put(dup)
			}
			return nil, 0, false, err
		}
		minRank = nextMinRank
	}
	if dup != nil {
		page, rows, ok, err = applyInplaceColumnWrites(dst, header.Generation, stripe, poolWrites)
		dup.writes = poolWrites[:0]
		inplaceDupPool.Put(dup)
		return page, rows, ok, err
	}
	return applyInplaceColumnWrites(dst, header.Generation, stripe, writes)
}

// TryPatchCompactLeafInPlaceReplacements is the unsorted-slice sibling of
// TryPatchCompactLeafInPlace for parallel checkpoint fold workers whose
// coalesced replacement slice retains overlay slot order. It rejects any
// stamped/union stripe, duplicate key, non-zero stamp, insert, delete,
// overflow, shape change, bit-width overflow, or missing dictionary entry.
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

func loadInplaceShapeCache(stripe *CompactPrimaryStripeView, shape int, out *inplaceShapeCache) bool {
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

// findCompactKeyFrom locates key in [minRank, stripe.rows) when minRank > 0
// and falls back cleanly to stripe.FindKey when keys are unsorted.
func findCompactKeyFrom(stripe *CompactPrimaryStripeView, key []byte, minRank int) (int, bool) {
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

func collectInplaceScalarPatchWrite(
	stripe *CompactPrimaryStripeView,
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
	if !loadInplaceShapeCache(stripe, shape, sc) || ordinal < 0 || ordinal >= sc.rows || hole >= sc.numHoles {
		return writes, false, false
	}
	hm := &sc.holes[hole]
	if !hm.ok {
		return writes, false, false
	}
	coord := hm.stream.shapeCoordinate(rank, ordinal)
	w, needsWrite, canPatch := computeInplaceColumnWrite(
		&hm.stream, hm.dataOff, coord, value[start:end], valueBuf,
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

func TryPatchCompactLeafInPlaceReplacements(
	dst []byte,
	header CommonPrimaryLeafHeader,
	stripe *CompactPrimaryStripeView,
	replacements []CommonPrimaryUnifiedReplacement,
	builder *UnifiedPrimaryLeafBuilder,
) (page []byte, rows int, ok bool, err error) {
	if stripe == nil || builder == nil || stripe.hasUnion || stripe.stamped ||
		len(stripe.page) < PageHeaderSize+PageTrailerSize ||
		len(dst) < len(stripe.page) || len(replacements) == 0 ||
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
	var poolWrites []inplaceColumnWrite
	if len(replacements) > 32 {
		dup = inplaceDupPool.Get().(*inplaceDupScratch)
		dup.reset(len(replacements) * 2)
		if cap(dup.writes) < len(replacements) {
			dup.writes = make([]inplaceColumnWrite, 0, len(replacements))
		}
		poolWrites = dup.writes[:0]
		defer inplaceDupPool.Put(dup)
	}
	for i := range replacements {
		rep := &replacements[i]
		if len(rep.Key) == 0 || len(rep.Value) == 0 || !rep.Stamp.IsZero() {
			if dup != nil {
				dup.writes = poolWrites[:0]
			}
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
					dup.writes = poolWrites[:0]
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
				poolWrites, handled, ok = collectInplaceScalarPatchWrite(
					stripe, rep.Key, rep.Value, rep.ScalarPatch, &shapeCache, poolWrites, valueBuf[:0],
				)
			} else {
				writes, handled, ok = collectInplaceScalarPatchWrite(
					stripe, rep.Key, rep.Value, rep.ScalarPatch, &shapeCache, writes, valueBuf[:0],
				)
			}
			if handled {
				if !ok {
					if dup != nil {
						dup.writes = poolWrites[:0]
					}
					return nil, 0, false, nil
				}
				continue
			}
		}
		if dup != nil {
			poolWrites, _, ok, err = collectInplaceColumnWritesCached(
				stripe, rep.Key, rep.Value, builder, &shapeCache, 0, poolWrites, valueBuf[:0],
			)
		} else {
			writes, _, ok, err = collectInplaceColumnWritesCached(
				stripe, rep.Key, rep.Value, builder, &shapeCache, 0, writes, valueBuf[:0],
			)
		}
		if err != nil || !ok {
			if dup != nil {
				dup.writes = poolWrites[:0]
			}
			return nil, 0, false, err
		}
	}
	if dup != nil {
		page, rows, ok, err = applyInplaceColumnWrites(dst, header.Generation, stripe, poolWrites)
		dup.writes = poolWrites[:0]
		return page, rows, ok, err
	}
	return applyInplaceColumnWrites(dst, header.Generation, stripe, writes)
}

func collectInplaceColumnWritesCached(
	stripe *CompactPrimaryStripeView,
	key, value []byte,
	builder *UnifiedPrimaryLeafBuilder,
	cache *[inplaceCacheMaxShapes]inplaceShapeCache,
	minRank int,
	writes []inplaceColumnWrite,
	valueBuf []byte,
) ([]inplaceColumnWrite, int, bool, error) {
	rank, found := findCompactKeyFrom(stripe, key, minRank)
	if !found || stripe.IsOverflow(rank) {
		return writes, minRank, false, nil
	}
	shape := stripe.rowShape(rank)
	ordinal := stripe.shapeOrdinal(rank, shape)
	if shape < 0 || shape >= inplaceCacheMaxShapes {
		out, ok, err := collectInplaceColumnWritesAt(stripe, rank, shape, ordinal, value, builder, writes, valueBuf)
		return out, rank + 1, ok, err
	}
	sc := &cache[shape]
	if !loadInplaceShapeCache(stripe, shape, sc) || ordinal < 0 || ordinal >= sc.rows {
		return writes, rank + 1, false, nil
	}
	canonical, canonOK, canonErr := builder.canonicalSpanIndex(value)
	if canonErr != nil {
		return writes, rank + 1, false, canonErr
	}
	if !canonOK {
		return writes, rank + 1, false, nil
	}
	spans := canonical.spans
	if len(spans) != sc.numHoles {
		return writes, rank + 1, false, nil
	}
	var refInt [vccMaxRefHoles]int64
	var refDict [vccMaxRefHoles]uint32
	var refIntMask, refDictMask uint16
	previousCanonical, previousStatic := uint32(0), uint32(0)
	tpl := &sc.template
	hasVCC1Flag := sc.hasVCC1
	for hole := 0; hole < sc.numHoles; hole++ {
		staticEnd := binary.LittleEndian.Uint32(tpl.ends[hole*4:])
		span := spans[hole]
		if staticEnd < previousStatic || span.Start < previousCanonical ||
			span.End < span.Start || int(staticEnd) > len(tpl.static) ||
			int(span.End) > len(canonical.canonical) ||
			!bytes.Equal(
				tpl.static[previousStatic:staticEnd],
				canonical.canonical[previousCanonical:span.Start],
			) {
			return writes, rank + 1, false, nil
		}
		hm := &sc.holes[hole]
		stream := &hm.stream
		coord := stream.shapeCoordinate(rank, ordinal)
		newValue := canonical.canonical[span.Start:span.End]
		if hm.isRef {
			switch stream.kind {
			case compactStreamFOR, compactStreamDelta, compactStreamDeltaPack, compactStreamDate:
				rv, ok := stream.vccIntAt(coord)
				if !ok {
					return writes, rank + 1, false, nil
				}
				refInt[hole] = rv
				refIntMask |= 1 << uint(hole)
			case compactStreamDictionary:
				rid, ok := stream.vccDictIDAt(coord)
				if !ok {
					return writes, rank + 1, false, nil
				}
				refDict[hole] = rid
				refDictMask |= 1 << uint(hole)
			default:
				return writes, rank + 1, false, nil
			}
		}
		var w inplaceColumnWrite
		var needsWrite, canPatch bool
		if hm.isVCCDep {
			if !hasVCC1Flag || hm.refHole < 0 {
				return writes, rank + 1, false, nil
			}
			rh := int(hm.refHole)
			switch stream.kind {
			case compactStreamCrossDelta:
				if refIntMask&(1<<uint(rh)) == 0 {
					return writes, rank + 1, false, nil
				}
				oldVal, ok := stream.appendCrossDeltaAt(valueBuf[:0], coord, refInt[rh])
				if !ok || !bytes.Equal(oldVal, newValue) {
					return writes, rank + 1, false, nil
				}
				canPatch = true
			case compactStreamCrossFD:
				if refDictMask&(1<<uint(rh)) == 0 {
					return writes, rank + 1, false, nil
				}
				bID, ok := stream.crossFDIDAt(coord, refDict[rh])
				if !ok {
					return writes, rank + 1, false, nil
				}
				oldEntry, ok := stream.dictionaryEntry(bID)
				if !ok || !bytes.Equal(oldEntry, newValue) {
					return writes, rank + 1, false, nil
				}
				canPatch = true
			default:
				return writes, rank + 1, false, nil
			}
		} else {
			if !hm.ok {
				return writes, rank + 1, false, nil
			}
			w, needsWrite, canPatch = computeInplaceColumnWrite(
				stream, hm.dataOff, coord, newValue, valueBuf[:0],
			)
		}
		if !canPatch {
			return writes, rank + 1, false, nil
		}
		if needsWrite {
			if hm.isRef {
				return writes, rank + 1, false, nil
			}
			writes = append(writes, w)
		}
		previousCanonical = span.End
		previousStatic = staticEnd
	}
	lastStatic := binary.LittleEndian.Uint32(tpl.ends[sc.numHoles*4:])
	if lastStatic < previousStatic || int(lastStatic) != len(tpl.static) ||
		int(previousCanonical) > len(canonical.canonical) ||
		!bytes.Equal(
			tpl.static[previousStatic:lastStatic],
			canonical.canonical[previousCanonical:],
		) {
		return writes, rank + 1, false, nil
	}
	return writes, rank + 1, true, nil
}

func collectInplaceColumnWrites(
	stripe *CompactPrimaryStripeView,
	key, value []byte,
	builder *UnifiedPrimaryLeafBuilder,
	writes []inplaceColumnWrite,
	valueBuf []byte,
) ([]inplaceColumnWrite, bool, error) {
	rank, found := stripe.FindKey(key)
	if !found || stripe.IsOverflow(rank) {
		return writes, false, nil
	}
	shape := stripe.rowShape(rank)
	ordinal := stripe.shapeOrdinal(rank, shape)
	return collectInplaceColumnWritesAt(stripe, rank, shape, ordinal, value, builder, writes, valueBuf)
}

func collectInplaceColumnWritesAt(
	stripe *CompactPrimaryStripeView,
	rank, shape, ordinal int,
	value []byte,
	builder *UnifiedPrimaryLeafBuilder,
	writes []inplaceColumnWrite,
	valueBuf []byte,
) ([]inplaceColumnWrite, bool, error) {
	payloadLen := len(stripe.payload)
	entry, entryOK := stripe.shapeEntry(shape)
	if !entryOK || ordinal < 0 || ordinal >= entry.rows {
		return writes, false, nil
	}
	canonical, canonOK, canonErr := builder.canonicalSpanIndex(value)
	if canonErr != nil {
		return writes, false, canonErr
	}
	if !canonOK {
		return writes, false, nil
	}
	spans := canonical.spans
	if len(spans) != entry.template.holes {
		return writes, false, nil
	}
	shapeOff := 0
	if shape != 0 {
		shapeOff = int(binary.LittleEndian.Uint32(stripe.shapeDir[(shape-1)*4:]))
	}
	if shapeOff < 0 || shapeOff+compactPrimaryShapeHeader > len(stripe.shapeData) {
		return writes, false, nil
	}
	templateBytes := int(binary.LittleEndian.Uint32(stripe.shapeData[shapeOff+8:]))
	streamBaseOff := stripe.shapeStart + shapeOff + compactPrimaryShapeHeader + templateBytes

	previousCanonical, previousStatic := uint32(0), uint32(0)
	hasVCC1Flag := stripe.payload[11]&compactPrimaryHasVCC1 != 0
	var refUsedMask uint16
	if hasVCC1Flag {
		scanRaw := entry.streamRaw
		for h := 0; h < entry.template.holes; h++ {
			st, adm := admittedCompactStreamWithDict(scanRaw, stripe.dict)
			if !adm {
				return writes, false, nil
			}
			if st.kind == compactStreamCrossDelta || st.kind == compactStreamCrossFD {
				minHdr := vccCrossDeltaHdrBytes
				if st.kind == compactStreamCrossFD {
					minHdr = vccCrossFDHdrBytes
				}
				if len(st.data) < minHdr {
					return writes, false, nil
				}
				refHole := int(binary.LittleEndian.Uint16(st.data[0:]))
				if refHole >= h || refHole >= vccMaxRefHoles {
					return writes, false, nil
				}
				refUsedMask |= 1 << uint(refHole)
			}
			scanRaw = scanRaw[st.encoded:]
		}
	}
	var refInt [vccMaxRefHoles]int64
	var refDict [vccMaxRefHoles]uint32
	var refIntMask, refDictMask uint16

	streamRaw := entry.streamRaw
	holeStreamOff := 0
	for hole := 0; hole < entry.template.holes; hole++ {
		staticEnd := binary.LittleEndian.Uint32(entry.template.ends[hole*4:])
		span := spans[hole]
		if staticEnd < previousStatic || span.Start < previousCanonical ||
			span.End < span.Start || int(staticEnd) > len(entry.template.static) ||
			int(span.End) > len(canonical.canonical) ||
			!bytes.Equal(
				entry.template.static[previousStatic:staticEnd],
				canonical.canonical[previousCanonical:span.Start],
			) {
			return writes, false, nil
		}
		stream, admitted := admittedCompactStreamWithDict(streamRaw, stripe.dict)
		if !admitted {
			return writes, false, nil
		}
		if !stream.matchesShapeRows(entry.rows, stripe.rows) {
			return writes, false, nil
		}
		coord := stream.shapeCoordinate(rank, ordinal)
		newValue := canonical.canonical[span.Start:span.End]
		isRefHole := hasVCC1Flag && hole < vccMaxRefHoles && refUsedMask&(1<<uint(hole)) != 0
		if isRefHole {
			switch stream.kind {
			case compactStreamFOR, compactStreamDelta, compactStreamDeltaPack, compactStreamDate:
				rv, ok := stream.vccIntAt(coord)
				if !ok {
					return writes, false, nil
				}
				refInt[hole] = rv
				refIntMask |= 1 << uint(hole)
			case compactStreamDictionary:
				rid, ok := stream.vccDictIDAt(coord)
				if !ok {
					return writes, false, nil
				}
				refDict[hole] = rid
				refDictMask |= 1 << uint(hole)
			default:
				return writes, false, nil
			}
		}
		var w inplaceColumnWrite
		var needsWrite, canPatch bool
		switch stream.kind {
		case compactStreamCrossDelta:
			if !hasVCC1Flag || len(stream.data) < vccCrossDeltaHdrBytes {
				return writes, false, nil
			}
			refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
			if refHole >= hole || refHole >= vccMaxRefHoles || refIntMask&(1<<uint(refHole)) == 0 {
				return writes, false, nil
			}
			oldVal, ok := stream.appendCrossDeltaAt(valueBuf[:0], coord, refInt[refHole])
			if !ok || !bytes.Equal(oldVal, newValue) {
				return writes, false, nil
			}
			canPatch = true
		case compactStreamCrossFD:
			if !hasVCC1Flag || len(stream.data) < vccCrossFDHdrBytes {
				return writes, false, nil
			}
			refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
			if refHole >= hole || refHole >= vccMaxRefHoles || refDictMask&(1<<uint(refHole)) == 0 {
				return writes, false, nil
			}
			bID, ok := stream.crossFDIDAt(coord, refDict[refHole])
			if !ok {
				return writes, false, nil
			}
			oldEntry, ok := stream.dictionaryEntry(bID)
			if !ok || !bytes.Equal(oldEntry, newValue) {
				return writes, false, nil
			}
			canPatch = true
		default:
			streamDataOff := streamBaseOff + holeStreamOff +
				compactStreamHeader + 2*stream.dictCount + len(stream.dictData)
			if streamDataOff < 0 || streamDataOff+len(stream.data) > payloadLen {
				return writes, false, nil
			}
			w, needsWrite, canPatch = computeInplaceColumnWrite(
				&stream, streamDataOff, coord, newValue, valueBuf[:0],
			)
		}
		if !canPatch {
			return writes, false, nil
		}
		if needsWrite {
			if isRefHole {
				// Never mutate a hole referenced by any CrossDelta/CrossFD hole in place.
				return writes, false, nil
			}
			writes = append(writes, w)
		}
		holeStreamOff += stream.encoded
		streamRaw = streamRaw[stream.encoded:]
		previousCanonical = span.End
		previousStatic = staticEnd
	}
	lastStatic := binary.LittleEndian.Uint32(entry.template.ends[entry.template.holes*4:])
	if lastStatic < previousStatic || int(lastStatic) != len(entry.template.static) ||
		int(previousCanonical) > len(canonical.canonical) ||
		!bytes.Equal(
			entry.template.static[previousStatic:lastStatic],
			canonical.canonical[previousCanonical:],
		) {
		return writes, false, nil
	}
	return writes, true, nil
}

func applyInplaceColumnWrites(
	dst []byte,
	generation uint64,
	stripe *CompactPrimaryStripeView,
	writes []inplaceColumnWrite,
) ([]byte, int, bool, error) {
	page := dst[:len(stripe.page)]
	copy(page, stripe.page)
	if strandsLongDictEntry(stripe.payload, page[PageHeaderSize:PageHeaderSize+len(stripe.payload)], writes) {
		return nil, 0, false, nil
	}
	binary.LittleEndian.PutUint64(page[24:32], generation)
	payload := page[PageHeaderSize : PageHeaderSize+len(stripe.payload)]
	trailer := len(page) - PageTrailerSize
	// Crossover on Apple M4 Max: 134.8 ns/patch vs 1,150 ns PMULL9 64 KiB scan
	// (~8 writes incl. generation header); fall back to sealPage above 8 writes.
	const maxIncrementalCRCWrites = 7
	useInc := len(writes) <= maxIncrementalCRCWrites &&
		trailer >= PageHeaderSize &&
		allZero(page[13:16]) && allZero(page[56:64])
	var crc uint32
	if useInc {
		oldCRC := binary.LittleEndian.Uint32(stripe.page[trailer : trailer+4])
		oldInv := binary.LittleEndian.Uint32(stripe.page[trailer+4:])
		if oldCRC != ^oldInv {
			useInc = false
		} else {
			crc = CRC32CPatchBytes(oldCRC, stripe.page[24:32], page[24:32], trailer-32)
		}
	}
	if useInc {
		var oldBuf [16]byte
		for i := range writes {
			w := writes[i]
			byteStart := w.bitOff >> 3
			byteEnd := (w.bitOff + int(w.width) + 7) >> 3
			pageStart := PageHeaderSize + w.dataOff + byteStart
			pageEnd := PageHeaderSize + w.dataOff + byteEnd
			n := pageEnd - pageStart
			if n > 0 && n <= len(oldBuf) && pageEnd <= trailer {
				copy(oldBuf[:n], page[pageStart:pageEnd])
				compactOverwriteBits(payload[w.dataOff:], w.bitOff, int(w.width), w.value)
				crc = CRC32CPatchBytes(crc, oldBuf[:n], page[pageStart:pageEnd], trailer-pageEnd)
			} else {
				compactOverwriteBits(payload[w.dataOff:], w.bitOff, int(w.width), w.value)
				useInc = false
			}
		}
	} else {
		for i := range writes {
			w := writes[i]
			compactOverwriteBits(payload[w.dataOff:], w.bitOff, int(w.width), w.value)
		}
	}
	if useInc {
		binary.LittleEndian.PutUint32(page[trailer:trailer+4], crc)
		binary.LittleEndian.PutUint32(page[trailer+4:], ^crc)
	} else {
		if _, err := sealPage(page, false); err != nil {
			return nil, 0, false, fmt.Errorf("%w: inplace compact patch seal: %v", ErrInvalidWrite, err)
		}
	}
	return page, stripe.rows, true, nil
}

// strandsLongDictEntry reports whether writes take the last row from a long
// dictionary entry. Patching in place would keep the entry's bytes, so text that
// is cleared or shortened would never give its space back. It uses payload, a
// copy of base, as scratch and leaves it unchanged when it reports false.
func strandsLongDictEntry(base, payload []byte, writes []inplaceColumnWrite) bool {
	long := false
	for i := range writes {
		if w := &writes[i]; w.rows != 0 {
			compactOverwriteBits(payload[w.dataOff:], w.bitOff, int(w.width), w.value)
			long = true
		}
	}
	if !long {
		return false
	}
	for i := range writes {
		w := &writes[i]
		if w.rows == 0 {
			continue
		}
		width := int(w.width)
		old := compactReadBits(base[w.dataOff:], w.bitOff, width)
		used := false
		for bit := 0; bit < int(w.rows)*width && !used; bit += width {
			used = compactReadBits(payload[w.dataOff:], bit, width) == old
		}
		if !used {
			return true
		}
	}
	for i := range writes {
		if w := &writes[i]; w.rows != 0 {
			width := int(w.width)
			compactOverwriteBits(payload[w.dataOff:], w.bitOff, width,
				compactReadBits(base[w.dataOff:], w.bitOff, width))
		}
	}
	return false
}

// compactOverwriteBits clears the existing width-bit field at bit before
// writing value (unlike compactPutBits, which assumes zero-initialized memory).
func compactOverwriteBits(dst []byte, bit, width int, value uint64) {
	if width <= 0 {
		return
	}
	byteAt := bit >> 3
	shift := uint(bit & 7)
	n := len(dst)
	if byteAt+8 <= n && int(shift)+width <= 64 {
		var mask uint64
		if width == 64 {
			mask = ^uint64(0)
		} else {
			mask = ((uint64(1) << uint(width)) - 1) << shift
		}
		v := (binary.LittleEndian.Uint64(dst[byteAt:]) &^ mask) | ((value << shift) & mask)
		binary.LittleEndian.PutUint64(dst[byteAt:], v)
		return
	}
	if byteAt+4 <= n && int(shift)+width <= 32 {
		var mask uint32
		if width == 32 {
			mask = ^uint32(0)
		} else {
			mask = ((uint32(1) << uint(width)) - 1) << shift
		}
		v := (binary.LittleEndian.Uint32(dst[byteAt:]) &^ mask) | ((uint32(value) << shift) & mask)
		binary.LittleEndian.PutUint32(dst[byteAt:], v)
		return
	}
	if byteAt+2 <= n && int(shift)+width <= 16 {
		mask := uint16(((uint32(1) << uint(width)) - 1) << shift)
		v := (binary.LittleEndian.Uint16(dst[byteAt:]) &^ mask) | ((uint16(value) << shift) & mask)
		binary.LittleEndian.PutUint16(dst[byteAt:], v)
		return
	}
	if byteAt < n && int(shift)+width <= 8 {
		mask := byte(((uint16(1) << uint(width)) - 1) << shift)
		dst[byteAt] = (dst[byteAt] &^ mask) | ((byte(value) << shift) & mask)
		return
	}
	val := value
	rem := width
	for rem > 0 {
		bitsHere := min(8-int(shift), rem)
		byteMask := byte(((uint16(1) << uint(bitsHere)) - 1) << shift)
		dst[byteAt] = (dst[byteAt] &^ byteMask) | ((byte(val) << shift) & byteMask)
		val >>= uint(bitsHere)
		rem -= bitsHere
		byteAt++
		shift = 0
	}
}

func computeInplaceColumnWrite(
	stream *compactStreamView,
	streamDataOff int,
	coord int,
	newValue []byte,
	scratch []byte,
) (write inplaceColumnWrite, needsWrite bool, ok bool) {
	if coord < 0 || coord >= stream.count {
		return inplaceColumnWrite{}, false, false
	}
	width := int(stream.width)
	switch stream.kind {
	case compactStreamFOR:
		if len(stream.data) < 8 || width > 64 {
			return inplaceColumnWrite{}, false, false
		}
		val, valid := CanonicalIntValue(newValue)
		if !valid {
			return inplaceColumnWrite{}, false, false
		}
		lo := int64(binary.LittleEndian.Uint64(stream.data))
		if val < lo {
			return inplaceColumnWrite{}, false, false
		}
		delta := uint64(val) - uint64(lo)
		var maxDelta uint64
		if width > 0 {
			maxDelta = ^uint64(0) >> (64 - uint(width))
		}
		if delta > maxDelta {
			return inplaceColumnWrite{}, false, false
		}
		if width == 0 {
			return inplaceColumnWrite{}, false, true
		}
		bitOff := coord * width
		if (bitOff+width+7)/8 > len(stream.data)-8 {
			return inplaceColumnWrite{}, false, false
		}
		if compactReadBits(stream.data[8:], bitOff, width) == delta {
			return inplaceColumnWrite{}, false, true
		}
		return inplaceColumnWrite{
			dataOff: streamDataOff + 8,
			bitOff:  bitOff,
			width:   uint8(width),
			value:   delta,
		}, true, true

	case compactStreamDate:
		if len(stream.data) < 4 || width > 32 {
			return inplaceColumnWrite{}, false, false
		}
		ordinal, valid := compactDateOrdinal(newValue)
		if !valid {
			return inplaceColumnWrite{}, false, false
		}
		lo := int32(binary.LittleEndian.Uint32(stream.data))
		if ordinal < lo {
			return inplaceColumnWrite{}, false, false
		}
		delta := uint64(uint32(ordinal) - uint32(lo))
		var maxDelta uint64
		if width > 0 {
			maxDelta = uint64(math.MaxUint32) >> (32 - uint(width))
		}
		if delta > maxDelta {
			return inplaceColumnWrite{}, false, false
		}
		if width == 0 {
			return inplaceColumnWrite{}, false, true
		}
		bitOff := coord * width
		if (bitOff+width+7)/8 > len(stream.data)-4 {
			return inplaceColumnWrite{}, false, false
		}
		if compactReadBits(stream.data[4:], bitOff, width) == delta {
			return inplaceColumnWrite{}, false, true
		}
		return inplaceColumnWrite{
			dataOff: streamDataOff + 4,
			bitOff:  bitOff,
			width:   uint8(width),
			value:   delta,
		}, true, true

	case compactStreamDictionary:
		if stream.dictCount <= 0 {
			return inplaceColumnWrite{}, false, false
		}
		if width == 0 {
			entry, valid := stream.dictionaryEntry(0)
			return inplaceColumnWrite{}, false, valid && bytes.Equal(entry, newValue)
		}
		id, found := findCompactDictionaryID(stream, newValue)
		if !found {
			return inplaceColumnWrite{}, false, false
		}
		bitOff := coord * width
		if (bitOff+width+7)/8 > len(stream.data) {
			return inplaceColumnWrite{}, false, false
		}
		stored := compactReadBits(stream.data, bitOff, width)
		if stored == uint64(id) {
			return inplaceColumnWrite{}, false, true
		}
		rows := uint16(0)
		if entry, valid := stream.dictionaryEntry(int(stored)); valid && len(entry) >= inplaceLongDictEntry {
			rows = uint16(stream.count)
		}
		return inplaceColumnWrite{
			rows:    rows,
			dataOff: streamDataOff,
			bitOff:  bitOff,
			width:   uint8(width),
			value:   uint64(id),
		}, true, true

	case compactStreamCrossDelta, compactStreamCrossFD:
		return inplaceColumnWrite{}, false, false

	default:
		// RankAffine, PrefixInt, Delta, DeltaPack, Front, Alphabet, Structural,
		// DictFSST: accept cleanly when the row's stored value is unchanged.
		oldVal, valid := stream.appendValue(scratch[:0], coord)
		if !valid || !bytes.Equal(oldVal, newValue) {
			return inplaceColumnWrite{}, false, false
		}
		return inplaceColumnWrite{}, false, true
	}
}

func findCompactDictionaryID(stream *compactStreamView, needle []byte) (int, bool) {
	n := stream.dictCount
	if n <= 16 {
		for id := 0; id < n; id++ {
			entry, ok := stream.dictionaryEntry(id)
			if !ok {
				return 0, false
			}
			if bytes.Equal(entry, needle) {
				return id, true
			}
		}
		return 0, false
	}
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		entry, ok := stream.dictionaryEntry(mid)
		if !ok {
			return 0, false
		}
		cmp := bytes.Compare(entry, needle)
		if cmp == 0 {
			return mid, true
		}
		if cmp < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return 0, false
}
