package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
)

func (stream *compactStreamView) recordVCCRef(
	hole, coord int,
	refInt *[vccMaxRefHoles]int64,
	refDict *[vccMaxRefHoles]uint32,
	refIntMask, refDictMask *uint16,
) bool {
	switch stream.kind {
	case compactStreamFOR, compactStreamDelta, compactStreamDeltaPack, compactStreamDate:
		rv, ok := stream.vccIntAt(coord)
		if !ok {
			return false
		}
		refInt[hole] = rv
		*refIntMask |= 1 << uint(hole)
		return true
	case compactStreamDictionary:
		rid, ok := stream.vccDictIDAt(coord)
		if !ok {
			return false
		}
		refDict[hole] = rid
		*refDictMask |= 1 << uint(hole)
		return true
	default:
		return false
	}
}

func (stream *compactStreamView) checkVCCDepUnchanged(
	refHole, coord int,
	newValue, valueBuf []byte,
	refInt *[vccMaxRefHoles]int64,
	refDict *[vccMaxRefHoles]uint32,
	refIntMask, refDictMask uint16,
) bool {
	if refHole < 0 || refHole >= vccMaxRefHoles {
		return false
	}
	switch stream.kind {
	case compactStreamCrossDelta:
		if refIntMask&(1<<uint(refHole)) == 0 {
			return false
		}
		oldVal, ok := stream.appendCrossDeltaAt(valueBuf[:0], coord, refInt[refHole])
		return ok && bytes.Equal(oldVal, newValue)
	case compactStreamCrossFD:
		if refDictMask&(1<<uint(refHole)) == 0 {
			return false
		}
		bID, ok := stream.crossFDIDAt(coord, refDict[refHole])
		if !ok {
			return false
		}
		oldEntry, ok := stream.dictionaryEntry(bID)
		return ok && bytes.Equal(oldEntry, newValue)
	default:
		return false
	}
}

func (stripe *CompactPrimaryStripeView) collectInplaceColumnWritesCached(
	key, value []byte,
	builder *UnifiedPrimaryLeafBuilder,
	cache *[inplaceCacheMaxShapes]inplaceShapeCache,
	minRank int,
	writes []inplaceColumnWrite,
	valueBuf []byte,
) ([]inplaceColumnWrite, int, bool, error) {
	rank, found := stripe.findKeyFrom(key, minRank)
	if !found || stripe.IsOverflow(rank) {
		return writes, minRank, false, nil
	}
	shape := stripe.rowShape(rank)
	ordinal := stripe.shapeOrdinal(rank, shape)
	if shape < 0 {
		return writes, rank + 1, false, nil
	}
	var sc *inplaceShapeCache
	if shape < inplaceCacheMaxShapes {
		sc = &cache[shape]
	} else {
		var localCache inplaceShapeCache
		return stripe.collectInplaceColumnWritesWithCache(rank, shape, ordinal, value, builder, &localCache, writes, valueBuf)
	}
	return stripe.collectInplaceColumnWritesWithCache(rank, shape, ordinal, value, builder, sc, writes, valueBuf)
}

func (stripe *CompactPrimaryStripeView) collectInplaceColumnWritesWithCache(
	rank, shape, ordinal int,
	value []byte,
	builder *UnifiedPrimaryLeafBuilder,
	sc *inplaceShapeCache,
	writes []inplaceColumnWrite,
	valueBuf []byte,
) ([]inplaceColumnWrite, int, bool, error) {
	if !stripe.loadInplaceShapeCache(shape, sc) || ordinal < 0 || ordinal >= sc.rows {
		return writes, rank + 1, false, nil
	}
	canonical, canonOK, canonErr := builder.canonicalSpanIndex(value)
	if canonErr != nil {
		return writes, rank + 1, false, canonErr
	}
	if !canonOK || len(canonical.spans) != sc.numHoles {
		return writes, rank + 1, false, nil
	}
	spans := canonical.spans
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
			!bytes.Equal(tpl.static[previousStatic:staticEnd], canonical.canonical[previousCanonical:span.Start]) {
			return writes, rank + 1, false, nil
		}
		hm := &sc.holes[hole]
		stream := &hm.stream
		coord := stream.shapeCoordinate(rank, ordinal)
		newValue := canonical.canonical[span.Start:span.End]
		if hm.isRef && !stream.recordVCCRef(hole, coord, &refInt, &refDict, &refIntMask, &refDictMask) {
			return writes, rank + 1, false, nil
		}
		var w inplaceColumnWrite
		var needsWrite, canPatch bool
		if hm.isVCCDep {
			if !hasVCC1Flag || !stream.checkVCCDepUnchanged(int(hm.refHole), coord, newValue, valueBuf, &refInt, &refDict, refIntMask, refDictMask) {
				return writes, rank + 1, false, nil
			}
			canPatch = true
		} else {
			if !hm.ok {
				return writes, rank + 1, false, nil
			}
			w, needsWrite, canPatch = stream.computeInplaceColumnWrite(hm.dataOff, coord, newValue, valueBuf[:0])
		}
		if !canPatch || (needsWrite && hm.isRef) {
			return writes, rank + 1, false, nil
		}
		if needsWrite {
			writes = append(writes, w)
		}
		previousCanonical, previousStatic = span.End, staticEnd
	}
	lastStatic := binary.LittleEndian.Uint32(tpl.ends[sc.numHoles*4:])
	if lastStatic < previousStatic || int(lastStatic) != len(tpl.static) ||
		int(previousCanonical) > len(canonical.canonical) ||
		!bytes.Equal(tpl.static[previousStatic:lastStatic], canonical.canonical[previousCanonical:]) {
		return writes, rank + 1, false, nil
	}
	return writes, rank + 1, true, nil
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

func (stream *compactStreamView) computeInplaceColumnWrite(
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
		id, found := stream.findDictionaryID(newValue)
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

func (stream *compactStreamView) findDictionaryID(needle []byte) (int, bool) {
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
