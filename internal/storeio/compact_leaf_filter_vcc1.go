package storeio

import (
	"encoding/binary"
	"math/bits"
)

func vcc1HasFlag(v *CompactPrimaryStripeView) bool {
	return v != nil && len(v.payload) >= 12 && v.payload[11]&compactPrimaryHasVCC1 != 0
}

// loadVCC1RefStreams admits and strictly validates the first
// min(entry.template.holes, vccMaxRefHoles) streams of entry into refs so
// CrossDelta and CrossFD streams can resolve acyclic refHole chains with zero
// heap allocations.
func loadVCC1RefStreams(
	entry compactPrimaryShapeView,
	leafRows int,
	refs *[vccMaxRefHoles]compactStreamView,
	refCount *int,
) bool {
	n := entry.template.holes
	if n > vccMaxRefHoles {
		n = vccMaxRefHoles
	}
	raw := entry.streamRaw
	for h := range n {
		st, admitted := admittedCompactStreamWithDict(raw, entry.dict)
		if !admitted || !st.matchesShapeRows(entry.rows, leafRows) {
			*refCount = 0
			return false
		}
		if st.kind == compactStreamCrossDelta {
			if len(st.data) < vccCrossDeltaHdrBytes {
				*refCount = 0
				return false
			}
			refHole := int(binary.LittleEndian.Uint16(st.data[0:]))
			if refHole >= h || refHole >= vccMaxRefHoles {
				*refCount = 0
				return false
			}
			ref := &refs[refHole]
			if st.data[3]&vccStreamFlagDate != 0 {
				if ref.kind != compactStreamDate {
					*refCount = 0
					return false
				}
			} else if !isVCCIntBaseKind(ref.kind) {
				*refCount = 0
				return false
			}
		} else if st.kind == compactStreamCrossFD {
			if len(st.data) < vccCrossFDHdrBytes || st.dictCount == 0 {
				*refCount = 0
				return false
			}
			refHole := int(binary.LittleEndian.Uint16(st.data[0:]))
			refDictCount := int(binary.LittleEndian.Uint16(st.data[2:]))
			if refHole >= h || refHole >= vccMaxRefHoles {
				*refCount = 0
				return false
			}
			ref := &refs[refHole]
			if ref.kind != compactStreamDictionary || ref.dictCount != refDictCount {
				*refCount = 0
				return false
			}
		}
		refs[h] = st
		raw = raw[st.encoded:]
	}
	*refCount = n
	return true
}

// resolveVCC1IntAt resolves an integer or date value at (hole, row) through an
// acyclic chain of CrossDelta streams in O(depth) with zero allocations.
func resolveVCC1IntAt(refs *[vccMaxRefHoles]compactStreamView, refCount, hole, row int) (val int64, isDate, ok bool) {
	if hole < 0 || hole >= refCount || hole >= vccMaxRefHoles {
		return 0, false, false
	}
	var chain [vccMaxRefHoles]int
	depth := 0
	cur := hole
	for {
		st := &refs[cur]
		if st.kind != compactStreamCrossDelta {
			if st.kind == compactStreamDate {
				v, vOK := st.vccIntAt(row)
				if !vOK {
					return 0, false, false
				}
				val, isDate = v, true
			} else {
				v, vOK := st.vccIntAt(row)
				if !vOK {
					return 0, false, false
				}
				val, isDate = v, false
			}
			break
		}
		if depth >= vccMaxRefHoles || len(st.data) < vccCrossDeltaHdrBytes {
			return 0, false, false
		}
		refHole := int(binary.LittleEndian.Uint16(st.data[0:]))
		if refHole >= cur || refHole >= refCount {
			return 0, false, false
		}
		chain[depth] = cur
		depth++
		cur = refHole
	}
	for i := depth - 1; i >= 0; i-- {
		v, d, vOK := refs[chain[i]].decodeCrossDeltaAt(row, val)
		if !vOK {
			return 0, false, false
		}
		val, isDate = v, d
	}
	return val, isDate, true
}

// resolveVCC1DictIDAt resolves a dictionary ID at (hole, row) through an
// acyclic chain of CrossFD streams in O(depth) with zero allocations.
func resolveVCC1DictIDAt(refs *[vccMaxRefHoles]compactStreamView, refCount, hole, row int) (uint32, bool) {
	if hole < 0 || hole >= refCount || hole >= vccMaxRefHoles {
		return 0, false
	}
	var chain [vccMaxRefHoles]int
	depth := 0
	cur := hole
	var refID uint32
	for {
		st := &refs[cur]
		if st.kind != compactStreamCrossFD {
			id, idOK := st.vccDictIDAt(row)
			if !idOK {
				return 0, false
			}
			refID = id
			break
		}
		if depth >= vccMaxRefHoles || len(st.data) < vccCrossFDHdrBytes {
			return 0, false
		}
		refHole := int(binary.LittleEndian.Uint16(st.data[0:]))
		if refHole >= cur || refHole >= refCount {
			return 0, false
		}
		chain[depth] = cur
		depth++
		cur = refHole
	}
	for i := depth - 1; i >= 0; i-- {
		bID, bOK := refs[chain[i]].crossFDIDAt(row, refID)
		if !bOK {
			return 0, false
		}
		refID = uint32(bID)
	}
	return refID, true
}

// decodeCrossDeltaValueAt decodes a CrossDelta stream st at row given validated
// refs (handling both direct base references and multi-hop CrossDelta chains).
func decodeCrossDeltaValueAt(st *compactStreamView, refs *[vccMaxRefHoles]compactStreamView, refCount, row int) (val int64, isDate, ok bool) {
	if st.kind != compactStreamCrossDelta || len(st.data) < vccCrossDeltaHdrBytes {
		return 0, false, false
	}
	refHole := int(binary.LittleEndian.Uint16(st.data[0:]))
	refVal, _, refOK := resolveVCC1IntAt(refs, refCount, refHole, row)
	if !refOK {
		return 0, false, false
	}
	return st.decodeCrossDeltaAt(row, refVal)
}

// decodeCrossFDValueIDAt decodes a CrossFD stream st's dictionary ID at row
// given validated refs.
func decodeCrossFDValueIDAt(st *compactStreamView, refs *[vccMaxRefHoles]compactStreamView, refCount, row int) (int, bool) {
	if st.kind != compactStreamCrossFD || len(st.data) < vccCrossFDHdrBytes {
		return 0, false
	}
	refHole := int(binary.LittleEndian.Uint16(st.data[0:]))
	refID, refOK := resolveVCC1DictIDAt(refs, refCount, refHole, row)
	if !refOK {
		return 0, false
	}
	return st.crossFDIDAt(row, refID)
}

// appendStreamValueVCC1 appends row's canonical JSON spelling for any stream
// kind, including CrossDelta and CrossFD when sc.vccRefValid is true.
func appendStreamValueVCC1(dst []byte, st *compactStreamView, row int, sc *LateMatScratch) ([]byte, bool) {
	switch st.kind {
	case compactStreamCrossDelta:
		if sc == nil || !sc.vccRefValid {
			return dst, false
		}
		val, isDate, ok := decodeCrossDeltaValueAt(st, &sc.vccRefs, sc.vccRefCount, row)
		if !ok {
			return dst, false
		}
		if isDate {
			return appendCompactDate(dst, int32(val)), true
		}
		return AppendCanonicalInt(dst, val), true
	case compactStreamCrossFD:
		if sc == nil || !sc.vccRefValid {
			return dst, false
		}
		bID, ok := decodeCrossFDValueIDAt(st, &sc.vccRefs, sc.vccRefCount, row)
		if !ok {
			return dst, false
		}
		entry, ok := st.dictionaryEntry(bID)
		if !ok {
			return dst, false
		}
		return append(dst, entry...), true
	default:
		return st.appendValue(dst, row)
	}
}

// vcc1CrossFDExcCursor advances monotonically across sorted CrossFD exceptions.
func vcc1CrossFDExcSeek(excData []byte, excCount, stride, targetRow int, curIdx *int) (bID int, hit bool) {
	idx := *curIdx
	for idx < excCount {
		r := int(binary.LittleEndian.Uint16(excData[idx*stride:]))
		if r >= targetRow {
			break
		}
		idx++
	}
	*curIdx = idx
	if idx < excCount && int(binary.LittleEndian.Uint16(excData[idx*stride:])) == targetRow {
		if stride == 3 {
			return int(excData[idx*stride+2]), true
		}
		return int(binary.LittleEndian.Uint16(excData[idx*stride+2:])), true
	}
	return 0, false
}

// vcc1CrossDeltaExcSeek advances monotonically across sorted CrossDelta exceptions.
func vcc1CrossDeltaExcSeek(excData []byte, excCount, targetRow int, curIdx *int) (val int64, hit bool) {
	idx := *curIdx
	for idx < excCount {
		r := int(binary.LittleEndian.Uint16(excData[idx*vccCrossDeltaExcBytes:]))
		if r >= targetRow {
			break
		}
		idx++
	}
	*curIdx = idx
	if idx < excCount && int(binary.LittleEndian.Uint16(excData[idx*vccCrossDeltaExcBytes:])) == targetRow {
		return int64(binary.LittleEndian.Uint64(excData[idx*vccCrossDeltaExcBytes+2:])), true
	}
	return 0, false
}

// evalCrossFDPredicateOnChunk evaluates predicates over a CrossFD column by
// translating the predicate's matching colB dictID bitmap through fdMap onto
// refHole's packed dictionary IDs (zero string decoding per row, single
// advancing exception cursor, 0 B/0 allocs warm).
func evalCrossFDPredicateOnChunk(
	st *compactStreamView,
	p *LeafPredicate,
	base, chunkRows int,
	mask *leafSelMask,
	sc *LateMatScratch,
) bool {
	if !sc.vccRefValid || len(st.data) < vccCrossFDHdrBytes {
		return false
	}
	refHole := int(binary.LittleEndian.Uint16(st.data[0:]))
	refDictCount := int(binary.LittleEndian.Uint16(st.data[2:]))
	excCount := int(binary.LittleEndian.Uint16(st.data[4:]))
	mapWidth := int(st.data[6])
	if refHole >= sc.vccRefCount || (mapWidth != 1 && mapWidth != 2) {
		return false
	}
	ref := &sc.vccRefs[refHole]

	aw := mask.activeWords()
	// Register-width bitmap pushdown when both dictionaries fit in 256 entries.
	if st.dictCount <= 256 && refDictCount <= 256 {
		switch p.Op {
		case LeafPredEqInt, LeafPredRangeInt, LeafPredEqString, LeafPredPrefixString, LeafPredInStrings,
			LeafPredEqDecimal, LeafPredRangeDecimal, LeafPredIsNull, LeafPredIsNotNull, LeafPredIsMissing:
			clear(sc.dictMatch[:])
			for id := range st.dictCount {
				entry, ok := st.dictionaryEntry(id)
				if ok && evalPredicateOnValue(p, entry, true) {
					sc.dictMatch[id>>6] |= uint64(1) << uint(id&63)
				}
			}
			mapLen := refDictCount * mapWidth
			mapData := st.data[vccCrossFDHdrBytes : vccCrossFDHdrBytes+mapLen]
			excData := st.data[vccCrossFDHdrBytes+mapLen:]
			stride := 2 + mapWidth

			// Map bMatch -> aMatch over refDictCount entries.
			clear(sc.vccDictMatch[:])
			if mapWidth == 1 {
				for a := range refDictCount {
					bID := int(mapData[a])
					if bID < st.dictCount && sc.dictMatch[bID>>6]&(uint64(1)<<uint(bID&63)) != 0 {
						sc.vccDictMatch[a>>6] |= uint64(1) << uint(a&63)
					}
				}
			} else {
				for a := range refDictCount {
					bID := int(binary.LittleEndian.Uint16(mapData[a*2:]))
					if bID < st.dictCount && sc.dictMatch[bID>>6]&(uint64(1)<<uint(bID&63)) != 0 {
						sc.vccDictMatch[a>>6] |= uint64(1) << uint(a&63)
					}
				}
			}

			excIdx := 0
			directRef := ref.kind == compactStreamDictionary
			rw := int(ref.width)
			rData := ref.data
			if excCount == 0 && directRef {
				switch rw {
				case 4:
					for wi := range aw {
						w := mask.words[wi]
						for w != 0 {
							bit := bits.TrailingZeros64(w)
							w &= w - 1
							local := wi*64 + bit
							row := base + local
							b := rData[row>>1]
							var aID uint32
							if row&1 == 0 {
								aID = uint32(b & 0x0f)
							} else {
								aID = uint32(b >> 4)
							}
							if int(aID) >= refDictCount || sc.vccDictMatch[aID>>6]&(uint64(1)<<uint(aID&63)) == 0 {
								mask.clearBit(local)
							}
						}
					}
					return true
				case 8:
					for wi := range aw {
						w := mask.words[wi]
						for w != 0 {
							bit := bits.TrailingZeros64(w)
							w &= w - 1
							local := wi*64 + bit
							aID := uint32(rData[base+local])
							if int(aID) >= refDictCount || sc.vccDictMatch[aID>>6]&(uint64(1)<<uint(aID&63)) == 0 {
								mask.clearBit(local)
							}
						}
					}
					return true
				}
			}
			for wi := range aw {
				w := mask.words[wi]
				for w != 0 {
					bit := bits.TrailingZeros64(w)
					w &= w - 1
					local := wi*64 + bit
					row := base + local
					if excCount != 0 {
						if bID, hit := vcc1CrossFDExcSeek(excData, excCount, stride, row, &excIdx); hit {
							if bID >= st.dictCount || sc.dictMatch[bID>>6]&(uint64(1)<<uint(bID&63)) == 0 {
								mask.clearBit(local)
							}
							continue
						}
					}
					var aID uint32
					if directRef {
						aID = uint32(compactReadBits(rData, row*rw, rw))
					} else {
						var ok bool
						aID, ok = resolveVCC1DictIDAt(&sc.vccRefs, sc.vccRefCount, refHole, row)
						if !ok {
							mask.clearBit(local)
							continue
						}
					}
					if int(aID) >= refDictCount || sc.vccDictMatch[aID>>6]&(uint64(1)<<uint(aID&63)) == 0 {
						mask.clearBit(local)
					}
				}
			}
			return true
		}
	}

	// Generic fallback (e.g. >256 dict entries or timestamp/UUID/IP ops).
	for wi := range aw {
		w := mask.words[wi]
		for w != 0 {
			bit := bits.TrailingZeros64(w)
			w &= w - 1
			local := wi*64 + bit
			row := base + local
			raw, ok := appendStreamValueVCC1(sc.rawBuf[:0], st, row, sc)
			if !ok {
				mask.clearBit(local)
				continue
			}
			sc.rawBuf = raw
			if !evalPredicateOnValue(p, raw, true) {
				mask.clearBit(local)
			}
		}
	}
	return true
}

// evalCrossDeltaPredicateOnChunk evaluates predicates over a CrossDelta column
// directly in int64 arithmetic when !isDate (zero ASCII formatting, single
// advancing exception cursor, 0 B/0 allocs warm).
func evalCrossDeltaPredicateOnChunk(
	st *compactStreamView,
	p *LeafPredicate,
	base, chunkRows int,
	mask *leafSelMask,
	sc *LateMatScratch,
) bool {
	if !sc.vccRefValid || len(st.data) < vccCrossDeltaHdrBytes {
		return false
	}
	bw := st.data[2]
	isDate := st.data[3]&vccStreamFlagDate != 0
	// CrossDelta values are always present and non-null.
	if p.Op == LeafPredIsNull || p.Op == LeafPredIsMissing || p.Op == LeafPredIsNotNull {
		hit := p.Op == LeafPredIsNotNull
		if p.Negate {
			hit = !hit
		}
		if !hit {
			mask.clear(chunkRows)
		}
		return true
	}

	aw := mask.activeWords()
	if !isDate && (p.Op == LeafPredEqInt || p.Op == LeafPredRangeInt) {
		refHole := int(binary.LittleEndian.Uint16(st.data[0:]))
		if refHole >= sc.vccRefCount {
			return false
		}
		ref := &sc.vccRefs[refHole]
		minDelta := int64(binary.LittleEndian.Uint64(st.data[4:]))
		excCount := int(binary.LittleEndian.Uint32(st.data[12:]))
		packedLen := vccCrossDeltaPackedBytes(st.count, bw)
		packed := st.data[vccCrossDeltaHdrBytes : vccCrossDeltaHdrBytes+packedLen]
		excData := st.data[vccCrossDeltaHdrBytes+packedLen:]
		isEq := p.Op == LeafPredEqInt
		lo, hi, loIncl, hiIncl, neg := p.IntLo, p.IntHi, p.LoIncl, p.HiIncl, p.Negate
		excIdx := 0
		directFOR := ref.kind == compactStreamFOR && len(ref.data) >= 8
		var refBase int64
		var refW int
		var refPacked []byte
		if directFOR {
			refBase = int64(binary.LittleEndian.Uint64(ref.data))
			refW = int(ref.width)
			refPacked = ref.data[8:]
		}
		wBits := int(bw)
		for wi := range aw {
			w := mask.words[wi]
			for w != 0 {
				bit := bits.TrailingZeros64(w)
				w &= w - 1
				local := wi*64 + bit
				row := base + local
				var iv int64
				if excCount != 0 {
					if ev, hit := vcc1CrossDeltaExcSeek(excData, excCount, row, &excIdx); hit {
						iv = ev
						goto check
					}
				}
				{
					var refVal int64
					if directFOR {
						if refW == 0 {
							refVal = refBase
						} else {
							refVal = int64(uint64(refBase) + compactReadBits(refPacked, row*refW, refW))
						}
					} else {
						var ok bool
						refVal, _, ok = resolveVCC1IntAt(&sc.vccRefs, sc.vccRefCount, refHole, row)
						if !ok {
							mask.clearBit(local)
							continue
						}
					}
					if wBits == 0 {
						iv = refVal + minDelta
					} else {
						iv = refVal + minDelta + int64(compactReadBits(packed, row*wBits, wBits))
					}
				}
			check:
				var match bool
				if isEq {
					match = iv == lo
				} else {
					match = (iv > lo || (loIncl && iv == lo)) &&
						(iv < hi || (hiIncl && iv == hi))
				}
				if neg {
					match = !match
				}
				if !match {
					mask.clearBit(local)
				}
			}
		}
		return true
	}

	// Date CrossDelta or string/decimal/timestamp predicate fallback.
	for wi := range aw {
		w := mask.words[wi]
		for w != 0 {
			bit := bits.TrailingZeros64(w)
			w &= w - 1
			local := wi*64 + bit
			row := base + local
			raw, ok := appendStreamValueVCC1(sc.rawBuf[:0], st, row, sc)
			if !ok {
				mask.clearBit(local)
				continue
			}
			sc.rawBuf = raw
			if !evalPredicateOnValue(p, raw, true) {
				mask.clearBit(local)
			}
		}
	}
	return true
}

// vcc1AggStreamRow aggregates one row of a CrossDelta or CrossFD stream with
// zero JSON parsing and zero heap allocations warm.
func vcc1AggStreamRow(st *compactStreamView, sp *LeafAggSpec, row int, acc *LeafAggAcc, sc *LateMatScratch) bool {
	if sc == nil || !sc.vccRefValid {
		return false
	}
	switch st.kind {
	case compactStreamCrossDelta:
		if sp.Op == LeafAggCount {
			acc.Count++
			return true
		}
		val, isDate, ok := decodeCrossDeltaValueAt(st, &sc.vccRefs, sc.vccRefCount, row)
		if !ok {
			return false
		}
		if !isDate && (sp.Op == LeafAggSumInt || sp.Op == LeafAggMinInt || sp.Op == LeafAggMaxInt) {
			return aggAddInt(acc, val, sp.Op)
		}
		if isDate {
			raw := appendCompactDate(sc.rawBuf[:0], int32(val))
			sc.rawBuf = raw
			return aggRawValue(sp, raw, acc)
		}
		raw := AppendCanonicalInt(sc.rawBuf[:0], val)
		sc.rawBuf = raw
		return aggRawValue(sp, raw, acc)
	case compactStreamCrossFD:
		bID, ok := decodeCrossFDValueIDAt(st, &sc.vccRefs, sc.vccRefCount, row)
		if !ok {
			return false
		}
		raw, ok := st.dictionaryEntry(bID)
		if !ok {
			return false
		}
		return aggRawValue(sp, raw, acc)
	default:
		return false
	}
}

// aggCrossDeltaGroupOnChunk fuses COUNT/SUM/MIN/MAX over a CrossDelta integer
// column in one pass with hoisted directFOR ref decode and a single advancing
// exception cursor (zero per-row ref-chain walk or binary search).
func aggCrossDeltaGroupOnChunk(
	st *compactStreamView,
	specs []LeafAggSpec,
	acc []LeafAggAcc,
	groupMask uint32,
	base, chunkRows int,
	mask *leafSelMask,
	surv int,
	sc *LateMatScratch,
) bool {
	if sc == nil || !sc.vccRefValid || len(st.data) < vccCrossDeltaHdrBytes {
		return false
	}
	isDate := st.data[3]&vccStreamFlagDate != 0
	if isDate {
		return false
	}
	needSum := false
	for gm := groupMask; gm != 0; {
		idx := bits.TrailingZeros32(gm)
		gm &= gm - 1
		switch specs[idx].Op {
		case LeafAggCount, LeafAggMinInt, LeafAggMaxInt:
		case LeafAggSumInt:
			needSum = true
		default:
			return false
		}
	}
	refHole := int(binary.LittleEndian.Uint16(st.data[0:]))
	if refHole >= sc.vccRefCount {
		return false
	}
	bw := st.data[2]
	minDelta := int64(binary.LittleEndian.Uint64(st.data[4:]))
	excCount := int(binary.LittleEndian.Uint32(st.data[12:]))
	packedLen := vccCrossDeltaPackedBytes(st.count, bw)
	packed := st.data[vccCrossDeltaHdrBytes : vccCrossDeltaHdrBytes+packedLen]
	excData := st.data[vccCrossDeltaHdrBytes+packedLen:]
	ref := &sc.vccRefs[refHole]
	directFOR := ref.kind == compactStreamFOR && len(ref.data) >= 8
	var refBase int64
	var refW int
	var refPacked []byte
	if directFOR {
		refBase = int64(binary.LittleEndian.Uint64(ref.data))
		refW = int(ref.width)
		refPacked = ref.data[8:]
	}
	wBits := int(bw)
	excIdx := 0
	// Advance excIdx to first exception >= base once per chunk.
	if excCount != 0 {
		lo, hi := 0, excCount
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if int(binary.LittleEndian.Uint16(excData[mid*vccCrossDeltaExcBytes:])) < base {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		excIdx = lo
	}
	var sumVal int64
	var minVal, maxVal int64
	hasVal := false
	aw := mask.activeWords()
	for wi := range aw {
		w := mask.words[wi]
		off := base + wi*64
		for w != 0 {
			bit := bits.TrailingZeros64(w)
			w &= w - 1
			row := off + bit
			var iv int64
			if excCount != 0 {
				if ev, hit := vcc1CrossDeltaExcSeek(excData, excCount, row, &excIdx); hit {
					iv = ev
					goto accum
				}
			}
			{
				var refVal int64
				if directFOR {
					switch refW {
					case 0:
						refVal = refBase
					case 8:
						refVal = int64(uint64(refBase) + uint64(refPacked[row]))
					case 16:
						refVal = int64(uint64(refBase) + uint64(binary.LittleEndian.Uint16(refPacked[row*2:row*2+2])))
					case 32:
						refVal = int64(uint64(refBase) + uint64(binary.LittleEndian.Uint32(refPacked[row*4:row*4+4])))
					default:
						refVal = int64(uint64(refBase) + compactReadBits(refPacked, row*refW, refW))
					}
				} else {
					var ok bool
					refVal, _, ok = resolveVCC1IntAt(&sc.vccRefs, sc.vccRefCount, refHole, row)
					if !ok {
						return false
					}
				}
				switch wBits {
				case 0:
					iv = refVal + minDelta
				case 8:
					iv = refVal + minDelta + int64(packed[row])
				case 16:
					iv = refVal + minDelta + int64(binary.LittleEndian.Uint16(packed[row*2:row*2+2]))
				default:
					iv = refVal + minDelta + int64(compactReadBits(packed, row*wBits, wBits))
				}
			}
		accum:
			if needSum {
				if !hasVal {
					sumVal = iv
				} else {
					var ok bool
					sumVal, ok = checkedAddInt64(sumVal, iv)
					if !ok {
						return false
					}
				}
			}
			if !hasVal {
				minVal, maxVal = iv, iv
				hasVal = true
			} else {
				if iv < minVal {
					minVal = iv
				}
				if iv > maxVal {
					maxVal = iv
				}
			}
		}
	}
	if !hasVal {
		return true
	}
	return commitFORGroupAggs(specs, acc, groupMask, surv, minVal, maxVal, sumVal, needSum)
}

// aggCrossFDGroupOnChunk fuses COUNT over a CrossFD dictionary column by
// mapping non-null colB dictIDs through fdMap onto refHole's packed IDs
// with an advancing exception cursor (zero string decoding per row).
func aggCrossFDGroupOnChunk(
	st *compactStreamView,
	specs []LeafAggSpec,
	acc []LeafAggAcc,
	groupMask uint32,
	base, chunkRows int,
	mask *leafSelMask,
	surv int,
	sc *LateMatScratch,
) bool {
	if sc == nil || !sc.vccRefValid || len(st.data) < vccCrossFDHdrBytes {
		return false
	}
	// Only fast-path COUNT groups here; other ops fall through cleanly.
	for gm := groupMask; gm != 0; {
		idx := bits.TrailingZeros32(gm)
		gm &= gm - 1
		if specs[idx].Op != LeafAggCount {
			return false
		}
	}
	refHole := int(binary.LittleEndian.Uint16(st.data[0:]))
	refDictCount := int(binary.LittleEndian.Uint16(st.data[2:]))
	excCount := int(binary.LittleEndian.Uint16(st.data[4:]))
	mapWidth := int(st.data[6])
	if refHole >= sc.vccRefCount || (mapWidth != 1 && mapWidth != 2) || st.dictCount > 256 || refDictCount > 256 {
		return false
	}
	clear(sc.dictMatch[:])
	for id := range st.dictCount {
		entry, ok := st.dictionaryEntry(id)
		if !ok {
			return false
		}
		if len(entry) != 4 || entry[0] != 'n' || entry[1] != 'u' || entry[2] != 'l' || entry[3] != 'l' {
			sc.dictMatch[id>>6] |= uint64(1) << uint(id&63)
		}
	}
	mapLen := refDictCount * mapWidth
	mapData := st.data[vccCrossFDHdrBytes : vccCrossFDHdrBytes+mapLen]
	excData := st.data[vccCrossFDHdrBytes+mapLen:]
	stride := 2 + mapWidth
	clear(sc.vccDictMatch[:])
	if mapWidth == 1 {
		for a := range refDictCount {
			bID := int(mapData[a])
			if bID < st.dictCount && sc.dictMatch[bID>>6]&(uint64(1)<<uint(bID&63)) != 0 {
				sc.vccDictMatch[a>>6] |= uint64(1) << uint(a&63)
			}
		}
	} else {
		for a := range refDictCount {
			bID := int(binary.LittleEndian.Uint16(mapData[a*2:]))
			if bID < st.dictCount && sc.dictMatch[bID>>6]&(uint64(1)<<uint(bID&63)) != 0 {
				sc.vccDictMatch[a>>6] |= uint64(1) << uint(a&63)
			}
		}
	}
	ref := &sc.vccRefs[refHole]
	directRef := ref.kind == compactStreamDictionary
	rw := int(ref.width)
	rData := ref.data
	excIdx := 0
	if excCount != 0 {
		lo, hi := 0, excCount
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if int(binary.LittleEndian.Uint16(excData[mid*stride:])) < base {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		excIdx = lo
	}
	var nn int64
	aw := mask.activeWords()
	for wi := range aw {
		w := mask.words[wi]
		off := base + wi*64
		for w != 0 {
			bit := bits.TrailingZeros64(w)
			w &= w - 1
			row := off + bit
			if excCount != 0 {
				if bID, hit := vcc1CrossFDExcSeek(excData, excCount, stride, row, &excIdx); hit {
					if bID < st.dictCount && sc.dictMatch[bID>>6]&(uint64(1)<<uint(bID&63)) != 0 {
						nn++
					}
					continue
				}
			}
			var aID uint32
			if directRef {
				aID = uint32(compactReadBits(rData, row*rw, rw))
			} else {
				var ok bool
				aID, ok = resolveVCC1DictIDAt(&sc.vccRefs, sc.vccRefCount, refHole, row)
				if !ok {
					return false
				}
			}
			if int(aID) < refDictCount && sc.vccDictMatch[aID>>6]&(uint64(1)<<uint(aID&63)) != 0 {
				nn++
			}
		}
	}
	for gm := groupMask; gm != 0; {
		idx := bits.TrailingZeros32(gm)
		gm &= gm - 1
		acc[idx].Count += nn
	}
	return true
}
