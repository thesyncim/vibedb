package storeio

import (
	"encoding/binary"
	"math/bits"
)

func (v *CompactPrimaryStripeView) hasVCC1() bool {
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
func (st *compactStreamView) decodeCrossDeltaValueAt(refs *[vccMaxRefHoles]compactStreamView, refCount, row int) (val int64, isDate, ok bool) {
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
func (st *compactStreamView) decodeCrossFDValueIDAt(refs *[vccMaxRefHoles]compactStreamView, refCount, row int) (int, bool) {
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
		val, isDate, ok := st.decodeCrossDeltaValueAt(&sc.vccRefs, sc.vccRefCount, row)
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
		bID, ok := st.decodeCrossFDValueIDAt(&sc.vccRefs, sc.vccRefCount, row)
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

func vcc1SeekRow(excData []byte, excCount, stride, targetRow int, curIdx *int) (int, bool) {
	idx := *curIdx
	for idx < excCount && int(binary.LittleEndian.Uint16(excData[idx*stride:])) < targetRow {
		idx++
	}
	*curIdx = idx
	if idx < excCount && int(binary.LittleEndian.Uint16(excData[idx*stride:])) == targetRow {
		return idx * stride, true
	}
	return 0, false
}

// vcc1CrossFDExcCursor advances monotonically across sorted CrossFD exceptions.
func vcc1CrossFDExcSeek(excData []byte, excCount, stride, targetRow int, curIdx *int) (bID int, hit bool) {
	off, ok := vcc1SeekRow(excData, excCount, stride, targetRow, curIdx)
	if !ok {
		return 0, false
	}
	if stride == 3 {
		return int(excData[off+2]), true
	}
	return int(binary.LittleEndian.Uint16(excData[off+2:])), true
}

// vcc1CrossDeltaExcSeek advances monotonically across sorted CrossDelta exceptions.
func vcc1CrossDeltaExcSeek(excData []byte, excCount, targetRow int, curIdx *int) (val int64, hit bool) {
	off, ok := vcc1SeekRow(excData, excCount, vccCrossDeltaExcBytes, targetRow, curIdx)
	if !ok {
		return 0, false
	}
	return int64(binary.LittleEndian.Uint64(excData[off+2:])), true
}

func vcc1MapDictMatch(dst, src *[4]uint64, mapData []byte, refDictCount, colDictCount, mapWidth int) {
	clear(dst[:])
	for a := range refDictCount {
		bID := readCrossFDMapID(mapData, a, mapWidth)
		if bID < colDictCount && src[bID>>6]&(uint64(1)<<uint(bID&63)) != 0 {
			dst[a>>6] |= uint64(1) << uint(a&63)
		}
	}
}

func vcc1ExcLowerBound(excData []byte, excCount, stride, base int) int {
	lo, hi := 0, excCount
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if int(binary.LittleEndian.Uint16(excData[mid*stride:])) < base {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

type vcc1FORRef struct {
	ok     bool
	base   int64
	width  int
	packed []byte
}

func vcc1DirectFOR(ref *compactStreamView) vcc1FORRef {
	if ref.kind != compactStreamFOR || len(ref.data) < 8 {
		return vcc1FORRef{}
	}
	return vcc1FORRef{
		ok:     true,
		base:   int64(binary.LittleEndian.Uint64(ref.data)),
		width:  int(ref.width),
		packed: ref.data[8:],
	}
}

func (f vcc1FORRef) at(row int) int64 {
	switch f.width {
	case 0:
		return f.base
	case 8:
		return int64(uint64(f.base) + uint64(f.packed[row]))
	case 16:
		return int64(uint64(f.base) + uint64(binary.LittleEndian.Uint16(f.packed[row*2:row*2+2])))
	case 32:
		return int64(uint64(f.base) + uint64(binary.LittleEndian.Uint32(f.packed[row*4:row*4+4])))
	default:
		return int64(uint64(f.base) + compactReadBits(f.packed, row*f.width, f.width))
	}
}

func vcc1CrossDeltaRow(ref *vcc1FORRef, refs *[vccMaxRefHoles]compactStreamView, refCount, refHole, row int, minDelta int64, wBits int, packed []byte) (int64, bool) {
	var refVal int64
	if ref.ok {
		refVal = ref.at(row)
	} else {
		var ok bool
		refVal, _, ok = resolveVCC1IntAt(refs, refCount, refHole, row)
		if !ok {
			return 0, false
		}
	}
	switch wBits {
	case 0:
		return refVal + minDelta, true
	case 8:
		return refVal + minDelta + int64(packed[row]), true
	case 16:
		return refVal + minDelta + int64(binary.LittleEndian.Uint16(packed[row*2:row*2+2])), true
	default:
		return refVal + minDelta + int64(compactReadBits(packed, row*wBits, wBits)), true
	}
}

func vcc1CrossFDRowOK(ref *compactStreamView, directRef bool, rw int, rData []byte, refs *[vccMaxRefHoles]compactStreamView, refCount, refHole, refDictCount, row int, vccDictMatch *[4]uint64) bool {
	var aID uint32
	if directRef {
		aID = uint32(compactReadBits(rData, row*rw, rw))
	} else {
		var ok bool
		aID, ok = resolveVCC1DictIDAt(refs, refCount, refHole, row)
		if !ok {
			return false
		}
	}
	return int(aID) < refDictCount && vccDictMatch[aID>>6]&(uint64(1)<<uint(aID&63)) != 0
}

// evalCrossFDPredicateOnChunk evaluates predicates over a CrossFD column by
// translating the predicate's matching colB dictID bitmap through fdMap onto
// refHole's packed dictionary IDs (zero string decoding per row, single
// advancing exception cursor, 0 B/0 allocs warm).
func (st *compactStreamView) evalCrossFDPredicateOnChunk(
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
				if ok && p.matchesValue(entry, true) {
					sc.dictMatch[id>>6] |= uint64(1) << uint(id&63)
				}
			}
			mapLen := refDictCount * mapWidth
			mapData := st.data[vccCrossFDHdrBytes : vccCrossFDHdrBytes+mapLen]
			excData := st.data[vccCrossFDHdrBytes+mapLen:]
			stride := 2 + mapWidth
			vcc1MapDictMatch(&sc.vccDictMatch, &sc.dictMatch, mapData, refDictCount, st.dictCount, mapWidth)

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
					if !vcc1CrossFDRowOK(ref, directRef, rw, rData, &sc.vccRefs, sc.vccRefCount, refHole, refDictCount, row, &sc.vccDictMatch) {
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
			if !p.matchesValue(raw, true) {
				mask.clearBit(local)
			}
		}
	}
	return true
}

// evalCrossDeltaPredicateOnChunk evaluates predicates over a CrossDelta column
// directly in int64 arithmetic when !isDate (zero ASCII formatting, single
// advancing exception cursor, 0 B/0 allocs warm).
func (st *compactStreamView) evalCrossDeltaPredicateOnChunk(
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
		forRef := vcc1DirectFOR(ref)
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
					var ok bool
					iv, ok = vcc1CrossDeltaRow(&forRef, &sc.vccRefs, sc.vccRefCount, refHole, row, minDelta, wBits, packed)
					if !ok {
						mask.clearBit(local)
						continue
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
			if !p.matchesValue(raw, true) {
				mask.clearBit(local)
			}
		}
	}
	return true
}

// aggVCC1Row aggregates one row of a CrossDelta or CrossFD stream with
// zero JSON parsing and zero heap allocations warm.
func (st *compactStreamView) aggVCC1Row(sp *LeafAggSpec, row int, acc *LeafAggAcc, sc *LateMatScratch) bool {
	if sc == nil || !sc.vccRefValid {
		return false
	}
	switch st.kind {
	case compactStreamCrossDelta:
		if sp.Op == LeafAggCount {
			acc.Count++
			return true
		}
		val, isDate, ok := st.decodeCrossDeltaValueAt(&sc.vccRefs, sc.vccRefCount, row)
		if !ok {
			return false
		}
		if !isDate && (sp.Op == LeafAggSumInt || sp.Op == LeafAggMinInt || sp.Op == LeafAggMaxInt) {
			return acc.addInt(val, sp.Op)
		}
		if isDate {
			raw := appendCompactDate(sc.rawBuf[:0], int32(val))
			sc.rawBuf = raw
			return sp.aggregateRaw(raw, acc)
		}
		raw := AppendCanonicalInt(sc.rawBuf[:0], val)
		sc.rawBuf = raw
		return sp.aggregateRaw(raw, acc)
	case compactStreamCrossFD:
		bID, ok := st.decodeCrossFDValueIDAt(&sc.vccRefs, sc.vccRefCount, row)
		if !ok {
			return false
		}
		raw, ok := st.dictionaryEntry(bID)
		if !ok {
			return false
		}
		return sp.aggregateRaw(raw, acc)
	default:
		return false
	}
}

// aggCrossDeltaGroupOnChunk fuses COUNT/SUM/MIN/MAX over a CrossDelta integer
// column in one pass with hoisted directFOR ref decode and a single advancing
// exception cursor (zero per-row ref-chain walk or binary search).
func (st *compactStreamView) aggCrossDeltaGroupOnChunk(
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
	forRef := vcc1DirectFOR(&sc.vccRefs[refHole])
	wBits := int(bw)
	excIdx := 0
	if excCount != 0 {
		excIdx = vcc1ExcLowerBound(excData, excCount, vccCrossDeltaExcBytes, base)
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
				var ok bool
				iv, ok = vcc1CrossDeltaRow(&forRef, &sc.vccRefs, sc.vccRefCount, refHole, row, minDelta, wBits, packed)
				if !ok {
					return false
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
func (st *compactStreamView) aggCrossFDGroupOnChunk(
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
	vcc1MapDictMatch(&sc.vccDictMatch, &sc.dictMatch, mapData, refDictCount, st.dictCount, mapWidth)
	ref := &sc.vccRefs[refHole]
	directRef := ref.kind == compactStreamDictionary
	rw := int(ref.width)
	rData := ref.data
	excIdx := 0
	if excCount != 0 {
		excIdx = vcc1ExcLowerBound(excData, excCount, stride, base)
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
