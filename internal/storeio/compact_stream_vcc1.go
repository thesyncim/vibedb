package storeio

import (
	"encoding/binary"
	"math/bits"
	"slices"
	"strconv"
)

// Inline cross-column stream kinds for VCS1 compact primary leaves.
// Guarded by compactPrimaryHasVCC1 in the stripe header so older decoders fail
// closed. Every cross-column stream references an earlier hole (refHole < hole)
// in the same shape, guaranteeing an acyclic DAG and O(1) stack-cached decode.
//
// Wire format for compactStreamCrossDelta (v.data):
//
//	[0..1]   refHole  (uint16 LE, strictly < hole)
//	[2]      bitWidth (0..64 for int, 0..32 for date)
//	[3]      flags    (0 = bare int64, vccStreamFlagDate = quoted YYYY-MM-DD)
//	[4..11]  minDelta (int64 LE; two's-complement wraparound for int)
//	[12..15] excCount (uint32 LE; <= rows/4, strictly < rows)
//	[...]    packed   (((rows * bitWidth) + 7) >> 3 bytes, trailing bits zero)
//	[...]    exc      (excCount * 10 bytes: u16 rowID strictly ascending, i64 val)
//
// Wire format for compactStreamCrossFD (v.data; colB dict lives in v.dictDir/v.dictData):
//
//	[0..1]   refHole      (uint16 LE, strictly < hole)
//	[2..3]   refDictCount (uint16 LE, must equal ref.dictCount)
//	[4..5]   excCount     (uint16 LE, <= 5% of rows and < rows)
//	[6]      mapWidth     (1 if colB dictCount <= 256 else 2)
//	[7]      flags        (0; reserved)
//	[...]    fdMap        (refDictCount * mapWidth bytes, each < colB dictCount)
//	[...]    exc          (excCount * (2 + mapWidth) bytes: u16 rowID strictly ascending, colB dictID)
const (
	vccCrossDeltaHdrBytes = 16
	vccCrossDeltaExcBytes = 10
	vccStreamFlagDate     = 1 << 0
	vccCrossFDHdrBytes    = 8
	vccMaxRefHoles        = 16
	vccMinShapeRows       = 16
)

// vccShapeScratch holds reusable per-shape buffers for inline cross-column
// encoding across leaves so warm builds allocate 0 B/op.
type vccShapeScratch struct {
	intHoles   []uint16
	intVals    [][]int64
	intFlat    []int64
	intFlatUse int

	dateHoles   []uint16
	dateVals    [][]int64
	dateFlat    []int64
	dateFlatUse int

	dictHoles   []uint16
	dictCounts  []int
	dictIDs     [][]uint32
	dictFlat    []uint32
	dictFlatUse int

	deltas       []uint64
	unpack       []int64
	excRows      []uint16
	excVals      []int64
	excIDs       []uint32
	fdMap        []uint32
	fdCounts     []uint32
	fdWinner     []uint32
	fdBestWinner []uint32
	fdBuf        []byte
	deltaBuf     []byte
}

func (s *vccShapeScratch) reset() {
	s.intHoles = s.intHoles[:0]
	s.intVals = s.intVals[:0]
	s.intFlatUse = 0

	s.dateHoles = s.dateHoles[:0]
	s.dateVals = s.dateVals[:0]
	s.dateFlatUse = 0

	s.dictHoles = s.dictHoles[:0]
	s.dictCounts = s.dictCounts[:0]
	s.dictIDs = s.dictIDs[:0]
	s.dictFlatUse = 0
}

func (s *vccShapeScratch) allocIntSlice(n int) []int64 {
	need := s.intFlatUse + n
	if cap(s.intFlat) < need {
		s.intFlat = make([]int64, need)
	} else {
		s.intFlat = s.intFlat[:need]
	}
	out := s.intFlat[s.intFlatUse:need]
	s.intFlatUse = need
	return out
}

func (s *vccShapeScratch) allocDateSlice(n int) []int64 {
	need := s.dateFlatUse + n
	if cap(s.dateFlat) < need {
		s.dateFlat = make([]int64, need)
	} else {
		s.dateFlat = s.dateFlat[:need]
	}
	out := s.dateFlat[s.dateFlatUse:need]
	s.dateFlatUse = need
	return out
}

func (s *vccShapeScratch) allocDictSlice(n int) []uint32 {
	need := s.dictFlatUse + n
	if cap(s.dictFlat) < need {
		s.dictFlat = make([]uint32, need)
	} else {
		s.dictFlat = s.dictFlat[:need]
	}
	out := s.dictFlat[s.dictFlatUse:need]
	s.dictFlatUse = need
	return out
}

// isVCCIntBaseKind reports stream kinds eligible as a base/target for cross-column int delta.
func isVCCIntBaseKind(kind uint8) bool {
	return kind == compactStreamFOR || kind == compactStreamDelta || kind == compactStreamDeltaPack
}

// decodeStreamIntValuesInto extracts all row integer values from a FOR/Delta/DeltaPack
// encoding directly into dst[:count]. Returns false for any non-matching kind.
func decodeStreamIntValuesInto(dst []int64, e compactStreamEncoding) bool {
	n := e.count
	if len(dst) < n || n < 0 {
		return false
	}
	switch e.kind {
	case compactStreamFOR:
		if len(e.data) < 8 {
			return false
		}
		base := int64(binary.LittleEndian.Uint64(e.data))
		packed := e.data[8:]
		w := int(e.width)
		if w == 0 {
			for i := range n {
				dst[i] = base
			}
			return true
		}
		for i := range n {
			dst[i] = base + int64(compactReadBits(packed, i*w, w))
		}
		return true
	case compactStreamDelta:
		var val int64
		cursor := 0
		for i := range n {
			if i%compactStreamRestart == 0 {
				block := i / compactStreamRestart
				at := block * 4
				if len(e.data)-at < 4 {
					return false
				}
				cursor = int(binary.LittleEndian.Uint32(e.data[at:]))
				if len(e.data)-cursor < 8 {
					return false
				}
				val = int64(binary.LittleEndian.Uint64(e.data[cursor:]))
				cursor += 8
			} else {
				u, sz, ok := readCompactUvarint(e.data[cursor:])
				if !ok {
					return false
				}
				cursor += sz
				val += int64(u>>1) ^ -int64(u&1)
			}
			dst[i] = val
		}
		return true
	case compactStreamDeltaPack:
		var val int64
		cursor := 0
		w := 0
		for i := range n {
			if i%compactStreamRestart == 0 {
				block := i / compactStreamRestart
				at := block * 4
				if len(e.data)-at < 4 {
					return false
				}
				cursor = int(binary.LittleEndian.Uint32(e.data[at:]))
				if len(e.data)-cursor < 9 {
					return false
				}
				val = int64(binary.LittleEndian.Uint64(e.data[cursor:]))
				w = int(e.data[cursor+8])
				cursor += 9
			} else {
				within := i%compactStreamRestart - 1
				u := compactReadBits(e.data[cursor:], within*w, w)
				val += int64(u>>1) ^ -int64(u&1)
			}
			dst[i] = val
		}
		return true
	}
	return false
}

// decodeStreamDateValuesInto extracts day ordinals from a compactStreamDate encoding.
func decodeStreamDateValuesInto(dst []int64, e compactStreamEncoding) bool {
	if e.kind != compactStreamDate || len(e.data) < 4 || len(dst) < e.count {
		return false
	}
	base := int64(int32(binary.LittleEndian.Uint32(e.data)))
	packed := e.data[4:]
	w := int(e.width)
	for i := range e.count {
		if w == 0 {
			dst[i] = base
		} else {
			dst[i] = base + int64(compactReadBits(packed, i*w, w))
		}
	}
	return true
}

// decodeStreamDictIDsInto extracts dictionary code IDs from a compactStreamDictionary encoding.
func decodeStreamDictIDsInto(dst []uint32, e compactStreamEncoding) bool {
	if e.kind != compactStreamDictionary || len(e.dict) == 0 || len(dst) < e.count {
		return false
	}
	w := int(e.width)
	for i := range e.count {
		if w == 0 {
			dst[i] = 0
		} else {
			dst[i] = uint32(compactReadBits(e.data, i*w, w))
		}
	}
	return true
}

func vccCrossDeltaPackedBytes(rows int, bw uint8) int {
	if bw == 0 || rows == 0 {
		return 0
	}
	return int((uint64(rows)*uint64(bw) + 7) >> 3)
}

// tryEncodeCompactCrossDelta searches prior candidate base holes and returns the
// strictly smallest compactStreamCrossDelta encoding when it beats indepBytes.
func (s *vccShapeScratch) tryEncodeCompactCrossDelta(
	colVals []int64,
	refHoles []uint16,
	refVals [][]int64,
	isDate bool,
	indepBytes int,
) (compactStreamEncoding, bool) {
	n := len(colVals)
	if n < vccMinShapeRows || n > CompactPrimaryStripeMaxRows || len(refHoles) == 0 {
		return compactStreamEncoding{}, false
	}
	maxPayload := indepBytes - compactStreamHeader - 1 // strictly smaller total encoded bytes
	if maxPayload < vccCrossDeltaHdrBytes {
		return compactStreamEncoding{}, false
	}
	if cap(s.deltas) < n {
		s.deltas = make([]uint64, n)
	}
	deltas := s.deltas[:n]
	maxExc := n / 4
	maxBWCap := uint8(64)
	if isDate {
		maxBWCap = 32
	}

	bestRef := -1
	bestBytes := maxPayload + 1
	bestBW := uint8(0)
	bestMinD := int64(0)
	bestExcCount := 0

	evalCandidate := func(rIdx int, colA []int64, baseD int64) {
		var hist [65]int
		for i := range n {
			u := uint64((colVals[i] - colA[i]) - baseD)
			deltas[i] = u
			hist[bits.Len64(u)]++
		}
		above := n
		for bw := uint8(0); bw <= maxBWCap; bw++ {
			above -= hist[bw]
			if above > maxExc {
				continue
			}
			total := vccCrossDeltaHdrBytes + vccCrossDeltaPackedBytes(n, bw) + above*vccCrossDeltaExcBytes
			if total < bestBytes {
				bestBytes = total
				bestRef = rIdx
				bestBW = bw
				bestMinD = baseD
				bestExcCount = above
			}
		}
	}

	for rIdx, refHole := range refHoles {
		if refHole >= vccMaxRefHoles {
			continue
		}
		colA := refVals[rIdx]
		if len(colA) != n {
			continue
		}
		minD := colVals[0] - colA[0]
		for i := 1; i < n; i++ {
			if d := colVals[i] - colA[i]; d < minD {
				minD = d
			}
		}
		evalCandidate(rIdx, colA, minD)
		// Guard against a rare huge negative outlier poisoning minD (e.g.
		// MinInt64 wraparound): also test a robust anchor from the middle
		// sample when exceptions are allowed and minD isn't already optimal.
		if maxExc > 0 && n >= 8 && !(bestRef == rIdx && bestExcCount == 0 && bestBW == 0) {
			var samp [5]int64
			samp[0] = colVals[1] - colA[1]
			samp[1] = colVals[n/4] - colA[n/4]
			samp[2] = colVals[n/2] - colA[n/2]
			samp[3] = colVals[(3*n)/4] - colA[(3*n)/4]
			samp[4] = colVals[n-2] - colA[n-2]
			// Sort 5 elements (tiny insertion sort) and anchor at second-smallest - 128.
			for a := 1; a < 5; a++ {
				v := samp[a]
				b := a - 1
				for b >= 0 && samp[b] > v {
					samp[b+1] = samp[b]
					b--
				}
				samp[b+1] = v
			}
			for _, alt := range [2]int64{samp[1], samp[1] - 128} {
				if alt != minD {
					evalCandidate(rIdx, colA, alt)
				}
			}
		}
	}
	if bestRef < 0 {
		return compactStreamEncoding{}, false
	}

	// Materialize winning cross-delta payload into reusable s.deltaBuf.
	colA := refVals[bestRef]
	refHole := refHoles[bestRef]
	packedLen := vccCrossDeltaPackedBytes(n, bestBW)
	s.deltaBuf = slices.Grow(s.deltaBuf[:0], bestBytes)[:bestBytes]
	clear(s.deltaBuf[:bestBytes])

	binary.LittleEndian.PutUint16(s.deltaBuf[0:], refHole)
	s.deltaBuf[2] = bestBW
	var flags uint8
	if isDate {
		flags = vccStreamFlagDate
	}
	s.deltaBuf[3] = flags
	binary.LittleEndian.PutUint64(s.deltaBuf[4:], uint64(bestMinD))
	binary.LittleEndian.PutUint32(s.deltaBuf[12:], uint32(bestExcCount))

	packed := s.deltaBuf[vccCrossDeltaHdrBytes : vccCrossDeltaHdrBytes+packedLen]
	excDst := s.deltaBuf[vccCrossDeltaHdrBytes+packedLen:]
	var bwMask uint64
	if bestBW == 64 {
		bwMask = ^uint64(0)
	} else if bestBW != 0 {
		bwMask = uint64(1)<<uint(bestBW) - 1
	}
	excAt := 0
	for i := range n {
		u := uint64((colVals[i] - colA[i]) - bestMinD)
		if u > bwMask {
			off := excAt * vccCrossDeltaExcBytes
			binary.LittleEndian.PutUint16(excDst[off:], uint16(i))
			binary.LittleEndian.PutUint64(excDst[off+2:], uint64(colVals[i]))
			excAt++
			u = 0
		}
		if bestBW != 0 && u != 0 {
			writeCompactBits(packed, i*int(bestBW), int(bestBW), u)
		}
	}
	if excAt != bestExcCount {
		return compactStreamEncoding{}, false
	}
	return compactStreamEncoding{
		kind:  compactStreamCrossDelta,
		count: n,
		data:  s.deltaBuf[:bestBytes],
	}, true
}

// writeCompactBits writes w (1..64) low bits of val starting at bitPos in dst.
func writeCompactBits(dst []byte, bitPos, w int, val uint64) {
	rem := w
	at := bitPos
	for rem > 0 {
		byteIdx := at >> 3
		bitOff := at & 7
		take := min(8-bitOff, rem)
		mask := uint8((1<<uint(take) - 1) << uint(bitOff))
		dst[byteIdx] = (dst[byteIdx] &^ mask) | uint8((val<<uint(bitOff))&uint64(mask))
		val >>= uint(take)
		at += take
		rem -= take
	}
}

// tryEncodeCompactCrossFD checks prior dictionary holes in the same shape and
// returns a compactStreamCrossFD encoding reusing indep's dictionary slice ONLY
// when total serialized bytes are strictly smaller than indepBytes.
func (s *vccShapeScratch) tryEncodeCompactCrossFD(
	indep compactStreamEncoding,
	colIDs []uint32,
	indepBytes int,
) (compactStreamEncoding, bool) {
	n := len(colIDs)
	colDictCount := len(indep.dict)
	if n < vccMinShapeRows || n > CompactPrimaryStripeMaxRows ||
		colDictCount == 0 || colDictCount > 65535 || len(s.dictHoles) == 0 {
		return compactStreamEncoding{}, false
	}
	dictHeaderBytes := compactStreamHeader + colDictCount*2
	for _, entry := range indep.dict {
		dictHeaderBytes += len(entry)
	}
	maxPayload := indepBytes - dictHeaderBytes - 1 // strictly smaller total encoded bytes
	if maxPayload < vccCrossFDHdrBytes {
		return compactStreamEncoding{}, false
	}
	mapWidth := 1
	if colDictCount > 256 {
		mapWidth = 2
	}
	maxExc := (n * DefaultVFDMaxExcPct) / 100
	if maxExc >= n {
		maxExc = n - 1
	}

	bestRef := -1
	bestBytes := maxPayload + 1
	bestExcCount := 0

	for rIdx, refHole := range s.dictHoles {
		if refHole >= vccMaxRefHoles {
			continue
		}
		refDictCount := s.dictCounts[rIdx]
		if refDictCount <= 0 || refDictCount > 65535 {
			continue
		}
		// Reject if map table alone can't beat independent encoding.
		if vccCrossFDHdrBytes+refDictCount*mapWidth >= bestBytes {
			continue
		}
		refIDs := s.dictIDs[rIdx]
		if len(refIDs) != n {
			continue
		}
		// For each refCode, find its modal (most frequent) colB dict code.
		excCount, ok := s.computeFDModalMap(refIDs, colIDs, refDictCount, colDictCount, maxExc)
		if !ok {
			continue
		}
		total := vccCrossFDHdrBytes + refDictCount*mapWidth + excCount*(2+mapWidth)
		if total < bestBytes {
			bestBytes = total
			bestRef = rIdx
			bestExcCount = excCount
			// Preserve the winning map via slice swap to avoid recomputing it.
			s.fdWinner, s.fdBestWinner = s.fdBestWinner, s.fdWinner
		}
	}
	if bestRef < 0 {
		return compactStreamEncoding{}, false
	}

	refHole := s.dictHoles[bestRef]
	refDictCount := s.dictCounts[bestRef]
	refIDs := s.dictIDs[bestRef]
	bestWinner := s.fdBestWinner[:refDictCount]

	s.fdBuf = slices.Grow(s.fdBuf[:0], bestBytes)[:bestBytes]
	clear(s.fdBuf[:bestBytes])
	binary.LittleEndian.PutUint16(s.fdBuf[0:], refHole)
	binary.LittleEndian.PutUint16(s.fdBuf[2:], uint16(refDictCount))
	binary.LittleEndian.PutUint16(s.fdBuf[4:], uint16(bestExcCount))
	s.fdBuf[6] = byte(mapWidth)
	s.fdBuf[7] = 0

	mapDst := s.fdBuf[vccCrossFDHdrBytes : vccCrossFDHdrBytes+refDictCount*mapWidth]
	for a := range refDictCount {
		if mapWidth == 1 {
			mapDst[a] = byte(bestWinner[a])
		} else {
			binary.LittleEndian.PutUint16(mapDst[a*2:], uint16(bestWinner[a]))
		}
	}
	excDst := s.fdBuf[vccCrossFDHdrBytes+refDictCount*mapWidth:]
	stride := 2 + mapWidth
	excAt := 0
	for i := range n {
		want := bestWinner[refIDs[i]]
		if colIDs[i] != want {
			off := excAt * stride
			binary.LittleEndian.PutUint16(excDst[off:], uint16(i))
			if mapWidth == 1 {
				excDst[off+2] = byte(colIDs[i])
			} else {
				binary.LittleEndian.PutUint16(excDst[off+2:], uint16(colIDs[i]))
			}
			excAt++
		}
	}
	if excAt != bestExcCount {
		return compactStreamEncoding{}, false
	}
	return compactStreamEncoding{
		kind:  compactStreamCrossFD,
		count: n,
		dict:  indep.dict,
		data:  s.fdBuf[:bestBytes],
	}, true
}

// computeFDModalMap finds the majority colB code for each refCode in a single
// pass over refIDs/colIDs (O(N + R*C), 0 allocs warm). Transitions lazily from
// the pure-FD fast path into the flat count table on the first conflict so
// pure FDs never touch fdCounts and non-pure FDs never re-scan rows 0..i-1.
func (s *vccShapeScratch) computeFDModalMap(refIDs, colIDs []uint32, refC, colC, maxExc int) (int, bool) {
	if cap(s.fdWinner) < refC {
		s.fdWinner = make([]uint32, refC)
	}
	winner := s.fdWinner[:refC]
	const sentinel = ^uint32(0)
	for a := range refC {
		winner[a] = sentinel
	}
	var counts []uint32
	tableLen := refC * colC
	for i, a := range refIDs {
		b := colIDs[i]
		if int(a) >= refC || int(b) >= colC {
			return 0, false
		}
		if counts != nil {
			counts[int(a)*colC+int(b)]++
			continue
		}
		if winner[a] == sentinel {
			winner[a] = b
			continue
		}
		if winner[a] == b {
			continue
		}
		// First conflict: bail if table exceeds bound or maxExc == 0.
		if maxExc == 0 || tableLen > 65536 {
			return 0, false
		}
		if cap(s.fdCounts) < tableLen {
			s.fdCounts = make([]uint32, tableLen)
		}
		counts = s.fdCounts[:tableLen]
		clear(counts)
		// Every earlier row j < i agreed with winner[refIDs[j]].
		for _, prevA := range refIDs[:i] {
			counts[int(prevA)*colC+int(winner[prevA])]++
		}
		counts[int(a)*colC+int(b)]++
	}
	if counts == nil {
		for a := range refC {
			if winner[a] == sentinel {
				winner[a] = 0
			}
		}
		return 0, true
	}
	excCount := 0
	for a := range refC {
		row := counts[a*colC : (a+1)*colC]
		bestB := uint32(0)
		bestFreq := uint32(0)
		total := uint32(0)
		for b, freq := range row {
			total += freq
			if freq > bestFreq {
				bestFreq = freq
				bestB = uint32(b)
			}
		}
		winner[a] = bestB
		excCount += int(total - bestFreq)
		if excCount > maxExc {
			return 0, false
		}
	}
	return excCount, true
}

// maybeEncodeShapeVCC1 checks whether an already-encoded hole stream can be
// replaced by a strictly smaller compactStreamCrossDelta or compactStreamCrossFD.
// Leaves indep untouched and records eligible base holes into s.
func (s *vccShapeScratch) maybeEncodeShapeVCC1(hole int, indep compactStreamEncoding) (compactStreamEncoding, bool) {
	if hole >= vccMaxRefHoles {
		return indep, false
	}
	indepBytes := indep.encodedBytes()
	switch {
	case isVCCIntBaseKind(indep.kind):
		colVals := s.allocIntSlice(indep.count)
		if !decodeStreamIntValuesInto(colVals, indep) {
			return indep, false
		}
		enc, used := s.tryEncodeCompactCrossDelta(colVals, s.intHoles, s.intVals, false, indepBytes)
		if used {
			return enc, true
		}
		// Only record independent base streams (non-recursive acyclic DAG).
		s.intHoles = append(s.intHoles, uint16(hole))
		s.intVals = append(s.intVals, colVals)
	case indep.kind == compactStreamDate:
		colVals := s.allocDateSlice(indep.count)
		if !decodeStreamDateValuesInto(colVals, indep) {
			return indep, false
		}
		enc, used := s.tryEncodeCompactCrossDelta(colVals, s.dateHoles, s.dateVals, true, indepBytes)
		if used {
			return enc, true
		}
		s.dateHoles = append(s.dateHoles, uint16(hole))
		s.dateVals = append(s.dateVals, colVals)
	case indep.kind == compactStreamDictionary && len(indep.dict) > 0:
		colIDs := s.allocDictSlice(indep.count)
		if !decodeStreamDictIDsInto(colIDs, indep) {
			return indep, false
		}
		enc, used := s.tryEncodeCompactCrossFD(indep, colIDs, indepBytes)
		if used {
			return enc, true
		}
		s.dictHoles = append(s.dictHoles, uint16(hole))
		s.dictCounts = append(s.dictCounts, len(indep.dict))
		s.dictIDs = append(s.dictIDs, colIDs)
	}
	return indep, false
}

// --- Validation (fail-closed) ---

func (v compactStreamView) validateCrossDeltaSyntax() bool {
	if v.kind != compactStreamCrossDelta || v.width != 0 || v.dictCount != 0 ||
		len(v.data) < vccCrossDeltaHdrBytes || v.count < vccMinShapeRows ||
		v.count > CompactPrimaryStripeMaxRows {
		return false
	}
	refHole := int(binary.LittleEndian.Uint16(v.data[0:]))
	bw := v.data[2]
	flags := v.data[3]
	excCount := int(binary.LittleEndian.Uint32(v.data[12:]))
	if refHole >= vccMaxRefHoles || flags&^vccStreamFlagDate != 0 {
		return false
	}
	isDate := flags&vccStreamFlagDate != 0
	if (!isDate && bw > 64) || (isDate && bw > 32) {
		return false
	}
	if excCount > v.count/4 || excCount >= v.count {
		return false
	}
	packedLen := vccCrossDeltaPackedBytes(v.count, bw)
	wantLen := uint64(vccCrossDeltaHdrBytes) + uint64(packedLen) + uint64(excCount)*vccCrossDeltaExcBytes
	if wantLen != uint64(len(v.data)) {
		return false
	}
	// Trailing unused bits in the final packed byte must be zero.
	if bw != 0 && packedLen != 0 {
		if rem := (v.count * int(bw)) & 7; rem != 0 {
			if v.data[vccCrossDeltaHdrBytes+packedLen-1]>>uint(rem) != 0 {
				return false
			}
		}
	}
	exc := v.data[vccCrossDeltaHdrBytes+packedLen:]
	dateLimit := int64(compactDaysBeforeYear(10_000))
	prev := -1
	for i := range excCount {
		rowID := int(binary.LittleEndian.Uint16(exc[i*vccCrossDeltaExcBytes:]))
		if rowID <= prev || rowID >= v.count {
			return false
		}
		if isDate {
			val := int64(binary.LittleEndian.Uint64(exc[i*vccCrossDeltaExcBytes+2:]))
			if val < 0 || val >= dateLimit {
				return false
			}
		}
		prev = rowID
	}
	return true
}

func (v compactStreamView) validateCrossDeltaRef(hole int, ref *compactStreamView) bool {
	if !v.validateCrossDeltaSyntax() || ref == nil || ref.count != v.count {
		return false
	}
	refHole := int(binary.LittleEndian.Uint16(v.data[0:]))
	if refHole >= hole {
		return false
	}
	isDate := v.data[3]&vccStreamFlagDate != 0
	if isDate {
		return ref.kind == compactStreamDate
	}
	return isVCCIntBaseKind(ref.kind)
}

func (v compactStreamView) validateCrossFDSyntax() bool {
	if v.kind != compactStreamCrossFD || v.width != 0 || v.dictCount == 0 ||
		len(v.data) < vccCrossFDHdrBytes || v.count < vccMinShapeRows ||
		v.count > CompactPrimaryStripeMaxRows {
		return false
	}
	refHole := int(binary.LittleEndian.Uint16(v.data[0:]))
	refDictCount := int(binary.LittleEndian.Uint16(v.data[2:]))
	excCount := int(binary.LittleEndian.Uint16(v.data[4:]))
	mapWidth := int(v.data[6])
	flags := v.data[7]
	if refHole >= vccMaxRefHoles || refDictCount == 0 || flags != 0 {
		return false
	}
	wantMapWidth := 1
	if v.dictCount > 256 {
		wantMapWidth = 2
	}
	if mapWidth != wantMapWidth {
		return false
	}
	maxExc := (v.count * DefaultVFDMaxExcPct) / 100
	if excCount > maxExc || excCount >= v.count {
		return false
	}
	mapLen := refDictCount * mapWidth
	stride := 2 + mapWidth
	wantLen := uint64(vccCrossFDHdrBytes) + uint64(mapLen) + uint64(excCount)*uint64(stride)
	if wantLen != uint64(len(v.data)) {
		return false
	}
	mapData := v.data[vccCrossFDHdrBytes : vccCrossFDHdrBytes+mapLen]
	for a := range refDictCount {
		var bID int
		if mapWidth == 1 {
			bID = int(mapData[a])
		} else {
			bID = int(binary.LittleEndian.Uint16(mapData[a*2:]))
		}
		if bID >= v.dictCount {
			return false
		}
	}
	excData := v.data[vccCrossFDHdrBytes+mapLen:]
	prev := -1
	for i := range excCount {
		off := i * stride
		rowID := int(binary.LittleEndian.Uint16(excData[off:]))
		if rowID <= prev || rowID >= v.count {
			return false
		}
		var bID int
		if mapWidth == 1 {
			bID = int(excData[off+2])
		} else {
			bID = int(binary.LittleEndian.Uint16(excData[off+2:]))
		}
		if bID >= v.dictCount {
			return false
		}
		prev = rowID
	}
	return true
}

func (v compactStreamView) validateCrossFDRef(hole int, ref *compactStreamView) bool {
	if !v.validateCrossFDSyntax() || ref == nil || ref.count != v.count ||
		ref.kind != compactStreamDictionary || ref.dictCount == 0 {
		return false
	}
	refHole := int(binary.LittleEndian.Uint16(v.data[0:]))
	refDictCount := int(binary.LittleEndian.Uint16(v.data[2:]))
	return refHole < hole && refDictCount == ref.dictCount
}

// --- Zero-alloc single-row & SIMD batch decode ---

func (v compactStreamView) vccIntAt(ordinal int) (int64, bool) {
	switch v.kind {
	case compactStreamFOR:
		base := int64(binary.LittleEndian.Uint64(v.data))
		return base + int64(compactReadBits(v.data[8:], ordinal*int(v.width), int(v.width))), true
	case compactStreamDelta:
		return v.restartInteger(ordinal, 0)
	case compactStreamDeltaPack:
		return v.vccPackedDeltaIntAt(ordinal)
	case compactStreamDate:
		base := int32(binary.LittleEndian.Uint32(v.data))
		return int64(base + int32(compactReadBits(v.data[4:], ordinal*int(v.width), int(v.width)))), true
	default:
		return 0, false
	}
}

// vccPackedDeltaIntAt decodes one row from a compactStreamDeltaPack stream
// using the shared 4x-unrolled 64-bit bit-buffer refill decoder.
func (v compactStreamView) vccPackedDeltaIntAt(row int) (int64, bool) {
	if row < 0 || row >= v.count {
		return 0, false
	}
	block := row / compactStreamRestart
	if block*4+4 > len(v.data) {
		return 0, false
	}
	cursor := int(binary.LittleEndian.Uint32(v.data[block*4:]))
	if len(v.data)-cursor < 9 {
		return 0, false
	}
	value := int64(binary.LittleEndian.Uint64(v.data[cursor:]))
	width := int(v.data[cursor+8])
	steps := row - block*compactStreamRestart
	if steps == 0 || width == 0 {
		return value, true
	}
	return decodePackedDeltaSteps(value, v.data[cursor+9:], width, steps), true
}

func (v compactStreamView) vccDictIDAt(ordinal int) (uint32, bool) {
	if v.kind != compactStreamDictionary || ordinal < 0 || ordinal >= v.count {
		return 0, false
	}
	w := int(v.width)
	if w == 0 {
		return 0, true
	}
	bit := ordinal * w
	byteIdx := bit >> 3
	shift := bit & 7
	if w <= 8 && byteIdx < len(v.data) && shift+w <= 8 {
		return uint32((v.data[byteIdx] >> shift) & ((1 << w) - 1)), true
	}
	return uint32(compactReadBits(v.data, bit, w)), true
}

func (v compactStreamView) decodeCrossDeltaAt(ordinal int, refVal int64) (val int64, isDate, ok bool) {
	if ordinal < 0 || ordinal >= v.count || len(v.data) < vccCrossDeltaHdrBytes {
		return 0, false, false
	}
	bw := v.data[2]
	isDate = v.data[3]&vccStreamFlagDate != 0
	minDelta := int64(binary.LittleEndian.Uint64(v.data[4:]))
	excCount := int(binary.LittleEndian.Uint32(v.data[12:]))
	packedLen := vccCrossDeltaPackedBytes(v.count, bw)
	if excCount != 0 {
		exc := v.data[vccCrossDeltaHdrBytes+packedLen:]
		lo, hi := 0, excCount
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			r := int(binary.LittleEndian.Uint16(exc[mid*vccCrossDeltaExcBytes:]))
			if r < ordinal {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < excCount && int(binary.LittleEndian.Uint16(exc[lo*vccCrossDeltaExcBytes:])) == ordinal {
			ev := int64(binary.LittleEndian.Uint64(exc[lo*vccCrossDeltaExcBytes+2:]))
			if isDate && (ev < 0 || ev >= int64(compactDaysBeforeYear(10_000))) {
				return 0, isDate, false
			}
			return ev, isDate, true
		}
	}
	var u uint64
	if bw != 0 {
		u = compactReadBits(v.data[vccCrossDeltaHdrBytes:vccCrossDeltaHdrBytes+packedLen], ordinal*int(bw), int(bw))
	}
	val = refVal + minDelta + int64(u)
	if isDate && (val < 0 || val >= int64(compactDaysBeforeYear(10_000))) {
		return 0, isDate, false
	}
	return val, isDate, true
}

func (v compactStreamView) appendCrossDeltaAt(dst []byte, ordinal int, refVal int64) ([]byte, bool) {
	val, isDate, ok := v.decodeCrossDeltaAt(ordinal, refVal)
	if !ok {
		return dst, false
	}
	if isDate {
		return appendCompactDate(dst, int32(val)), true
	}
	return vccAppendCanonicalInt(dst, val), true
}

// vccAppendCanonicalInt extends AppendCanonicalInt's decimal-pair fast path to
// 7..10 digit values (covering Unix epoch timestamps and medium counters) so
// VCC1 leaf decoding avoids strconv.AppendInt/formatBase10 on the hot path.
func vccAppendCanonicalInt(dst []byte, v int64) []byte {
	if v >= 0 {
		if v < 1_000_000 {
			return AppendCanonicalInt(dst, v)
		}
		if v >= 100_000_000 && v < 10_000_000_000 {
			return vccAppendUint9to10(dst, uint64(v))
		}
		return strconv.AppendInt(dst, v, 10)
	}
	if v > -1_000_000 {
		return AppendCanonicalInt(dst, v)
	}
	if v <= -100_000_000 && v > -10_000_000_000 {
		dst = append(dst, '-')
		return vccAppendUint9to10(dst, uint64(-v))
	}
	return strconv.AppendInt(dst, v, 10)
}

func vccAppendUint9to10(dst []byte, v uint64) []byte {
	hi := v / 100_000_000
	lo := v - hi*100_000_000
	if hi >= 10 {
		at := hi * 2
		dst = append(dst, canonicalDecimalPairs[at], canonicalDecimalPairs[at+1])
	} else {
		dst = append(dst, byte(hi)+'0')
	}
	return appendFixedUint8(dst, uint32(lo))
}

func vccCanonicalIntLen(v int64) int {
	neg := 0
	var u uint64
	if v < 0 {
		neg = 1
		u = uint64(-v)
	} else {
		u = uint64(v)
	}
	switch {
	case u < 10:
		return neg + 1
	case u < 100:
		return neg + 2
	case u < 1_000:
		return neg + 3
	case u < 10_000:
		return neg + 4
	case u < 100_000:
		return neg + 5
	case u < 1_000_000:
		return neg + 6
	case u < 10_000_000:
		return neg + 7
	case u < 100_000_000:
		return neg + 8
	case u < 1_000_000_000:
		return neg + 9
	case u < 10_000_000_000:
		return neg + 10
	case u < 100_000_000_000:
		return neg + 11
	case u < 1_000_000_000_000:
		return neg + 12
	case u < 10_000_000_000_000:
		return neg + 13
	case u < 100_000_000_000_000:
		return neg + 14
	case u < 1_000_000_000_000_000:
		return neg + 15
	case u < 10_000_000_000_000_000:
		return neg + 16
	case u < 100_000_000_000_000_000:
		return neg + 17
	case u < 1_000_000_000_000_000_000:
		return neg + 18
	case u < 10_000_000_000_000_000_000:
		return neg + 19
	default:
		return neg + 20
	}
}

// decodeCrossDeltaBatchInto reconstructs all v.count values using NEON/AVX2
// SIMD vadd (reusing vccAddConstImpl / vccAddDeltaImpl from vcc1_correlation.go)
// at 0 B/op, 0 allocs/op warm.
func (v compactStreamView) decodeCrossDeltaBatchInto(dst, colA, unpackTmp []int64) bool {
	n := v.count
	if len(dst) < n || len(colA) < n || len(v.data) < vccCrossDeltaHdrBytes {
		return false
	}
	bw := v.data[2]
	minDelta := int64(binary.LittleEndian.Uint64(v.data[4:]))
	excCount := int(binary.LittleEndian.Uint32(v.data[12:]))
	packedLen := vccCrossDeltaPackedBytes(n, bw)
	dst = dst[:n]
	colA = colA[:n]
	if bw == 0 {
		vccAddConstImpl(dst, colA, minDelta)
	} else {
		if len(unpackTmp) < n {
			return false
		}
		packed := v.data[vccCrossDeltaHdrBytes : vccCrossDeltaHdrBytes+packedLen]
		tmp := unpackTmp[:n]
		w := int(bw)
		for i := range n {
			tmp[i] = int64(compactReadBits(packed, i*w, w))
		}
		vccAddDeltaImpl(dst, colA, tmp, minDelta)
	}
	if excCount != 0 {
		exc := v.data[vccCrossDeltaHdrBytes+packedLen:]
		for i := range excCount {
			rowID := int(binary.LittleEndian.Uint16(exc[i*vccCrossDeltaExcBytes:]))
			if rowID >= n {
				return false
			}
			dst[rowID] = int64(binary.LittleEndian.Uint64(exc[i*vccCrossDeltaExcBytes+2:]))
		}
	}
	return true
}

func (v compactStreamView) crossFDIDAt(ordinal int, refID uint32) (int, bool) {
	if ordinal < 0 || ordinal >= v.count || len(v.data) < vccCrossFDHdrBytes {
		return 0, false
	}
	refDictCount := int(binary.LittleEndian.Uint16(v.data[2:]))
	excCount := int(binary.LittleEndian.Uint16(v.data[4:]))
	mapWidth := int(v.data[6])
	if excCount == 0 && mapWidth == 1 {
		if int(refID) >= refDictCount || vccCrossFDHdrBytes+int(refID) >= len(v.data) {
			return 0, false
		}
		bID := int(v.data[vccCrossFDHdrBytes+int(refID)])
		if bID >= v.dictCount {
			return 0, false
		}
		return bID, true
	}
	mapLen := refDictCount * mapWidth
	stride := 2 + mapWidth
	if excCount != 0 {
		excData := v.data[vccCrossFDHdrBytes+mapLen:]
		lo, hi := 0, excCount
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			r := int(binary.LittleEndian.Uint16(excData[mid*stride:]))
			if r < ordinal {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < excCount && int(binary.LittleEndian.Uint16(excData[lo*stride:])) == ordinal {
			var bID int
			if mapWidth == 1 {
				bID = int(excData[lo*stride+2])
			} else {
				bID = int(binary.LittleEndian.Uint16(excData[lo*stride+2:]))
			}
			if bID >= v.dictCount {
				return 0, false
			}
			return bID, true
		}
	}
	if int(refID) >= refDictCount {
		return 0, false
	}
	mapData := v.data[vccCrossFDHdrBytes : vccCrossFDHdrBytes+mapLen]
	var bID int
	if mapWidth == 1 {
		bID = int(mapData[refID])
	} else {
		bID = int(binary.LittleEndian.Uint16(mapData[int(refID)*2:]))
	}
	if bID >= v.dictCount {
		return 0, false
	}
	return bID, true
}

func (v compactStreamView) appendCrossFDAt(dst []byte, ordinal int, refID uint32) ([]byte, bool) {
	bID, ok := v.crossFDIDAt(ordinal, refID)
	if !ok {
		return dst, false
	}
	entry, ok := v.dictionaryEntry(bID)
	if !ok {
		return dst, false
	}
	return append(dst, entry...), true
}

// appendValueOrdinalVCC1 renders a shape containing compactStreamCrossDelta or
// compactStreamCrossFD streams using O(1) stack-cached reference values/IDs.
func (v *CompactPrimaryStripeView) appendValueOrdinalVCC1(
	dst []byte,
	entry compactPrimaryShapeView,
	row, ordinal int,
) ([]byte, bool) {
	holes := entry.template.holes
	if len(entry.template.ends) < (holes+1)*4 {
		return dst, false
	}
	start := len(dst)
	var refInt [vccMaxRefHoles]int64
	var refDict [vccMaxRefHoles]uint32
	var refIntMask uint16
	var refDictMask uint16

	static := entry.template.static
	ends := entry.template.ends
	streamRaw := entry.streamRaw
	previous := uint32(0)
	for hole := range holes {
		end := binary.LittleEndian.Uint32(ends[hole*4:])
		dst = append(dst, static[previous:end]...)
		previous = end
		if len(streamRaw) < compactStreamHeader {
			return dst[:start], false
		}
		kind := streamRaw[0]
		width := streamRaw[1]
		dictCount := int(binary.LittleEndian.Uint16(streamRaw[2:]))
		count := int(binary.LittleEndian.Uint32(streamRaw[4:]))
		dictBytes := int(binary.LittleEndian.Uint16(streamRaw[8:]))
		dataBytes := int(binary.LittleEndian.Uint16(streamRaw[10:]))
		dirBytes := 2 * dictCount
		total64 := uint64(compactStreamHeader) + uint64(dirBytes) +
			uint64(dictBytes) + uint64(dataBytes)
		if total64 > uint64(len(streamRaw)) {
			return dst[:start], false
		}
		total := int(total64)
		dataOff := compactStreamHeader + dirBytes + dictBytes
		data := streamRaw[dataOff:total]
		switch kind {
		case compactStreamDictionary:
			if ordinal < 0 || ordinal >= count {
				return dst[:start], false
			}
			var id uint32
			if width == 0 {
				id = 0
			} else {
				bit := ordinal * int(width)
				byteIdx := bit >> 3
				shift := bit & 7
				if width <= 8 && byteIdx < len(data) && shift+int(width) <= 8 {
					id = uint32((data[byteIdx] >> shift) & ((1 << width) - 1))
				} else {
					id = uint32(compactReadBits(data, bit, int(width)))
				}
			}
			if hole < vccMaxRefHoles {
				refDict[hole] = id
				refDictMask |= 1 << uint(hole)
			}
			if dictCount == 1 && width == 0 {
				dst = append(dst, streamRaw[compactStreamHeader+dirBytes:dataOff]...)
			} else {
				dictDir := streamRaw[compactStreamHeader : compactStreamHeader+dirBytes]
				dictData := streamRaw[compactStreamHeader+dirBytes : dataOff]
				if int(id) >= dictCount {
					return dst[:start], false
				}
				es := uint32(0)
				if id != 0 {
					es = uint32(binary.LittleEndian.Uint16(dictDir[(id-1)*2:]))
				}
				ee := uint32(binary.LittleEndian.Uint16(dictDir[id*2:]))
				if ee < es || uint64(ee) > uint64(len(dictData)) {
					return dst[:start], false
				}
				dst = append(dst, dictData[es:ee]...)
			}
		case compactStreamCrossFD:
			if len(data) < vccCrossFDHdrBytes || ordinal < 0 || ordinal >= count {
				return dst[:start], false
			}
			refHole := int(binary.LittleEndian.Uint16(data[0:]))
			if refHole >= hole || refHole >= vccMaxRefHoles || refDictMask&(1<<uint(refHole)) == 0 {
				return dst[:start], false
			}
			stream := compactStreamView{
				kind: kind, width: width, count: count, dictCount: dictCount,
				dictDir:  streamRaw[compactStreamHeader : compactStreamHeader+dirBytes],
				dictData: streamRaw[compactStreamHeader+dirBytes : dataOff],
				data:     data, encoded: total, dict: v.dict,
			}
			var ok bool
			dst, ok = stream.appendCrossFDAt(dst, ordinal, refDict[refHole])
			if !ok {
				return dst[:start], false
			}
		case compactStreamCrossDelta:
			if len(data) < vccCrossDeltaHdrBytes || ordinal < 0 || ordinal >= count {
				return dst[:start], false
			}
			refHole := int(binary.LittleEndian.Uint16(data[0:]))
			if refHole >= hole || refHole >= vccMaxRefHoles || refIntMask&(1<<uint(refHole)) == 0 {
				return dst[:start], false
			}
			stream := compactStreamView{
				kind: kind, width: width, count: count, dictCount: dictCount,
				data: data, encoded: total, dict: v.dict,
			}
			var ok bool
			dst, ok = stream.appendCrossDeltaAt(dst, ordinal, refInt[refHole])
			if !ok {
				return dst[:start], false
			}
		case compactStreamFOR:
			if ordinal < 0 || ordinal >= count || len(data) < 8 {
				return dst[:start], false
			}
			base := int64(binary.LittleEndian.Uint64(data))
			var off uint64
			if width != 0 {
				bit := ordinal * int(width)
				byteIdx := bit >> 3
				shift := bit & 7
				if width <= 8 && 8+byteIdx < len(data) && shift+int(width) <= 8 {
					off = uint64((data[8+byteIdx] >> uint(shift)) & ((1 << width) - 1))
				} else {
					off = compactReadBits(data[8:], bit, int(width))
				}
			}
			val := base + int64(off)
			if hole < vccMaxRefHoles {
				refInt[hole] = val
				refIntMask |= 1 << uint(hole)
			}
			dst = vccAppendCanonicalInt(dst, val)
		case compactStreamDate:
			if ordinal < 0 || ordinal >= count || len(data) < 4 {
				return dst[:start], false
			}
			base := int32(binary.LittleEndian.Uint32(data))
			val := int64(base + int32(compactReadBits(data[4:], ordinal*int(width), int(width))))
			if hole < vccMaxRefHoles {
				refInt[hole] = val
				refIntMask |= 1 << uint(hole)
			}
			dst = appendCompactDate(dst, int32(val))
		case compactStreamDeltaPack:
			if ordinal < 0 || ordinal >= count {
				return dst[:start], false
			}
			block := ordinal / compactStreamRestart
			if block*4+4 > len(data) {
				return dst[:start], false
			}
			cursor := int(binary.LittleEndian.Uint32(data[block*4:]))
			if len(data)-cursor < 9 {
				return dst[:start], false
			}
			val := int64(binary.LittleEndian.Uint64(data[cursor:]))
			bw := int(data[cursor+8])
			if steps := ordinal - block*compactStreamRestart; steps > 0 && bw > 0 {
				val = decodePackedDeltaSteps(val, data[cursor+9:], bw, steps)
			}
			if hole < vccMaxRefHoles {
				refInt[hole] = val
				refIntMask |= 1 << uint(hole)
			}
			dst = vccAppendCanonicalInt(dst, val)
		case compactStreamDelta:
			stream := compactStreamView{
				kind: kind, width: width, count: count, dictCount: dictCount,
				data: data, encoded: total, dict: v.dict,
			}
			val, decOK := stream.restartInteger(ordinal, 0)
			if !decOK {
				return dst[:start], false
			}
			if hole < vccMaxRefHoles {
				refInt[hole] = val
				refIntMask |= 1 << uint(hole)
			}
			dst = vccAppendCanonicalInt(dst, val)
		default:
			stream := compactStreamView{
				kind: kind, width: width, count: count, dictCount: dictCount,
				dictDir:  streamRaw[compactStreamHeader : compactStreamHeader+dirBytes],
				dictData: streamRaw[compactStreamHeader+dirBytes : dataOff],
				data:     data, encoded: total, dict: v.dict,
			}
			var ok bool
			dst, ok = stream.appendValue(dst, stream.shapeCoordinate(row, ordinal))
			if !ok {
				return dst[:start], false
			}
		}
		streamRaw = streamRaw[total:]
	}
	return append(dst, static[previous:]...), true
}

func (v *CompactPrimaryStripeView) valueLengthVCC1(
	entry compactPrimaryShapeView,
	row, ordinal int,
) (int, bool) {
	holes := entry.template.holes
	ends := entry.template.ends
	static := entry.template.static
	if len(ends) < (holes+1)*4 {
		return 0, false
	}
	var refInt [vccMaxRefHoles]int64
	var refDict [vccMaxRefHoles]uint32
	var refIntMask uint16
	var refDictMask uint16

	length := 0
	previous := uint32(0)
	streamRaw := entry.streamRaw
	for hole := range holes {
		end := binary.LittleEndian.Uint32(ends[hole*4:])
		if end < previous || uint64(end) > uint64(len(static)) {
			return 0, false
		}
		part := int(end - previous)
		if length > int(^uint(0)>>1)-part {
			return 0, false
		}
		length += part
		previous = end

		stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
		if !admitted {
			return 0, false
		}
		switch stream.kind {
		case compactStreamFOR, compactStreamDelta, compactStreamDeltaPack, compactStreamDate:
			val, decOK := stream.vccIntAt(ordinal)
			if !decOK {
				return 0, false
			}
			if hole < vccMaxRefHoles {
				refInt[hole] = val
				refIntMask |= 1 << uint(hole)
			}
			if stream.kind == compactStreamDate {
				part = 12
			} else {
				part = vccCanonicalIntLen(val)
			}
		case compactStreamDictionary:
			id, decOK := stream.vccDictIDAt(ordinal)
			if !decOK {
				return 0, false
			}
			if hole < vccMaxRefHoles {
				refDict[hole] = id
				refDictMask |= 1 << uint(hole)
			}
			val, entryOK := stream.dictionaryEntry(int(id))
			if !entryOK {
				return 0, false
			}
			part = len(val)
		case compactStreamCrossDelta:
			if len(stream.data) < vccCrossDeltaHdrBytes {
				return 0, false
			}
			refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
			if refHole >= hole || refHole >= vccMaxRefHoles || refIntMask&(1<<uint(refHole)) == 0 {
				return 0, false
			}
			val, isDate, decOK := stream.decodeCrossDeltaAt(ordinal, refInt[refHole])
			if !decOK {
				return 0, false
			}
			if isDate {
				part = 12
			} else {
				part = vccCanonicalIntLen(val)
			}
		case compactStreamCrossFD:
			if len(stream.data) < vccCrossFDHdrBytes {
				return 0, false
			}
			refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
			if refHole >= hole || refHole >= vccMaxRefHoles || refDictMask&(1<<uint(refHole)) == 0 {
				return 0, false
			}
			bID, decOK := stream.crossFDIDAt(ordinal, refDict[refHole])
			if !decOK {
				return 0, false
			}
			val, entryOK := stream.dictionaryEntry(bID)
			if !entryOK {
				return 0, false
			}
			part = len(val)
		default:
			var ok bool
			part, _, ok = compactProjectionValueLen(stream, stream.shapeCoordinate(row, ordinal))
			if !ok {
				return 0, false
			}
		}
		if length > int(^uint(0)>>1)-part {
			return 0, false
		}
		length += part
		streamRaw = streamRaw[stream.encoded:]
	}
	last := binary.LittleEndian.Uint32(ends[holes*4:])
	if last < previous || uint64(last) > uint64(len(static)) {
		return 0, false
	}
	part := int(last - previous)
	if length > int(^uint(0)>>1)-part {
		return 0, false
	}
	return length + part, true
}

// appendStreamHoleVCC1 decodes one hole stream while maintaining the stack-local
// reference caches for any subsequent compactStreamCrossDelta or compactStreamCrossFD
// hole in the same shape.
func appendStreamHoleVCC1(
	dst []byte,
	stream compactStreamView,
	hole, coord int,
	hasVCC1 bool,
	refInt *[vccMaxRefHoles]int64,
	refDict *[vccMaxRefHoles]uint32,
	refIntMask, refDictMask *uint16,
) ([]byte, bool) {
	switch stream.kind {
	case compactStreamFOR, compactStreamDelta, compactStreamDeltaPack, compactStreamDate:
		if hasVCC1 && hole < vccMaxRefHoles {
			val, ok := stream.vccIntAt(coord)
			if !ok {
				return dst, false
			}
			refInt[hole] = val
			*refIntMask |= 1 << uint(hole)
			if stream.kind == compactStreamDate {
				return appendCompactDate(dst, int32(val)), true
			}
			return AppendCanonicalInt(dst, val), true
		}
		return stream.appendValue(dst, coord)
	case compactStreamDictionary:
		if stream.dictCount == 1 && stream.width == 0 {
			if hasVCC1 && hole < vccMaxRefHoles {
				refDict[hole] = 0
				*refDictMask |= 1 << uint(hole)
			}
			return append(dst, stream.dictData...), true
		}
		if hasVCC1 && hole < vccMaxRefHoles {
			id, ok := stream.vccDictIDAt(coord)
			if !ok {
				return dst, false
			}
			refDict[hole] = id
			*refDictMask |= 1 << uint(hole)
			val, entryOK := stream.dictionaryEntry(int(id))
			if !entryOK {
				return dst, false
			}
			return append(dst, val...), true
		}
		return stream.appendValue(dst, coord)
	case compactStreamCrossDelta:
		if !hasVCC1 || len(stream.data) < vccCrossDeltaHdrBytes {
			return dst, false
		}
		refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
		if refHole >= hole || refHole >= vccMaxRefHoles || *refIntMask&(1<<uint(refHole)) == 0 {
			return dst, false
		}
		return stream.appendCrossDeltaAt(dst, coord, refInt[refHole])
	case compactStreamCrossFD:
		if !hasVCC1 || len(stream.data) < vccCrossFDHdrBytes {
			return dst, false
		}
		refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
		if refHole >= hole || refHole >= vccMaxRefHoles || *refDictMask&(1<<uint(refHole)) == 0 {
			return dst, false
		}
		return stream.appendCrossFDAt(dst, coord, refDict[refHole])
	default:
		return stream.appendValue(dst, coord)
	}
}

// appendStreamHoleWithOldRefs decodes row from oldStream using pre-opened
// oldRefs for any CrossDelta/CrossFD reference.
func appendStreamHoleWithOldRefs(
	dst []byte,
	oldStream compactStreamView,
	hole, coord int,
	oldRefs *[vccMaxRefHoles]compactStreamView,
) ([]byte, bool) {
	switch oldStream.kind {
	case compactStreamCrossDelta:
		if len(oldStream.data) < vccCrossDeltaHdrBytes {
			return dst, false
		}
		refHole := int(binary.LittleEndian.Uint16(oldStream.data[0:]))
		if refHole >= hole || refHole >= vccMaxRefHoles {
			return dst, false
		}
		refVal, ok := oldRefs[refHole].vccIntAt(coord)
		if !ok {
			return dst, false
		}
		return oldStream.appendCrossDeltaAt(dst, coord, refVal)
	case compactStreamCrossFD:
		if len(oldStream.data) < vccCrossFDHdrBytes {
			return dst, false
		}
		refHole := int(binary.LittleEndian.Uint16(oldStream.data[0:]))
		if refHole >= hole || refHole >= vccMaxRefHoles {
			return dst, false
		}
		refID, ok := oldRefs[refHole].vccDictIDAt(coord)
		if !ok {
			return dst, false
		}
		return oldStream.appendCrossFDAt(dst, coord, refID)
	default:
		return oldStream.appendValue(dst, coord)
	}
}
