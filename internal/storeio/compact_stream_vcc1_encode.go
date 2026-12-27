package storeio

import (
	"encoding/binary"
	"math/bits"
	"slices"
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
