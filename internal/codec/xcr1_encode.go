package codec

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// EncodeXCR1Into encodes cols (all sharing the same row count) into an XCR1
// frame appended to dst[:0]. When sc is non-nil and warmed, encoding performs
// zero heap allocations.
func EncodeXCR1Into(dst []byte, cols []XCR1Column, sc *XCR1Scratch) ([]byte, error) {
	if len(cols) == 0 || len(cols) > xcrMaxCols {
		return dst, ErrXCR1Input
	}
	rows := colRowCount(cols[0])
	if rows < 0 || uint64(rows) > math.MaxUint32 {
		return dst, ErrXCR1Input
	}
	nullBytes := (rows + 7) >> 3
	for i := range cols {
		c := &cols[i]
		if c.Kind != XCR1Bytes && c.Kind != XCR1Int64 {
			return dst, ErrXCR1Input
		}
		if colRowCount(*c) != rows {
			return dst, ErrXCR1Input
		}
		if len(c.Nulls) != 0 && len(c.Nulls) != nullBytes {
			return dst, ErrXCR1Input
		}
	}
	if sc == nil {
		sc = &XCR1Scratch{}
	}
	sc.ensureCols(len(cols))

	out := growBytes(dst[:0], xcrHeaderLen)
	bodyStart := len(out)

	for ci := range cols {
		out = encodeOneXCR1Col(out, ci, rows, &cols[ci], sc)
	}

	bodyLen := len(out) - bodyStart
	if uint64(bodyLen) > math.MaxUint32 {
		return dst, ErrXCR1Input
	}

	copy(out[0:4], XCR1Magic)
	out[4] = XCR1Version
	out[5] = 0
	binary.LittleEndian.PutUint32(out[6:10], uint32(rows))
	binary.LittleEndian.PutUint16(out[10:12], uint16(len(cols)))
	binary.LittleEndian.PutUint32(out[12:16], uint32(bodyLen))
	binary.LittleEndian.PutUint32(out[16:20], crc32.Checksum(out[0:16], xcrCRCTable))

	bodyCRC := crc32.Checksum(out[bodyStart:], xcrCRCTable)
	out = binary.LittleEndian.AppendUint32(out, bodyCRC)
	return out, nil
}

func colRowCount(c XCR1Column) int {
	if c.Kind == XCR1Bytes {
		return len(c.Bytes)
	}
	return len(c.Ints)
}

func encodeOneXCR1Col(out []byte, ci, rows int, col *XCR1Column, sc *XCR1Scratch) []byte {
	hasNulls := hasAnyNull(col.Nulls)
	flags := uint8(0)
	var nullsEnc []byte
	if hasNulls {
		flags |= xcrFlagHasNulls
		stream, _ := sc.smallerStream(col.Nulls)
		sc.nullBuf = append(sc.nullBuf[:0], stream...)
		nullsEnc = sc.nullBuf
		sc.colNulls[ci] = col.Nulls
	}

	var bestMode XCR1Mode
	bestParent := xcrNoParent
	sc.bestBuf = sc.bestBuf[:0]

	if col.Kind == XCR1Bytes {
		bestMode, bestParent = encodeBestXCR1Bytes(ci, rows, col.Bytes, col.Nulls, sc)
	} else {
		bestMode, bestParent = encodeBestXCR1Int64(ci, rows, col.Ints, col.Nulls, sc)
	}

	// Column header:
	//   [0]      kind (1B)
	//   [1]      mode (1B)
	//   [2]      flags (1B)
	//   [3..4]   parentCol (uint16 LE)
	//   [5..8]   payloadLen (uint32 LE)
	//   if hasNulls: [u32 nullsEncLen][nullsEnc]
	//   [payload]
	out = append(out, byte(col.Kind), byte(bestMode), flags)
	out = binary.LittleEndian.AppendUint16(out, bestParent)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(sc.bestBuf)))
	if hasNulls {
		out = appendXCR1Block(out, nullsEnc)
	}
	return append(out, sc.bestBuf...)
}

func hasAnyNull(nulls []byte) bool {
	for _, b := range nulls {
		if b != 0 {
			return true
		}
	}
	return false
}

func replaceBest(bestMode *XCR1Mode, bestParent *uint16, bestBuf *[]byte, mode XCR1Mode, parent uint16, cand []byte) {
	if len(*bestBuf) == 0 || len(cand) < len(*bestBuf) {
		*bestMode = mode
		*bestParent = parent
		*bestBuf = append((*bestBuf)[:0], cand...)
	}
}

// smallerStream returns the raw input unless rANS strictly improves its size.
// A compressed result aliases trialBuf and must be consumed before the next trial.
func (sc *XCR1Scratch) smallerStream(raw []byte) ([]byte, byte) {
	comp, _, err := storeio.EncodeRANSInto(sc.trialBuf[:0], raw, &sc.rans)
	if err != nil {
		return raw, 0
	}
	sc.trialBuf = comp
	if len(comp) >= len(raw) {
		return raw, 0
	}
	return comp, xcrStreamRANS
}

func appendXCR1Block(dst, data []byte) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(data)))
	return append(dst, data...)
}

// Both column kinds use the same dictionary and code framing. The dictionary
// prefix is also the prefix of every categorical dependency candidate.
func (sc *XCR1Scratch) tryDictionary(ci, rows int, nulls []byte, bestMode *XCR1Mode, bestParent *uint16) {
	card, codes := sc.colCards[ci], sc.colCodes[ci]
	dict, flag := sc.smallerStream(sc.modalRawBuf)
	sc.dictBuf = binary.LittleEndian.AppendUint32(sc.dictBuf[:0], card)
	sc.dictBuf = appendXCR1Block(append(sc.dictBuf, flag), dict)

	wb := codeWidthBytes(card)
	sc.codeBuf = packU32Width(sc.codeBuf, codes, wb)
	packed, flag := sc.smallerStream(sc.codeBuf)
	sc.resBuf = append(sc.resBuf[:0], sc.dictBuf...)
	sc.resBuf = appendXCR1Block(append(sc.resBuf, flag, byte(wb)), packed)
	replaceBest(bestMode, bestParent, &sc.bestBuf, XCR1ModeDict, xcrNoParent, sc.resBuf)
	tryBestFDCat(ci, rows, card, codes, nulls, bestMode, bestParent, sc)
}

func encodeBestXCR1Bytes(ci, rows int, vals [][]byte, nulls []byte, sc *XCR1Scratch) (XCR1Mode, uint16) {
	// 1. Build Raw candidate (with fixed-length fast path -> ~1.00x on SHA256).
	allSameLen := true
	firstLen := 0
	if rows > 0 {
		firstLen = len(vals[0])
	}
	for i := range rows {
		if len(vals[i]) != firstLen {
			allSameLen = false
			break
		}
	}
	sc.rawBuf = sc.rawBuf[:0]
	if allSameLen {
		sc.rawBuf = append(sc.rawBuf, xcrRawFixedLen)
		sc.rawBuf = binary.LittleEndian.AppendUint32(sc.rawBuf, uint32(firstLen))
	} else {
		sc.rawBuf = append(sc.rawBuf, 0)
		for i := range rows {
			sc.rawBuf = binary.LittleEndian.AppendUint32(sc.rawBuf, uint32(len(vals[i])))
		}
	}
	for _, v := range vals {
		sc.rawBuf = append(sc.rawBuf, v...)
	}
	bestMode := XCR1ModeRaw
	bestParent := xcrNoParent
	sc.bestBuf = append(sc.bestBuf[:0], sc.rawBuf...)

	// 2. Direct VRA1 over raw payload.
	if comp, _, err := storeio.EncodeRANSInto(sc.trialBuf[:0], sc.rawBuf, &sc.rans); err == nil {
		sc.trialBuf = comp
		replaceBest(&bestMode, &bestParent, &sc.bestBuf, XCR1ModeRANS, xcrNoParent, sc.trialBuf)
	}

	// 3. Dictionary build via pointer-free bytemap.Table[uint32].
	if rows > 0 && buildBytesDict(ci, rows, vals, nulls, sc) {
		card := sc.colCards[ci]
		sc.modalRawBuf = sc.modalRawBuf[:0]
		for d := range int(card) {
			sc.modalRawBuf = appendXCR1Block(sc.modalRawBuf, sc.dictSlab.Get(d))
		}
		sc.tryDictionary(ci, rows, nulls, &bestMode, &bestParent)
	}
	if bestMode != XCR1ModeDict && bestMode != XCR1ModeFDCat {
		sc.colDictOK[ci] = false
	}
	return bestMode, bestParent
}

func buildBytesDict(ci, rows int, vals [][]byte, nulls []byte, sc *XCR1Scratch) bool {
	sc.byteDict.Reset()
	sc.dictSlab.Reset()
	codes := growUint32(sc.colCodes[ci], rows)
	for i := range rows {
		if isNullAt(nulls, i) {
			codes[i] = 0
			continue
		}
		b := vals[i]
		nextID := uint32(sc.dictSlab.Len())
		if nextID < xcrMaxDictCard {
			id, inserted := sc.byteDict.GetOrPut(b, nextID)
			if inserted {
				sc.dictSlab.Append(b)
			}
			codes[i] = id
			continue
		}
		if id, ok := sc.byteDict.Get(b); ok {
			codes[i] = id
			continue
		}
		sc.colCodes[ci] = codes[:0]
		sc.colDictOK[ci] = false
		return false
	}
	if sc.dictSlab.Len() == 0 {
		sc.dictSlab.Append(nil)
	}
	sc.colCodes[ci] = codes
	sc.colCards[ci] = uint32(sc.dictSlab.Len())
	sc.colDictOK[ci] = true
	return true
}

func encodeBestXCR1Int64(ci, rows int, vals []int64, nulls []byte, sc *XCR1Scratch) (XCR1Mode, uint16) {
	// 1. Raw int64 LE.
	sc.rawBuf = growBytes(sc.rawBuf[:0], rows*8)
	for i, v := range vals {
		binary.LittleEndian.PutUint64(sc.rawBuf[i*8:], uint64(v))
	}
	bestMode := XCR1ModeRaw
	bestParent := xcrNoParent
	sc.bestBuf = append(sc.bestBuf[:0], sc.rawBuf...)

	// 2. Direct VRA1.
	if comp, _, err := storeio.EncodeRANSInto(sc.trialBuf[:0], sc.rawBuf, &sc.rans); err == nil {
		sc.trialBuf = comp
		replaceBest(&bestMode, &bestParent, &sc.bestBuf, XCR1ModeRANS, xcrNoParent, sc.trialBuf)
	}

	// 3. FOR (min-base + 0/1/2/4/8 byte width, raw vs VRA1).
	var forMinV, forMaxV int64
	if rows > 0 {
		minV, maxV := vals[0], vals[0]
		for _, v := range vals[1:] {
			if v < minV {
				minV = v
			}
			if v > maxV {
				maxV = v
			}
		}
		forMinV, forMaxV = minV, maxV
		span := uint64(maxV) - uint64(minV)
		wb := uintWidthBytes(span)
		sc.resBuf = sc.resBuf[:0]
		sc.resBuf = binary.LittleEndian.AppendUint64(sc.resBuf, uint64(minV))
		sc.resBuf = append(sc.resBuf, byte(wb))
		if wb > 0 {
			sc.codeBuf = growBytes(sc.codeBuf[:0], rows*wb)
			putUintDeltas(sc.codeBuf, vals, minV, wb)
			data, flag := sc.codeBuf, byte(0)
			if len(data) > 32 {
				data, flag = sc.smallerStream(data)
			}
			sc.resBuf = appendXCR1Block(append(sc.resBuf, flag), data)
		}
		replaceBest(&bestMode, &bestParent, &sc.bestBuf, XCR1ModeFOR, xcrNoParent, sc.resBuf)
	}

	// 4. Dictionary + FD Quotient (categorical) when NDV <= xcrMaxDictCard.
	if rows > 0 && buildInt64Dict(ci, rows, vals, nulls, sc) {
		card := sc.colCards[ci]
		sc.modalRawBuf = growBytes(sc.modalRawBuf[:0], int(card)*8)
		for d := range int(card) {
			binary.LittleEndian.PutUint64(sc.modalRawBuf[d*8:], uint64(sc.intVals[d]))
		}
		sc.tryDictionary(ci, rows, nulls, &bestMode, &bestParent)
	}

	// 5. Numeric Near-FD Residual: Y - modal_Y[X] + VRA1(ZigZag).
	// Runs independently of child dictionary cardinality using Boyer-Moore
	// majority voting per parent code so noisy numeric FDs (>4096 distinct
	// values, e.g. sku -> modal_price +/- jitter) still compress directly.
	if rows > 0 {
		tryBestFDIntResidual(ci, rows, vals, nulls, &bestMode, &bestParent, sc)
	}
	// Publish parent codes only when the winning mode reconstructs them on decode.
	switch bestMode {
	case XCR1ModeDict, XCR1ModeFDCat:
		// colCodes/colCards already populated by buildInt64Dict.
	case XCR1ModeFOR:
		sc.setFORCodes(ci, vals, forMinV, uint64(forMaxV)-uint64(forMinV))
	default:
		sc.colDictOK[ci] = false
	}
	return bestMode, bestParent
}

// setFORCodes makes small FOR deltas available as parent codes to later columns.
func (sc *XCR1Scratch) setFORCodes(ci int, vals []int64, minV int64, span uint64) {
	if len(vals) == 0 || span >= xcrMaxDictCard {
		sc.colDictOK[ci] = false
		return
	}
	codes := growUint32(sc.colCodes[ci], len(vals))
	for i, v := range vals {
		codes[i] = uint32(uint64(v) - uint64(minV))
	}
	sc.colCodes[ci] = codes
	sc.colCards[ci] = uint32(span + 1)
	sc.colDictOK[ci] = true
}

func uintWidthBytes(span uint64) int {
	switch {
	case span == 0:
		return 0
	case span <= 0xFF:
		return 1
	case span <= 0xFFFF:
		return 2
	case span <= 0xFFFFFFFF:
		return 4
	default:
		return 8
	}
}

func putUintDeltas(dst []byte, vals []int64, minV int64, wb int) {
	switch wb {
	case 1:
		for i, v := range vals {
			dst[i] = byte(uint64(v) - uint64(minV))
		}
	case 2:
		for i, v := range vals {
			binary.LittleEndian.PutUint16(dst[i*2:], uint16(uint64(v)-uint64(minV)))
		}
	case 4:
		for i, v := range vals {
			binary.LittleEndian.PutUint32(dst[i*4:], uint32(uint64(v)-uint64(minV)))
		}
	default:
		for i, v := range vals {
			binary.LittleEndian.PutUint64(dst[i*8:], uint64(v)-uint64(minV))
		}
	}
}

func buildInt64Dict(ci, rows int, vals []int64, nulls []byte, sc *XCR1Scratch) bool {
	sc.intDict.reset(min(rows, xcrMaxDictCard))
	sc.intVals = sc.intVals[:0]
	codes := growUint32(sc.colCodes[ci], rows)
	for i := range rows {
		if isNullAt(nulls, i) {
			codes[i] = 0
			continue
		}
		v := vals[i]
		next := uint32(len(sc.intVals))
		id, inserted := sc.intDict.getOrInsert(v, next)
		if inserted {
			if next >= xcrMaxDictCard {
				sc.colCodes[ci] = codes[:0]
				sc.colDictOK[ci] = false
				return false
			}
			sc.intVals = append(sc.intVals, v)
		}
		codes[i] = id
	}
	if len(sc.intVals) == 0 {
		sc.intVals = append(sc.intVals, 0)
	}
	sc.colCodes[ci] = codes
	sc.colCards[ci] = uint32(len(sc.intVals))
	sc.colDictOK[ci] = true
	return true
}

// tryBestFDCat evaluates up to xcrMaxFDParents earlier dictionary-coded columns
// and encodes the child column as modal_Y[parentCode] + sparse exception bitmap
// + exception codes whenever strictly smaller than the current best candidate.
func tryBestFDCat(ci, rows int, cardY uint32, yCodes []uint32, yNulls []byte, bestMode *XCR1Mode, bestParent *uint16, sc *XCR1Scratch) {
	tried := 0
	wb := codeWidthBytes(cardY)
	bmBytes := (rows + 7) >> 3
	for p := ci - 1; p >= 0 && tried < xcrMaxFDParents; p-- {
		if !sc.colDictOK[p] {
			continue
		}
		cardX := sc.colCards[p]
		if cardX <= 1 || cardX > xcrMaxDictCard {
			continue
		}
		tried++
		xCodes := sc.colCodes[p]
		xNulls := sc.colNulls[p]

		// Fast strided Boyer-Moore sample pre-screen (no hash table) to reject
		// uncorrelated parents before probing the pair counts.
		sc.modalCodes = growUint32(sc.modalCodes, int(cardX))
		sc.modalCounts = growUint32(sc.modalCounts, int(cardX))
		if cardY > 1 && rows >= 1024 {
			step := (rows / 512) | 1
			clear(sc.modalCodes)
			clear(sc.modalCounts)
			sampN := 0
			for i := 0; i < rows; i += step {
				if isNullAt(yNulls, i) || isNullAt(xNulls, i) {
					continue
				}
				x := xCodes[i]
				y := yCodes[i]
				if sc.modalCounts[x] == 0 {
					sc.modalCodes[x] = y
					sc.modalCounts[x] = 1
				} else if sc.modalCodes[x] == y {
					sc.modalCounts[x]++
				} else {
					sc.modalCounts[x]--
				}
				sampN++
			}
			if sampN >= 64 {
				hits := 0
				for i := 0; i < rows; i += step {
					if isNullAt(yNulls, i) {
						continue
					}
					if yCodes[i] == sc.modalCodes[xCodes[i]] {
						hits++
					}
				}
				// Require >=20% sample hit rate (full gate requires >=60%).
				if hits*5 < sampN {
					continue
				}
			}
		}

		// Find modal Y code for each X code by counting each (X, Y) pair.
		clear(sc.modalCodes)
		clear(sc.modalCounts)
		if cardY > 1 {
			sc.pairMap.reset(max(32, int(cardX)*2))
			for i := range rows {
				if isNullAt(yNulls, i) || isNullAt(xNulls, i) {
					continue
				}
				x := xCodes[i]
				y := yCodes[i]
				cnt := sc.pairMap.incPair(x, y)
				if cnt > sc.modalCounts[x] {
					sc.modalCounts[x] = cnt
					sc.modalCodes[x] = y
				}
			}
		}

		// Quick match-rate gate before encoding streams.
		matches := 0
		for i := range rows {
			if isNullAt(yNulls, i) {
				matches++
				continue
			}
			if yCodes[i] == sc.modalCodes[xCodes[i]] {
				matches++
			}
		}
		if matches*10 < rows*6 {
			continue
		}

		// Build exception bitmap + dense exception codes (no row indices needed).
		sc.excBM = growBytes(sc.excBM[:0], bmBytes)
		clear(sc.excBM)
		sc.excRawBuf = sc.excRawBuf[:0]
		excCount := 0
		for i := range rows {
			if isNullAt(yNulls, i) {
				continue
			}
			y := yCodes[i]
			if y != sc.modalCodes[xCodes[i]] {
				sc.excBM[i>>3] |= 1 << uint(i&7)
				excCount++
				switch wb {
				case 1:
					sc.excRawBuf = append(sc.excRawBuf, byte(y))
				case 2:
					sc.excRawBuf = binary.LittleEndian.AppendUint16(sc.excRawBuf, uint16(y))
				default:
					sc.excRawBuf = binary.LittleEndian.AppendUint32(sc.excRawBuf, y)
				}
			}
		}

		// Append each stream before reusing trialBuf. The flags precede all
		// three length-prefixed streams and are filled in after the trials.
		sc.resBuf = append(sc.resBuf[:0], sc.dictBuf...)
		flagPos := len(sc.resBuf)
		sc.resBuf = append(sc.resBuf, 0, byte(wb))
		fdFlags := byte(0)
		sc.modalRawBuf = packU32Width(sc.modalRawBuf, sc.modalCodes[:cardX], wb)
		modal, compressed := sc.smallerStream(sc.modalRawBuf)
		if compressed != 0 {
			fdFlags |= xcrFDModalRANS
		}
		sc.resBuf = appendXCR1Block(sc.resBuf, modal)
		if excCount > 0 {
			fdFlags |= xcrFDHasExc
			sc.resBuf = binary.LittleEndian.AppendUint32(sc.resBuf, uint32(excCount))
			bitmap, compressed := sc.smallerStream(sc.excBM)
			if compressed != 0 {
				fdFlags |= xcrFDExcBMRANS
			}
			sc.resBuf = appendXCR1Block(sc.resBuf, bitmap)
			exceptions, compressed := sc.smallerStream(sc.excRawBuf)
			if compressed != 0 {
				fdFlags |= xcrFDExcVRA1
			}
			sc.resBuf = appendXCR1Block(sc.resBuf, exceptions)
		}
		sc.resBuf[flagPos] = fdFlags
		replaceBest(bestMode, bestParent, &sc.bestBuf, XCR1ModeFDCat, uint16(p), sc.resBuf)
	}
}

// voteModalInts chooses a Boyer-Moore candidate for each parent code.
// Use the same predictions for the size estimate and the final residuals.
func (sc *XCR1Scratch) voteModalInts(parent int, vals []int64, yNulls []byte) {
	cardX := sc.colCards[parent]
	xCodes := sc.colCodes[parent]
	xNulls := sc.colNulls[parent]
	sc.modalInts = growInt64(sc.modalInts, int(cardX))
	sc.modalCounts = growUint32(sc.modalCounts, int(cardX))
	clear(sc.modalInts)
	clear(sc.modalCounts)
	for i := range vals {
		if isNullAt(yNulls, i) || isNullAt(xNulls, i) {
			continue
		}
		x := xCodes[i]
		v := vals[i]
		if sc.modalCounts[x] == 0 {
			sc.modalInts[x] = v
			sc.modalCounts[x] = 1
		} else if sc.modalInts[x] == v {
			sc.modalCounts[x]++
		} else {
			sc.modalCounts[x]--
		}
	}
}

// tryBestFDIntResidual encodes int64 values as modal_Y[parentCode] + ZigZag
// varint residuals compressed via VRA1 (ideal for numeric near-FDs like
// sku -> modal_price +/- jitter). Uses O(cardX) Boyer-Moore majority voting so
// it works for arbitrary child cardinality without hash tables.
// Ranks candidate parents by total raw ZigZag-varint byte length and runs rANS
// only on the top 2 parents to avoid redundant entropy passes.
func tryBestFDIntResidual(ci, rows int, vals []int64, yNulls []byte, bestMode *XCR1Mode, bestParent *uint16, sc *XCR1Scratch) {
	type cand struct {
		parent   int
		estBytes uint64
	}
	var top [2]cand
	top[0].parent = -1
	top[1].parent = -1
	top[0].estBytes = math.MaxUint64
	top[1].estBytes = math.MaxUint64

	tried := 0
	for p := ci - 1; p >= 0 && tried < xcrMaxFDParents; p-- {
		if !sc.colDictOK[p] {
			continue
		}
		cardX := sc.colCards[p]
		if cardX <= 1 || cardX > xcrMaxDictCard {
			continue
		}
		tried++
		xCodes := sc.colCodes[p]

		sc.voteModalInts(p, vals, yNulls)

		// Score by exact ZigZag-varint byte length + modal table size.
		var est uint64 = uint64(cardX) * 8
		for i := range rows {
			if isNullAt(yNulls, i) {
				est++
				continue
			}
			zz := zigzagEncode64(vals[i] - sc.modalInts[xCodes[i]])
			if zz < 0x80 {
				est++
			} else {
				est += uint64((bits.Len64(zz) + 6) / 7)
			}
		}
		if est < top[0].estBytes {
			top[1] = top[0]
			top[0] = cand{parent: p, estBytes: est}
		} else if est < top[1].estBytes {
			top[1] = cand{parent: p, estBytes: est}
		}
	}

	for _, c := range top {
		if c.parent < 0 {
			continue
		}
		p := c.parent
		cardX := sc.colCards[p]
		xCodes := sc.colCodes[p]

		sc.voteModalInts(p, vals, yNulls)

		// Encode ZigZag varint residuals.
		sc.excRawBuf = sc.excRawBuf[:0]
		for i := range rows {
			if isNullAt(yNulls, i) {
				sc.excRawBuf = append(sc.excRawBuf, 0)
				continue
			}
			delta := vals[i] - sc.modalInts[xCodes[i]]
			sc.excRawBuf = binary.AppendUvarint(sc.excRawBuf, zigzagEncode64(delta))
		}
		rc, _, err := storeio.EncodeRANSInto(sc.trialBuf[:0], sc.excRawBuf, &sc.rans)
		if err != nil {
			continue
		}
		sc.trialBuf = rc

		// Serialize modal int64s (raw vs VRA1).
		sc.modalRawBuf = growBytes(sc.modalRawBuf[:0], int(cardX)*8)
		for x := range int(cardX) {
			binary.LittleEndian.PutUint64(sc.modalRawBuf[x*8:], uint64(sc.modalInts[x]))
		}
		modal, flag := sc.modalRawBuf, byte(0)
		// trialBuf holds the residuals until both streams are appended.
		if len(modal) > 32 {
			if mc, _, err := storeio.EncodeRANSInto(sc.codeBuf[:0], modal, &sc.rans); err == nil && len(mc) < len(modal) {
				sc.codeBuf = mc
				modal, flag = mc, xcrStreamRANS
			}
		}
		sc.resBuf = appendXCR1Block(append(sc.resBuf[:0], flag), modal)
		sc.resBuf = appendXCR1Block(sc.resBuf, sc.trialBuf)
		replaceBest(bestMode, bestParent, &sc.bestBuf, XCR1ModeFDIntResidual, uint16(p), sc.resBuf)
	}
}
