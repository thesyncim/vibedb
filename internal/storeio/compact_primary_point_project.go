package storeio

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

// CompactPointKind identifies the decoded scalar kind of a single projected
// field read directly from a compact primary leaf without rendering JSON.
type CompactPointKind uint8

const (
	CompactPointMissing CompactPointKind = iota
	CompactPointNull
	CompactPointBool
	CompactPointInt64
	CompactPointString
	CompactPointRaw
)

// CompactPointValue holds one projected scalar value. Text and Raw borrow from
// CompactPointScratch and remain valid until the next call reusing that scratch.
type CompactPointValue struct {
	Kind    CompactPointKind
	BoolVal bool
	IntVal  int64
	Text    []byte
	Raw     []byte
}

const maxCompactPointCols = 64
const maxPointCachedShapes = 4

// CompactPointScratch caches the parsed top-level field-to-hole mapping for the
// last single-shape compact leaf template and owns reusable decode buffers so
// repeated point projections execute with zero heap allocations.
type CompactPointScratch struct {
	// KeepRaw is that of MaskProjectScratch.
	KeepRaw bool

	lastStatic []byte
	lastEnds   []byte
	lastHoles  int
	lastValid  bool
	keyArena   []byte
	holeCount  int
	holeKeys   [maxCompactPointCols]struct {
		start, end uint32
	}
	// holeIsDirect marks holes that are direct top-level object values.
	// Any non-direct hole (nested object/array template containing holes)
	// declines projection cleanly for that field.
	holeIsDirect [maxCompactPointCols]bool
	// holeMap maps each top-level object member to either its hole index or a
	// fixed static JSON literal inside lastStatic.
	// Cached top-level field-to-hole mapping for repeated point queries.
	lastWhereKey  string
	lastWhereHole int
	lastProjCount int
	lastProjKeys  [maxCompactPointCols]string
	lastProjHoles [maxCompactPointCols]int
	lastMaxHole   int
	lastProjValid bool

	// Cached strictly-ascending alphabet lookup table (0xff = byte absent)
	// for compactStreamAlphabet keys.
	lastAlphaValid bool
	lastAlphaBytes [256]byte
	lastAlphaLen   int
	alphaCode      [256]uint8

	// Ephemeral pointer-free VKL1 restart-block locator (zero bytes on disk).
	vkl1 vkl1LeafModel

	rawBuf   []byte
	unqBuf   []byte
	valueBuf []byte
	needed   [maxCompactPointCols]uint8
	results  [maxCompactPointCols]CompactPointValue

	// Cached parsed shape templates for multi-shape non-union leaves and
	// single-shape leaves containing static literal object members.
	multiCache     [maxPointCachedShapes]maskShapeTemplate
	multiCacheNext int
}

// FindKeyPoint looks up key in the compact stripe, using zero-closure fast
// paths for ascending compactStreamAlphabet keys and compactStreamFront keys
// and delegating all other encodings to FindKey.
func (v *CompactPrimaryStripeView) FindKeyPoint(key []byte) (int, bool) {
	return v.FindKeyPointScratch(key, nil)
}

// FindKeyPointScratch is FindKeyPoint with optional caller-owned scratch for
// caching the alphabet code lookup table across repeated queries.
func (v *CompactPrimaryStripeView) FindKeyPointScratch(key []byte, sc *CompactPointScratch) (int, bool) {
	if v == nil || v.rows == 0 {
		return 0, false
	}
	switch v.key.kind {
	case compactStreamAlphabet:
		if rank, found, handled := v.findAlphabetKeyFast(key, sc); handled {
			return rank, found
		}
	case compactStreamFront:
		if rank, found := v.frontLowerBoundFast(key, sc); rank >= 0 {
			return rank, found
		}
	}
	return v.FindKey(key)
}

// frontLowerBoundFast is a zero-allocation, inline-first lower bound search
// for compactStreamFront keys that eliminates out-of-line uvarint, bytes.Compare,
// and compactCommonPrefix calls on common short keys and 1-byte suffixes.
func (v *CompactPrimaryStripeView) frontLowerBoundFast(key []byte, sc *CompactPointScratch) (int, bool) {
	data := v.key.data
	rows := v.rows
	numBlocks := (rows + compactStreamRestart - 1) / compactStreamRestart
	if numBlocks*4 > len(data) {
		return -1, false
	}
	keyLen := len(key)
	loBlock, hiBlock := 0, numBlocks
	if sc != nil && numBlocks >= vkl1MinBlocks {
		firstOff := binary.LittleEndian.Uint32(data[0:])
		lastOff := binary.LittleEndian.Uint32(data[(numBlocks-1)*4:])
		if !sc.vkl1.matches(len(data), rows, firstOff, lastOff, uint8(compactStreamFront)) {
			vkl1FitFront(&sc.vkl1, data, rows, numBlocks, firstOff, lastOff)
		}
		if sc.vkl1.state == vkl1StateActive {
			if pos, exact, ok := vkl1LocateFrontBlock(data, numBlocks, key, &sc.vkl1); ok {
				if exact {
					return pos, true
				}
				loBlock = pos
				hiBlock = pos
			}
		}
	}
	for loBlock < hiBlock {
		midBlock := int(uint(loBlock+hiBlock) >> 1)
		cursor := int(binary.LittleEndian.Uint32(data[midBlock*4:]))
		if cursor < 0 || cursor >= len(data) {
			return -1, false
		}
		var length int
		if b := data[cursor]; b < 0x80 {
			length = int(b)
			cursor++
		} else {
			l, n, ok := readCompactUvarint(data[cursor:])
			if !ok || l > uint64(len(data)-cursor-n) {
				return -1, false
			}
			length = int(l)
			cursor += n
		}
		if length > len(data)-cursor {
			return -1, false
		}
		head := data[cursor : cursor+length]
		cmpLen := length
		if keyLen < cmpLen {
			cmpLen = keyLen
		}
		cmp := 0
		i := 0
		for ; i+8 <= cmpLen; i += 8 {
			hw := binary.BigEndian.Uint64(head[i:])
			kw := binary.BigEndian.Uint64(key[i:])
			if hw != kw {
				if hw < kw {
					cmp = -1
				} else {
					cmp = 1
				}
				goto headCmpDone
			}
		}
		for ; i < cmpLen; i++ {
			if head[i] != key[i] {
				if head[i] < key[i] {
					cmp = -1
				} else {
					cmp = 1
				}
				break
			}
		}
	headCmpDone:
		if cmp == 0 {
			if length == keyLen {
				return midBlock * compactStreamRestart, true
			}
			if length < keyLen {
				cmp = -1
			} else {
				cmp = 1
			}
		}
		if cmp < 0 {
			loBlock = midBlock + 1
		} else {
			hiBlock = midBlock
		}
	}
	if loBlock == 0 {
		return 0, false
	}
	block := loBlock - 1
	rowStart := block * compactStreamRestart
	rowEnd := rowStart + compactStreamRestart
	if rowEnd > rows {
		rowEnd = rows
	}
	if rowStart+1 >= rowEnd {
		return rowEnd, false
	}
	cursor := int(binary.LittleEndian.Uint32(data[block*4:]))
	if cursor < 0 || cursor >= len(data) {
		return -1, false
	}
	var length int
	if b := data[cursor]; b < 0x80 {
		length = int(b)
		cursor++
	} else {
		l, n, ok := readCompactUvarint(data[cursor:])
		if !ok || l > uint64(len(data)-cursor-n) {
			return -1, false
		}
		length = int(l)
		cursor += n
	}
	if length > len(data)-cursor {
		return -1, false
	}
	head := data[cursor : cursor+length]
	previousLen := length
	matched := 0
	minHead := length
	if keyLen < minHead {
		minHead = keyLen
	}
	for matched+8 <= minHead {
		diff := binary.LittleEndian.Uint64(head[matched:]) ^ binary.LittleEndian.Uint64(key[matched:])
		if diff != 0 {
			matched += bits.TrailingZeros64(diff) >> 3
			goto headMatchedDone
		}
		matched += 8
	}
	for matched < minHead && head[matched] == key[matched] {
		matched++
	}
headMatchedDone:
	cursor += length
	for row := rowStart + 1; row < rowEnd; row++ {
		if cursor >= len(data) {
			return -1, false
		}
		packed := data[cursor]
		cursor++
		var prefix, suffix int
		if packed != 0xff {
			prefix = int(packed >> 4)
			suffix = int(packed & 15)
		} else {
			p, pn, ok := readCompactUvarint(data[cursor:])
			if !ok {
				return -1, false
			}
			cursor += pn
			s, sn, ok := readCompactUvarint(data[cursor:])
			if !ok {
				return -1, false
			}
			cursor += sn
			if p > uint64(^uint(0)>>1) || s > uint64(^uint(0)>>1) {
				return -1, false
			}
			prefix, suffix = int(p), int(s)
		}
		if prefix > previousLen || suffix > len(data)-cursor {
			return -1, false
		}
		previousLen = prefix + suffix
		tailStart := cursor
		cursor += suffix
		if prefix > matched {
			continue
		}
		restLen := keyLen - prefix
		if suffix == 1 && restLen >= 1 {
			tc := data[tailStart]
			kc := key[prefix]
			if tc == kc {
				if restLen == 1 {
					return row, true
				}
				matched = prefix + 1
				continue
			}
			if tc > kc {
				return row, false
			}
			matched = prefix
			continue
		}
		same := 0
		cmpLen := suffix
		if restLen < cmpLen {
			cmpLen = restLen
		}
		for same+8 <= cmpLen {
			diff := binary.LittleEndian.Uint64(data[tailStart+same:]) ^ binary.LittleEndian.Uint64(key[prefix+same:])
			if diff != 0 {
				same += bits.TrailingZeros64(diff) >> 3
				goto tailSameDone
			}
			same += 8
		}
		for same < cmpLen && data[tailStart+same] == key[prefix+same] {
			same++
		}
	tailSameDone:
		if same == restLen {
			return row, same == suffix
		}
		if same < suffix && data[tailStart+same] > key[prefix+same] {
			return row, false
		}
		matched = prefix + same
	}
	return rowEnd, false
}

// findAlphabetKeyFast compares compactStreamAlphabet keys directly against a
// pre-encoded stack array (or single uint64 word) of target symbol codes when
// the alphabet is strictly ascending and 1 <= symWidth <= 8.
func (v *CompactPrimaryStripeView) findAlphabetKeyFast(key []byte, sc *CompactPointScratch) (rank int, found bool, handled bool) {
	kv := &v.key
	symWidth := int(kv.width)
	if symWidth <= 0 || symWidth > 8 {
		return 0, false, false
	}
	if len(kv.dictDir) < 2 || kv.dictCount < 2 || kv.dictCount > 3 {
		return 0, false, false
	}
	alphabetEnd := int(binary.LittleEndian.Uint16(kv.dictDir))
	prefixEnd := alphabetEnd
	if kv.dictCount == 3 {
		if len(kv.dictDir) < 4 {
			return 0, false, false
		}
		prefixEnd = int(binary.LittleEndian.Uint16(kv.dictDir[2:]))
	}
	if alphabetEnd <= 0 || prefixEnd < alphabetEnd || prefixEnd > len(kv.dictData) {
		return 0, false, false
	}
	alphabet := kv.dictData[:alphabetEnd]
	prefix := kv.dictData[alphabetEnd:prefixEnd]
	suffix := kv.dictData[prefixEnd:]

	var alphaTable *[256]uint8
	if sc != nil && alphabetEnd <= len(sc.lastAlphaBytes) {
		if sc.lastAlphaValid && sc.lastAlphaLen == alphabetEnd && bytes.Equal(sc.lastAlphaBytes[:alphabetEnd], alphabet) {
			alphaTable = &sc.alphaCode
		} else {
			for i := 1; i < alphabetEnd; i++ {
				if alphabet[i] <= alphabet[i-1] {
					return 0, false, false
				}
			}
			for i := range sc.alphaCode {
				sc.alphaCode[i] = 0xff
			}
			for i := 0; i < alphabetEnd; i++ {
				sc.alphaCode[alphabet[i]] = uint8(i)
			}
			copy(sc.lastAlphaBytes[:alphabetEnd], alphabet)
			sc.lastAlphaLen = alphabetEnd
			sc.lastAlphaValid = true
			alphaTable = &sc.alphaCode
		}
	} else {
		for i := 1; i < alphabetEnd; i++ {
			if alphabet[i] <= alphabet[i-1] {
				return 0, false, false
			}
		}
	}

	if len(key) < len(prefix)+len(suffix) {
		return 0, false, true
	}
	if len(prefix) > 0 && !bytes.Equal(prefix, key[:len(prefix)]) {
		return 0, false, true
	}
	keyAfterPrefix := key[len(prefix):]
	if len(suffix) > 0 && !bytes.HasSuffix(keyAfterPrefix, suffix) {
		return 0, false, true
	}
	targetMid := keyAfterPrefix[:len(keyAfterPrefix)-len(suffix)]
	if len(targetMid) > 32 {
		return 0, false, false
	}

	targetLen := len(targetMid)
	var targetCodes [32]byte
	var targetWord uint64
	var wordMask uint64
	useWord := targetLen*symWidth <= 64 && targetLen > 0
	if alphaTable != nil {
		for i := 0; i < targetLen; i++ {
			c := alphaTable[targetMid[i]]
			if c == 0xff {
				return 0, false, true
			}
			targetCodes[i] = c
			if useWord {
				targetWord |= uint64(c) << uint(i*symWidth)
			}
		}
	} else {
		for i := 0; i < targetLen; i++ {
			b := targetMid[i]
			lo, hi := 0, alphabetEnd
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				if alphabet[mid] < b {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			if lo >= alphabetEnd || alphabet[lo] != b {
				return 0, false, true
			}
			targetCodes[i] = byte(lo)
			if useWord {
				targetWord |= uint64(lo) << uint(i*symWidth)
			}
		}
	}
	if useWord {
		if targetLen*symWidth == 64 {
			wordMask = ^uint64(0)
		} else {
			wordMask = (uint64(1) << uint(targetLen*symWidth)) - 1
		}
	}
	codes := targetCodes[:targetLen]

	numBlocks := (v.rows + compactStreamRestart - 1) / compactStreamRestart
	if numBlocks*4 > len(kv.data) {
		return 0, false, false
	}
	data := kv.data
	dataBits := len(data) * 8
	symMask := uint64(1<<uint(symWidth)) - 1
	alphaLen := uint64(alphabetEnd)
	uSymWidth := uint(symWidth)

	// Locate restart block using VKL1 when warm & linear, else binary search.
	loBlock, hiBlock := 0, numBlocks
	if sc != nil && numBlocks >= vkl1MinBlocks && useWord {
		firstOff := binary.LittleEndian.Uint32(data[0:])
		lastOff := binary.LittleEndian.Uint32(data[(numBlocks-1)*4:])
		if !sc.vkl1.matches(len(data), v.rows, firstOff, lastOff, uint8(compactStreamAlphabet)) {
			vkl1FitAlpha(&sc.vkl1, data, dataBits, v.rows, numBlocks, symWidth, symMask, alphaLen, firstOff, lastOff)
		}
		if sc.vkl1.state == vkl1StateActive && targetLen == int(sc.vkl1.digitLen) && alphaLen == sc.vkl1.alphaN {
			if targetVal, ok := vkl1EncodeAlphabetKey(codes, alphaLen); ok {
				if pos, exact, ok := vkl1LocateAlphaBlock(data, dataBits, v.rows, numBlocks, targetLen, symWidth, symMask, alphaLen, useWord, targetWord, wordMask, codes, targetVal, &sc.vkl1); ok {
					if exact {
						return pos, true, true
					}
					loBlock = pos
					hiBlock = pos
				}
			}
		}
	}
	for loBlock < hiBlock {
		midBlock := int(uint(loBlock+hiBlock) >> 1)
		cursor := int(binary.LittleEndian.Uint32(data[midBlock*4:]))
		if cursor < 0 || cursor >= len(data) {
			return 0, false, false
		}
		var base uint64
		var n int
		if b := data[cursor]; b < 0x80 {
			base = uint64(b)
			n = 1
		} else {
			var ok bool
			base, n, ok = readCompactUvarint(data[cursor:])
			if !ok {
				return 0, false, false
			}
		}
		if cursor+n >= len(data) {
			return 0, false, false
		}
		lengthWidth := int(data[cursor+n])
		rowsInBlock := min(compactStreamRestart, v.rows-midBlock*compactStreamRestart)
		lengthBytes := (rowsInBlock*lengthWidth + 7) / 8
		headerEnd := cursor + n + 1
		if lengthBytes > len(data)-headerEnd {
			return 0, false, false
		}
		length := base
		if lengthWidth != 0 {
			length += compactReadBits(data, headerEnd*8, lengthWidth)
		}
		if length > CommonPrimaryLeafMaxExtentBytes {
			return 0, false, false
		}
		bitPos := (headerEnd + lengthBytes) * 8
		var cmp int
		var valid bool
		if useWord && int(length) == targetLen && (bitPos>>3)+8 <= len(data) && bitPos+targetLen*symWidth <= dataBits {
			word := (binary.LittleEndian.Uint64(data[bitPos>>3:]) >> uint(bitPos&7)) & wordMask
			if word == targetWord {
				return midBlock * compactStreamRestart, true, true
			}
			diff := word ^ targetWord
			shift := uint(bits.TrailingZeros64(diff)) / uSymWidth * uSymWidth
			candCode := (word >> shift) & symMask
			if candCode >= alphaLen {
				return 0, false, false
			}
			if candCode < (targetWord>>shift)&symMask {
				loBlock = midBlock + 1
			} else {
				hiBlock = midBlock
			}
			continue
		}
		cmp, valid = cmpAlphabetCodes(data, dataBits, bitPos, int(length), symWidth, symMask, alphaLen, codes)
		if !valid {
			return 0, false, false
		}
		if cmp == 0 {
			return midBlock * compactStreamRestart, true, true
		}
		if cmp < 0 {
			loBlock = midBlock + 1
		} else {
			hiBlock = midBlock
		}
	}
	if loBlock == 0 {
		return 0, false, true
	}
	block := loBlock - 1
	rowStart := block * compactStreamRestart
	rowEnd := min(rowStart+compactStreamRestart, v.rows)
	if rowStart+1 >= rowEnd {
		return 0, false, true
	}
	cursor := int(binary.LittleEndian.Uint32(data[block*4:]))
	if cursor < 0 || cursor >= len(data) {
		return 0, false, false
	}
	var base uint64
	var n int
	if b := data[cursor]; b < 0x80 {
		base = uint64(b)
		n = 1
	} else {
		var ok bool
		base, n, ok = readCompactUvarint(data[cursor:])
		if !ok {
			return 0, false, false
		}
	}
	if cursor+n >= len(data) {
		return 0, false, false
	}
	lengthWidth := int(data[cursor+n])
	rowsInBlock := rowEnd - rowStart
	lengthBytes := (rowsInBlock*lengthWidth + 7) / 8
	headerEnd := cursor + n + 1
	if lengthBytes > len(data)-headerEnd {
		return 0, false, false
	}
	dataBit := (headerEnd + lengthBytes) * 8

	// Constant middle length: binary search directly in <= 4 probes with a
	// single uint64 XOR + TrailingZeros64 per probe when targetLen*symWidth <= 64.
	if lengthWidth == 0 {
		if base > CommonPrimaryLeafMaxExtentBytes {
			return 0, false, false
		}
		middleLen := int(base)
		if middleLen != targetLen {
			return 0, false, true
		}
		strideBits := middleLen * symWidth
		lo, hi := 1, rowsInBlock
		if useWord && dataBit+(rowsInBlock*strideBits) <= dataBits {
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				bitPos := dataBit + mid*strideBits
				byteOff := bitPos >> 3
				if byteOff+8 <= len(data) {
					word := (binary.LittleEndian.Uint64(data[byteOff:]) >> uint(bitPos&7)) & wordMask
					if word == targetWord {
						return rowStart + mid, true, true
					}
					diff := word ^ targetWord
					shift := uint(bits.TrailingZeros64(diff)) / uSymWidth * uSymWidth
					candCode := (word >> shift) & symMask
					if candCode >= alphaLen {
						return 0, false, false
					}
					if candCode < (targetWord>>shift)&symMask {
						lo = mid + 1
					} else {
						hi = mid
					}
					continue
				}
				cmp, valid := cmpAlphabetCodes(data, dataBits, bitPos, middleLen, symWidth, symMask, alphaLen, codes)
				if !valid {
					return 0, false, false
				}
				if cmp == 0 {
					return rowStart + mid, true, true
				}
				if cmp < 0 {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			return 0, false, true
		}
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			cmp, valid := cmpAlphabetCodes(data, dataBits, dataBit+mid*strideBits, middleLen, symWidth, symMask, alphaLen, codes)
			if !valid {
				return 0, false, false
			}
			if cmp == 0 {
				return rowStart + mid, true, true
			}
			if cmp < 0 {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		return 0, false, true
	}

	// Variable middle length: linear walk inside block, skipping non-target lengths.
	lengthBit := headerEnd * 8
	bitPos := dataBit
	var lenWord uint64
	lenMask := (uint64(1) << uint(lengthWidth)) - 1
	uLenWidth := uint(lengthWidth)
	bitsLeft := 0
	useLenWord := lengthWidth <= 16
	for r := 0; r < rowsInBlock; r++ {
		var l int
		if useLenWord {
			if bitsLeft < lengthWidth {
				nextByte := lengthBit >> 3
				if nextByte+8 <= len(data) {
					lenWord = binary.LittleEndian.Uint64(data[nextByte:]) >> uint(lengthBit&7)
					bitsLeft = 64 - (lengthBit & 7)
				} else {
					l = int(base) + int(compactReadBits(data, lengthBit, lengthWidth))
					lengthBit += lengthWidth
					bitsLeft = 0
					goto gotLen
				}
			}
			l = int(base) + int(lenWord&lenMask)
			lenWord >>= uLenWidth
			bitsLeft -= lengthWidth
			lengthBit += lengthWidth
		} else {
			l = int(base) + int(compactReadBits(data, lengthBit, lengthWidth))
			lengthBit += lengthWidth
		}
	gotLen:
		if r > 0 && l == targetLen {
			if useWord && (bitPos>>3)+8 <= len(data) && bitPos+targetLen*symWidth <= dataBits {
				word := (binary.LittleEndian.Uint64(data[bitPos>>3:]) >> uint(bitPos&7)) & wordMask
				if word == targetWord {
					return rowStart + r, true, true
				}
				diff := word ^ targetWord
				shift := uint(bits.TrailingZeros64(diff)) / uSymWidth * uSymWidth
				candCode := (word >> shift) & symMask
				if candCode >= alphaLen {
					return 0, false, false
				}
				if candCode > (targetWord>>shift)&symMask {
					return 0, false, true
				}
				bitPos += l * symWidth
				continue
			}
			cmp, valid := cmpAlphabetCodes(data, dataBits, bitPos, l, symWidth, symMask, alphaLen, codes)
			if !valid {
				return 0, false, false
			}
			if cmp == 0 {
				return rowStart + r, true, true
			}
			if cmp > 0 {
				return 0, false, true
			}
		}
		bitPos += l * symWidth
	}
	return 0, false, true
}

// cmpAlphabetCodes compares a bit-packed symbol sequence against pre-encoded
// target symbol codes using 64-bit little-endian register loads instead of
// per-byte compactReadBits calls.
func cmpAlphabetCodes(
	data []byte,
	dataBits int,
	bitPos int,
	candLen int,
	symWidth int,
	mask uint64,
	alphaLen uint64,
	targetCodes []byte,
) (int, bool) {
	if bitPos+candLen*symWidth > dataBits {
		return 0, false
	}
	targetLen := len(targetCodes)
	cmpLen := min(candLen, targetLen)
	i := 0
	for i < cmpLen {
		byteOff := bitPos >> 3
		bitOff := uint(bitPos & 7)
		if byteOff+8 <= len(data) {
			word := binary.LittleEndian.Uint64(data[byteOff:]) >> bitOff
			avail := (64 - int(bitOff)) / symWidth
			if avail > cmpLen-i {
				avail = cmpLen - i
			}
			for j := 0; j < avail; j++ {
				code := word & mask
				if code >= alphaLen {
					return 0, false
				}
				want := uint64(targetCodes[i])
				if code != want {
					if code < want {
						return -1, true
					}
					return 1, true
				}
				word >>= uint(symWidth)
				bitPos += symWidth
				i++
			}
			continue
		}
		code := compactReadBits(data, bitPos, symWidth)
		if code >= alphaLen {
			return 0, false
		}
		want := uint64(targetCodes[i])
		if code != want {
			if code < want {
				return -1, true
			}
			return 1, true
		}
		bitPos += symWidth
		i++
	}
	if candLen < targetLen {
		return -1, true
	}
	if candLen > targetLen {
		return 1, true
	}
	return 0, true
}

func (sc *CompactPointScratch) ensureTemplate(entry *compactPrimaryShapeView) bool {
	tpl := &entry.template
	if sc.lastValid && sc.lastHoles == tpl.holes &&
		bytes.Equal(sc.lastStatic, tpl.static) &&
		bytes.Equal(sc.lastEnds, tpl.ends) {
		return true
	}
	sc.lastValid = false
	sc.lastProjValid = false
	if tpl.holes <= 0 || tpl.holes > maxCompactPointCols || len(tpl.ends) < tpl.holes*4 {
		return false
	}
	// Verify every hole sits in a JSON value position (after ':'), never inside
	// a static key string.
	for h := 0; h < tpl.holes; h++ {
		end := int(readUint32(tpl.ends[h*4:]))
		if end <= 0 || end > len(tpl.static) || tpl.static[end-1] != ':' {
			return false
		}
	}
	var skel [4096]byte
	var tape [512]vibejson.IndexEntry
	src, index, ok := compactProjectionTemplateIndex(*tpl, skel[:], tape[:])
	if !ok || len(index.Entries) == 0 || index.Entries[0].Kind() != document.Object {
		return false
	}
	entries := index.Entries
	memberCount := int(entries[0].Count())
	// Require every member of the root object to be a direct hole so we can
	// answer absent/present strictly from the hole table with zero template
	// static-literal parsing.
	if memberCount != tpl.holes {
		return false
	}
	sc.keyArena = sc.keyArena[:0]
	sc.holeCount = tpl.holes
	child := 1
	for hole := 0; hole < memberCount; hole++ {
		val := child + 1
		if val >= len(entries) || entries[child].Flags()&document.TapeFlagKey == 0 {
			return false
		}
		// Direct hole values appear as sentinel literals in the template skeleton.
		// Verify no nested container spans multiple entries inside this member.
		if entries[val].Kind() == document.Object || entries[val].Kind() == document.Array {
			return false
		}
		k, ok := compactProjectionKeyBytes(src, &entries[child], sc.unqBuf[:0])
		if !ok {
			return false
		}
		start := uint32(len(sc.keyArena))
		sc.keyArena = append(sc.keyArena, k...)
		end := uint32(len(sc.keyArena))
		// Reject duplicate top-level keys in the template.
		for prev := 0; prev < hole; prev++ {
			if bytes.Equal(sc.keyArena[sc.holeKeys[prev].start:sc.holeKeys[prev].end], k) {
				return false
			}
		}
		sc.holeKeys[hole].start = start
		sc.holeKeys[hole].end = end
		sc.holeIsDirect[hole] = true
		child = val + 1
	}
	sc.lastStatic = append(sc.lastStatic[:0], tpl.static...)
	sc.lastEnds = append(sc.lastEnds[:0], tpl.ends...)
	sc.lastHoles = tpl.holes
	sc.lastValid = true
	return true
}

// ProjectPointFields decodes ONLY whereKey and the requested projKeys at row
// rank from a single-shape or multi-shape non-union, non-overflow compact
// primary leaf — never rendering untouched columns to JSON and never
// allocating when warm. Returns supported=false on any shape or value that
// requires the full JSON render fallback.
//
// An empty whereKey asks for no WHERE column: whereFound is then always true.
// When whereFound is false the row has no such column and dst is unspecified.
func (v *CompactPrimaryStripeView) ProjectPointFields(
	rank int,
	whereKey string,
	projKeys []string,
	dst []CompactPointValue,
	sc *CompactPointScratch,
) (whereVal CompactPointValue, whereFound, supported bool) {
	if v == nil || sc == nil || v.shapeCount <= 0 ||
		rank < 0 || rank >= v.rows || v.IsOverflow(rank) ||
		len(projKeys) > len(dst) || len(projKeys) > maxCompactPointCols {
		return CompactPointValue{}, false, false
	}
	if v.shapeCount > 1 || v.hasUnion || len(v.overflow) != 0 {
		return v.projectPointFieldsMultiShape(rank, whereKey, projKeys, dst, sc)
	}
	entry, ok := v.shapeEntry(0)
	if !ok || rank >= entry.rows {
		return CompactPointValue{}, false, false
	}
	if !sc.ensureTemplate(&entry) {
		return v.projectPointFieldsMultiShape(rank, whereKey, projKeys, dst, sc)
	}

	holes := sc.holeCount
	var whereHole, maxHole int
	var projHoles *[maxCompactPointCols]int
	var localProjHoles [maxCompactPointCols]int
	projMatch := sc.lastProjValid && sc.lastWhereKey == whereKey && sc.lastProjCount == len(projKeys)
	if projMatch {
		for i, pk := range projKeys {
			if sc.lastProjKeys[i] != pk {
				projMatch = false
				break
			}
		}
	}
	if projMatch {
		whereHole = sc.lastWhereHole
		maxHole = sc.lastMaxHole
		projHoles = &sc.lastProjHoles
		if whereHole < 0 && whereKey != "" {
			return CompactPointValue{}, false, true
		}
	} else {
		clear(sc.needed[:holes])
		whereHole = -1
		maxHole = -1
		for i, pk := range projKeys {
			localProjHoles[i] = -1
			for h := 0; h < holes; h++ {
				k := byteview.String(sc.keyArena[sc.holeKeys[h].start:sc.holeKeys[h].end])
				if k == pk {
					localProjHoles[i] = h
					sc.needed[h] = 1
					if h > maxHole {
						maxHole = h
					}
					break
				}
			}
		}
		for h := 0; h < holes && whereKey != ""; h++ {
			k := byteview.String(sc.keyArena[sc.holeKeys[h].start:sc.holeKeys[h].end])
			if k == whereKey {
				whereHole = h
				sc.needed[h] = 1
				if h > maxHole {
					maxHole = h
				}
				break
			}
		}
		sc.lastWhereKey = whereKey
		sc.lastWhereHole = whereHole
		sc.lastProjCount = len(projKeys)
		copy(sc.lastProjKeys[:], projKeys)
		copy(sc.lastProjHoles[:], localProjHoles[:len(projKeys)])
		sc.lastMaxHole = maxHole
		sc.lastProjValid = true
		projHoles = &sc.lastProjHoles
		if whereHole < 0 && whereKey != "" {
			// whereKey not present in this single-shape leaf: cannot match.
			return CompactPointValue{}, false, true
		}
	}

	// Walk compact column streams ONLY up to maxHole, decoding ONLY needed holes.
	sc.valueBuf = sc.valueBuf[:0]
	streamRaw := entry.streamRaw
	hasVCC1 := len(v.payload) >= 12 && v.payload[11]&compactPrimaryHasVCC1 != 0
	var vccRefs [vccMaxRefHoles]compactStreamView
	for h := 0; h <= maxHole; h++ {
		if sc.needed[h] == 0 && !(hasVCC1 && h < vccMaxRefHoles) {
			encLen, okLen := compactStreamEncodedLen(streamRaw)
			if !okLen {
				return CompactPointValue{}, false, false
			}
			streamRaw = streamRaw[encLen:]
			continue
		}
		stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
		if !admitted {
			return CompactPointValue{}, false, false
		}
		if hasVCC1 && h < vccMaxRefHoles {
			vccRefs[h] = stream
		}
		if sc.needed[h] != 0 {
			var val CompactPointValue
			var ok bool
			if hasVCC1 && (stream.kind == compactStreamCrossDelta || stream.kind == compactStreamCrossFD) {
				val, ok = decodeCompactPointCellVCC1(stream, h, rank, &vccRefs, sc)
			} else {
				val, ok = decodeCompactPointCell(stream, rank, sc)
			}
			if !ok {
				return CompactPointValue{}, false, false
			}
			sc.results[h] = val
		}
		streamRaw = streamRaw[stream.encoded:]
	}

	if whereHole >= 0 {
		whereVal = sc.results[whereHole]
	}
	for i := range projKeys {
		if h := projHoles[i]; h >= 0 {
			dst[i] = sc.results[h]
		} else {
			dst[i] = CompactPointValue{Kind: CompactPointMissing}
		}
	}
	return whereVal, true, true
}

// projectPointFieldsMultiShape handles multi-shape non-union leaves and
// single-shape leaves containing static literal members (e.g. "deleted_at":null)
// by reusing parseMaskTemplate and decoding only the holes required by whereKey
// and projKeys at the row's exact shape ordinal.
func (v *CompactPrimaryStripeView) projectPointFieldsMultiShape(
	rank int,
	whereKey string,
	projKeys []string,
	dst []CompactPointValue,
	sc *CompactPointScratch,
) (whereVal CompactPointValue, whereFound, supported bool) {
	shape := 0
	shapeRow := rank
	if v.shapeCount > 1 || len(v.overflow) != 0 {
		shape = v.rowShape(rank)
		if shape < 0 || shape >= v.shapeCount {
			return CompactPointValue{}, false, false
		}
		if v.hasUnion && v.isUnionShape(shape) {
			return CompactPointValue{}, false, false
		}
		shapeRow = v.shapeOrdinal(rank, shape)
		if shapeRow < 0 {
			return CompactPointValue{}, false, false
		}
	} else if v.hasUnion && v.isUnionShape(0) {
		return CompactPointValue{}, false, false
	}
	entry, ok := v.shapeEntry(shape)
	if !ok || shapeRow >= entry.rows {
		return CompactPointValue{}, false, false
	}

	tpl := &entry.template
	idx := -1
	for i := range sc.multiCache {
		c := &sc.multiCache[i]
		if c.valid && c.holes == tpl.holes &&
			bytes.Equal(c.static, tpl.static) &&
			bytes.Equal(c.ends, tpl.ends) {
			idx = i
			break
		}
	}
	if idx < 0 {
		idx = sc.multiCacheNext
		sc.multiCacheNext = (sc.multiCacheNext + 1) % maxPointCachedShapes
		if !parseMaskTemplate(&sc.multiCache[idx], tpl) {
			sc.multiCache[idx].valid = false
			return CompactPointValue{}, false, false
		}
	}
	c := &sc.multiCache[idx]

	var whereMember int
	var maxHole int
	projMatch := c.projValid && c.whereKey == whereKey && c.projCount == len(projKeys)
	if projMatch {
		for i, pk := range projKeys {
			if c.projKeys[i] != pk {
				projMatch = false
				break
			}
		}
	}
	if projMatch {
		whereMember = c.whereMember
		maxHole = c.maxHole
		if whereKey != "" && whereMember < 0 {
			for i := range projKeys {
				dst[i] = CompactPointValue{Kind: CompactPointMissing}
			}
			return CompactPointValue{}, false, true
		}
	} else {
		maxHole = -1
		whereMember = -1
		clear(c.needed[:min(c.holes, len(c.needed))])
		for i, pk := range projKeys {
			mi := -1
			for m := 0; m < c.memberCount; m++ {
				k := byteview.String(c.keyArena[c.members[m].keyStart:c.members[m].keyEnd])
				if k == pk {
					mi = m
					mem := c.members[m]
					if mem.holeEnd > mem.holeStart {
						if !mem.isDirect {
							return CompactPointValue{}, false, false
						}
						h := int(mem.holeStart)
						if h < len(c.needed) {
							c.needed[h] = 1
						}
						if h > maxHole {
							maxHole = h
						}
					}
					break
				}
			}
			c.projMembers[i] = mi
			c.projKeys[i] = pk
		}
		if whereKey != "" {
			for m := 0; m < c.memberCount; m++ {
				k := byteview.String(c.keyArena[c.members[m].keyStart:c.members[m].keyEnd])
				if k == whereKey {
					whereMember = m
					mem := c.members[m]
					if mem.holeEnd > mem.holeStart {
						if !mem.isDirect {
							return CompactPointValue{}, false, false
						}
						h := int(mem.holeStart)
						if h < len(c.needed) {
							c.needed[h] = 1
						}
						if h > maxHole {
							maxHole = h
						}
					}
					break
				}
			}
		}
		c.whereKey = whereKey
		c.whereMember = whereMember
		c.projCount = len(projKeys)
		c.maxHole = maxHole
		c.projValid = true
		if whereKey != "" && whereMember < 0 {
			for i := range projKeys {
				dst[i] = CompactPointValue{Kind: CompactPointMissing}
			}
			return CompactPointValue{}, false, true
		}
	}

	sc.valueBuf = sc.valueBuf[:0]
	if maxHole >= 0 {
		streamRaw := entry.streamRaw
		hasVCC1 := len(v.payload) >= 12 && v.payload[11]&compactPrimaryHasVCC1 != 0
		var rawRefs [vccMaxRefHoles][]byte
		var vccRefs [vccMaxRefHoles]compactStreamView
		var vccParsed uint32
		for h := 0; h <= maxHole; h++ {
			needed := h < len(c.needed) && c.needed[h] != 0
			if !needed {
				encLen, okLen := compactStreamEncodedLen(streamRaw)
				if !okLen {
					return CompactPointValue{}, false, false
				}
				if hasVCC1 && h < vccMaxRefHoles {
					rawRefs[h] = streamRaw[:encLen]
				}
				streamRaw = streamRaw[encLen:]
				continue
			}
			stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
			if !admitted {
				return CompactPointValue{}, false, false
			}
			if hasVCC1 && h < vccMaxRefHoles {
				vccRefs[h] = stream
				vccParsed |= uint32(1) << uint(h)
			}
			var val CompactPointValue
			var decOK bool
			if hasVCC1 && (stream.kind == compactStreamCrossDelta || stream.kind == compactStreamCrossFD) {
				if len(stream.data) >= 2 {
					refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
					if refHole < h && refHole < vccMaxRefHoles && vccParsed&(uint32(1)<<uint(refHole)) == 0 {
						refStream, refOK := admittedCompactStreamWithDict(rawRefs[refHole], v.dict)
						if !refOK {
							return CompactPointValue{}, false, false
						}
						vccRefs[refHole] = refStream
						vccParsed |= uint32(1) << uint(refHole)
					}
				}
				val, decOK = decodeCompactPointCellVCC1(stream, h, shapeRow, &vccRefs, sc)
			} else {
				val, decOK = decodeCompactPointCell(stream, stream.shapeCoordinate(rank, shapeRow), sc)
			}
			if !decOK {
				return CompactPointValue{}, false, false
			}
			sc.results[h] = val
			streamRaw = streamRaw[stream.encoded:]
		}
	}

	for i := range projKeys {
		mi := c.projMembers[i]
		if mi < 0 {
			dst[i] = CompactPointValue{Kind: CompactPointMissing}
			continue
		}
		mem := c.members[mi]
		if mem.holeEnd == mem.holeStart {
			raw := tpl.static[mem.valStart:mem.valEnd]
			val, ok := parseCompactPointRaw(raw)
			if !ok {
				if len(raw) == 0 {
					return CompactPointValue{}, false, false
				}
				dst[i] = CompactPointValue{Kind: CompactPointRaw, Raw: raw}
				continue
			}
			dst[i] = val
			continue
		}
		dst[i] = sc.results[mem.holeStart]
	}
	if whereKey != "" {
		mem := c.members[whereMember]
		if mem.holeEnd == mem.holeStart {
			raw := tpl.static[mem.valStart:mem.valEnd]
			val, ok := parseCompactPointRaw(raw)
			if !ok {
				if len(raw) == 0 {
					return CompactPointValue{}, false, false
				}
				return CompactPointValue{Kind: CompactPointRaw, Raw: raw}, true, true
			}
			return val, true, true
		}
		return sc.results[mem.holeStart], true, true
	}
	return CompactPointValue{}, true, true
}

func decodeCompactPointCellVCC1(stream compactStreamView, hole, row int, vccRefs *[vccMaxRefHoles]compactStreamView, sc *CompactPointScratch) (CompactPointValue, bool) {
	if stream.kind == compactStreamCrossDelta && len(stream.data) >= vccCrossDeltaHdrBytes && stream.data[3]&vccStreamFlagDate == 0 {
		refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
		if refHole < hole && refHole < vccMaxRefHoles {
			if refVal, ok := vccRefs[refHole].vccIntAt(row); ok {
				if iv, _, ok := stream.decodeCrossDeltaAt(row, refVal); ok {
					return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
				}
			}
		}
		return CompactPointValue{}, false
	}
	start := len(sc.valueBuf)
	out, ok := appendStreamHoleWithOldRefs(sc.valueBuf, stream, hole, row, vccRefs)
	if !ok {
		return CompactPointValue{}, false
	}
	sc.valueBuf = out
	return parseCompactPointScalar(out[start:], sc.KeepRaw)
}

func decodeCompactPointCell(stream compactStreamView, row int, sc *CompactPointScratch) (CompactPointValue, bool) {
	// Fast direct int64 decode for pure numeric streams without ASCII formatting.
	switch stream.kind {
	case compactStreamFOR:
		if len(stream.data) < 8 {
			return CompactPointValue{}, false
		}
		base := int64(binary.LittleEndian.Uint64(stream.data))
		iv := base + int64(compactReadBits(stream.data[8:], row*int(stream.width), int(stream.width)))
		return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
	case compactStreamDelta:
		if iv, ok := stream.restartInteger(row, 0); ok {
			return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
		}
		return CompactPointValue{}, false
	case compactStreamDeltaPack:
		if iv, ok := packedDeltaIntegerFast(stream, row); ok {
			return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
		}
		return CompactPointValue{}, false
	case compactStreamRankAffine:
		if stream.rankAffineIsNumber() {
			if iv, ok := stream.rankAffineInteger(row); ok {
				return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
			}
			return CompactPointValue{}, false
		}
	case compactStreamPrefixInt:
		if first, step, ok := stream.barePrefixIntegerArithmetic(); ok {
			return CompactPointValue{Kind: CompactPointInt64, IntVal: first + int64(row)*step}, true
		}
	}

	start := len(sc.valueBuf)
	out, ok := stream.appendValue(sc.valueBuf, row)
	if !ok {
		return CompactPointValue{}, false
	}
	sc.valueBuf = out
	return parseCompactPointScalar(out[start:], sc.KeepRaw)
}

// parseCompactPointScalar is parseCompactPointRaw, which may keep what that
// declines as it is.
func parseCompactPointScalar(raw []byte, keepRaw bool) (CompactPointValue, bool) {
	v, ok := parseCompactPointRaw(raw)
	if !ok && keepRaw && len(raw) != 0 {
		return CompactPointValue{Kind: CompactPointRaw, Raw: raw}, true
	}
	return v, ok
}

func parseCompactPointRaw(raw []byte) (CompactPointValue, bool) {
	if len(raw) == 0 {
		return CompactPointValue{}, false
	}
	switch raw[0] {
	case '"':
		// Reject escaped strings cleanly so full JSON decoder handles unescaping.
		if len(raw) < 2 || raw[len(raw)-1] != '"' {
			return CompactPointValue{}, false
		}
		inner := raw[1 : len(raw)-1]
		i := 0
		for ; i+8 <= len(inner); i += 8 {
			w := binary.LittleEndian.Uint64(inner[i : i+8])
			xq := w ^ 0x2222222222222222
			xb := w ^ 0x5c5c5c5c5c5c5c5c
			bad := (((w - 0x2020202020202020) &^ w) |
				((xq - 0x0101010101010101) &^ xq) |
				((xb - 0x0101010101010101) &^ xb)) & 0x8080808080808080
			if bad != 0 {
				return CompactPointValue{}, false
			}
		}
		for ; i < len(inner); i++ {
			c := inner[i]
			if c == '\\' || c < 0x20 || c == '"' {
				return CompactPointValue{}, false
			}
		}
		return CompactPointValue{Kind: CompactPointString, Text: inner, Raw: raw}, true
	case 't':
		if len(raw) == 4 && raw[1] == 'r' && raw[2] == 'u' && raw[3] == 'e' {
			return CompactPointValue{Kind: CompactPointBool, BoolVal: true, Raw: raw}, true
		}
		return CompactPointValue{}, false
	case 'f':
		if len(raw) == 5 && raw[1] == 'a' && raw[2] == 'l' && raw[3] == 's' && raw[4] == 'e' {
			return CompactPointValue{Kind: CompactPointBool, BoolVal: false, Raw: raw}, true
		}
		return CompactPointValue{}, false
	case 'n':
		if len(raw) == 4 && raw[1] == 'u' && raw[2] == 'l' && raw[3] == 'l' {
			return CompactPointValue{Kind: CompactPointNull, Raw: raw}, true
		}
		return CompactPointValue{}, false
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		neg := false
		j := 0
		if raw[0] == '-' {
			neg = true
			j = 1
		}
		if j >= len(raw) || (len(raw)-j > 1 && raw[j] == '0') {
			return CompactPointValue{}, false
		}
		var mag uint64
		const (
			maxNeg      = uint64(1) << 63
			maxNegDiv10 = maxNeg / 10
			maxNegMod10 = maxNeg % 10
		)
		for ; j < len(raw); j++ {
			c := raw[j]
			if c < '0' || c > '9' {
				return CompactPointValue{}, false
			}
			d := uint64(c - '0')
			if mag > maxNegDiv10 || (mag == maxNegDiv10 && d > maxNegMod10) {
				return CompactPointValue{}, false
			}
			mag = mag*10 + d
		}
		var v int64
		if neg {
			if mag == maxNeg {
				v = math.MinInt64
			} else if mag == 0 {
				return CompactPointValue{}, false
			} else {
				v = -int64(mag)
			}
		} else {
			if mag > math.MaxInt64 {
				return CompactPointValue{}, false
			}
			v = int64(mag)
		}
		return CompactPointValue{Kind: CompactPointInt64, IntVal: v, Raw: raw}, true
	default:
		return CompactPointValue{}, false
	}
}

// packedDeltaIntegerFast decodes a single compactStreamDeltaPack row using a
// rolling 64-bit little-endian word loader instead of per-row compactReadBits.
func packedDeltaIntegerFast(v compactStreamView, row int) (int64, bool) {
	if v.kind != compactStreamDeltaPack || row < 0 || row >= v.count {
		return 0, false
	}
	block := row / compactStreamRestart
	cursor := int(binary.LittleEndian.Uint32(v.data[block*4:]))
	value := int64(binary.LittleEndian.Uint64(v.data[cursor:]))
	steps := row - block*compactStreamRestart
	if steps == 0 {
		return value, true
	}
	width := int(v.data[cursor+8])
	if width == 0 {
		return value, true
	}
	packed := v.data[cursor+9:]
	if width <= 32 {
		mask := (uint64(1) << uint(width)) - 1
		uWidth := uint(width)
		bitPos := 0
		var word uint64
		bitsLeft := 0
		for i := 0; i < steps; i++ {
			if bitsLeft < width {
				byteOff := bitPos >> 3
				if byteOff+8 <= len(packed) {
					word = binary.LittleEndian.Uint64(packed[byteOff:]) >> uint(bitPos&7)
					bitsLeft = 64 - (bitPos & 7)
				} else {
					u := compactReadBits(packed, bitPos, width)
					value += int64(u>>1) ^ -int64(u&1)
					bitPos += width
					bitsLeft = 0
					continue
				}
			}
			u := word & mask
			value += int64(u>>1) ^ -int64(u&1)
			word >>= uWidth
			bitsLeft -= width
			bitPos += width
		}
		return value, true
	}
	return v.packedDeltaIntegerAt(row, 0)
}
