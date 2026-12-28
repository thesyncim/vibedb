package storeio

import (
	"bytes"
	"encoding/binary"
	"math/bits"
)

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
			sc.vkl1.fitFront(data, rows, numBlocks, firstOff, lastOff)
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
		if i+4 <= cmpLen {
			hw := binary.BigEndian.Uint32(head[i:])
			kw := binary.BigEndian.Uint32(key[i:])
			if hw != kw {
				if hw < kw {
					cmp = -1
				} else {
					cmp = 1
				}
				goto headCmpDone
			}
			i += 4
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
	if matched+4 <= minHead {
		diff := binary.LittleEndian.Uint32(head[matched:]) ^ binary.LittleEndian.Uint32(key[matched:])
		if diff != 0 {
			matched += bits.TrailingZeros32(diff) >> 3
			goto headMatchedDone
		}
		matched += 4
	}
	for matched < minHead && head[matched] == key[matched] {
		matched++
	}
headMatchedDone:
	cursor += length
	limit := len(data) - 16
	// Invariant: whenever we have not returned on k[row-1], k[row-1] < key
	// strictly, so matched < keyLen and key[matched] is always in bounds.
	keyAtMatched := key[matched]
	for row := rowStart + 1; row < rowEnd; row++ {
		if matched < 15 && cursor <= limit {
			// Tight inner loop: packed != 0xff && prefix == matched && suffix in 1..15
			// iff uint8(packed - (matched<<4) - 1) < 15. Because keys are strictly
			// ascending, checking the last key's differing byte in a 4-row (suffix=1)
			// or 3-row (suffix=2) window proves the whole window is < key in one load.
			basePack := byte(matched << 4)
			want1Pattern := uint64(basePack+1) * 0x0001000100010001
			want2Pattern := uint64(basePack+2) * 0x0001000001000001
			for row < rowEnd && cursor <= limit {
				w := binary.LittleEndian.Uint64(data[cursor:])
				sub := byte(w) - basePack - 1
				if sub >= 15 {
					break
				}
				if sub == 0 && row+4 <= rowEnd && w&0x00ff00ff00ff00ff == want1Pattern && byte(w>>56) < keyAtMatched {
					previousLen = matched + 1
					cursor += 8
					row += 4
					continue
				}
				if sub == 1 && row+3 <= rowEnd && w&0x00ff0000ff0000ff == want2Pattern && byte(w>>56) < keyAtMatched {
					previousLen = matched + 2
					cursor += 9
					row += 3
					continue
				}
				if byte(w>>8) < keyAtMatched {
					suffix := int(sub) + 1
					previousLen = matched + suffix
					cursor += 1 + suffix
					row++
					continue
				}
				break
			}
			if row >= rowEnd {
				return rowEnd, false
			}
		}
		var prefix, suffix, tailStart int
		if cursor <= limit {
			pair := binary.LittleEndian.Uint16(data[cursor:])
			packed := byte(pair)
			if packed != 0xff {
				prefix = int(packed >> 4)
				suffix = int(packed & 15)
				if prefix > previousLen {
					return -1, false
				}
				previousLen = prefix + suffix
				tailStart = cursor + 1
				cursor = tailStart + suffix
				if prefix > matched {
					continue
				}
				if prefix == matched {
					if suffix == 0 {
						continue
					}
					tc := byte(pair >> 8)
					if tc < keyAtMatched {
						continue
					}
					if tc > keyAtMatched {
						return row, false
					}
					if suffix == 1 {
						matched = prefix + 1
						if matched == keyLen {
							return row, true
						}
						keyAtMatched = key[matched]
						continue
					}
					goto tailMatchFrom1
				}
				if suffix == 0 {
					matched = prefix
					keyAtMatched = key[matched]
					continue
				}
				tc := byte(pair >> 8)
				kc := key[prefix]
				if tc > kc {
					return row, false
				}
				if tc < kc {
					matched = prefix
					keyAtMatched = kc
					continue
				}
				if suffix == 1 {
					matched = prefix + 1
					if matched == keyLen {
						return row, true
					}
					keyAtMatched = key[matched]
					continue
				}
				goto tailMatchFrom1
			}
		}
		{
			rem := len(data) - cursor
			if rem <= 0 {
				return -1, false
			}
			packed := data[cursor]
			cursor++
			rem--
			if packed != 0xff {
				prefix = int(packed >> 4)
				suffix = int(packed & 15)
			} else {
				p, pn, ok := readCompactUvarint(data[cursor:])
				if !ok {
					return -1, false
				}
				cursor += pn
				rem -= pn
				s, sn, ok := readCompactUvarint(data[cursor:])
				if !ok {
					return -1, false
				}
				cursor += sn
				rem -= sn
				if p > uint64(^uint(0)>>1) || s > uint64(^uint(0)>>1) {
					return -1, false
				}
				prefix, suffix = int(p), int(s)
			}
			if prefix > previousLen || suffix > rem {
				return -1, false
			}
		}
		previousLen = prefix + suffix
		tailStart = cursor
		cursor += suffix
		if prefix > matched {
			continue
		}
		if suffix == 0 {
			if prefix == keyLen {
				return row, true
			}
			matched = prefix
			keyAtMatched = key[matched]
			continue
		}
		if prefix == keyLen {
			return row, false
		}
		{
			tc := data[tailStart]
			kc := key[prefix]
			if tc > kc {
				return row, false
			}
			if tc < kc {
				matched = prefix
				keyAtMatched = kc
				continue
			}
		}
		if suffix == 1 {
			matched = prefix + 1
			if matched == keyLen {
				return row, true
			}
			keyAtMatched = key[matched]
			continue
		}
	tailMatchFrom1:
		restLen := keyLen - prefix
		cmpLen := suffix
		if restLen < cmpLen {
			cmpLen = restLen
		}
		same := 1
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
		keyAtMatched = key[matched]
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
			sc.vkl1.fitAlpha(data, dataBits, v.rows, numBlocks, symWidth, symMask, alphaLen, firstOff, lastOff)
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
