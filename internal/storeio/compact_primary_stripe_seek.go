package storeio

import (
	"bytes"
	"encoding/binary"
)

func (v *CompactPrimaryStripeView) FirstRankFrom(key []byte) int {
	if v == nil {
		return 0
	}
	if v.key.kind == compactStreamFront {
		rank, _ := v.frontLowerBound(key)
		return max(0, rank)
	}
	var scratch [CommonPrimaryLeafMaxKeyBytes]byte
	lo, hi := 0, v.rows
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		candidate, ok := v.key.appendValue(scratch[:0], mid)
		if !ok || bytes.Compare(candidate, key) >= 0 {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return lo
}

// SeekKey returns the rank that key has among the rows, or would have, and
// whether it is there.
func (v *CompactPrimaryStripeView) SeekKey(key []byte) (rank int, found bool) {
	if v != nil && v.key.kind == compactStreamFront {
		rank, found = v.frontLowerBound(key)
		return max(0, rank), found
	}
	if rank, found = v.FindKey(key); !found {
		rank = v.FirstRankFrom(key)
	}
	return rank, found
}

func (v *CompactPrimaryStripeView) FindKey(key []byte) (int, bool) {
	if v == nil || len(key) == 0 || v.rows == 0 {
		return 0, false
	}
	if v.key.kind == compactStreamPrefixInt {
		return v.key.findPrefixInteger(key)
	}
	if v.key.kind == compactStreamFront {
		rank, exact := v.frontLowerBound(key)
		return max(0, rank), exact
	}
	switch v.key.kind {
	case compactStreamAlphabet:
		return v.findAlphabetKey(key)
	case compactStreamDelta, compactStreamDeltaPack:
		return v.findRestartKey(key)
	}
	var scratch [CommonPrimaryLeafMaxKeyBytes]byte
	lo, hi := 0, v.rows
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		candidate, ok := v.key.appendValue(scratch[:0], mid)
		if !ok {
			return 0, false
		}
		if bytes.Compare(candidate, key) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == v.rows {
		return 0, false
	}
	candidate, ok := v.key.appendValue(scratch[:0], lo)
	return lo, ok && bytes.Equal(candidate, key)
}

// frontLowerBound searches restart heads, then compares only suffixes in
// one block. It returns the insertion rank, exact match and a negative rank
// for malformed input. No reconstructed key escapes or needs scratch.
func (v *CompactPrimaryStripeView) frontLowerBound(key []byte) (int, bool) {
	data := v.key.data
	numBlocks := (v.rows + compactStreamRestart - 1) / compactStreamRestart
	if numBlocks*4 > len(data) {
		return -1, false
	}
	loBlock, hiBlock := 0, numBlocks
	for loBlock < hiBlock {
		midBlock := int(uint(loBlock+hiBlock) >> 1)
		cursor := int(binary.LittleEndian.Uint32(data[midBlock*4:]))
		if cursor < 0 || cursor >= len(data) {
			return -1, false
		}
		length, n, ok := readCompactUvarint(data[cursor:])
		if !ok || length > uint64(len(data)-cursor-n) {
			return -1, false
		}
		head := data[cursor+n : cursor+n+int(length)]
		cmp := bytes.Compare(head, key)
		if cmp == 0 {
			return midBlock * compactStreamRestart, true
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
	rowEnd := min(rowStart+compactStreamRestart, v.rows)
	if rowStart+1 >= rowEnd {
		return rowEnd, false
	}
	cursor := int(binary.LittleEndian.Uint32(data[block*4:]))
	if cursor < 0 || cursor >= len(data) {
		return -1, false
	}
	length, n, ok := readCompactUvarint(data[cursor:])
	if !ok || length > uint64(len(data)-cursor-n) {
		return -1, false
	}
	cursor += n
	previousLen := int(length)
	matched := compactCommonPrefix(data[cursor:cursor+previousLen], key)
	cursor += int(length)
	for row := rowStart + 1; row < rowEnd; row++ {
		if cursor >= len(data) {
			return -1, false
		}
		packed := data[cursor]
		cursor++
		prefix, suffix := int(packed>>4), int(packed&15)
		if packed == 0xff {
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
		tail := data[cursor : cursor+suffix]
		cursor += suffix
		// The previous key was smaller. If the copied prefix includes
		// its first differing byte, this key must also be smaller.
		if prefix > matched {
			continue
		}
		rest := key[prefix:]
		same := compactCommonPrefix(tail, rest)
		if same == len(rest) {
			return row, same == len(tail)
		}
		if same < len(tail) && tail[same] > rest[same] {
			return row, false
		}
		matched = prefix + same
	}
	return rowEnd, false
}

// findAlphabetKey compares compactStreamAlphabet keys directly from their
// bit-packed symbol stream without reconstructing candidate bytes. When a
// restart block has constant middle length (lengthWidth==0), it binary-searches
// inside the block in O(log compactStreamRestart) probes.
func (v *CompactPrimaryStripeView) findAlphabetKey(key []byte) (int, bool) {
	kv := &v.key
	if len(kv.dictDir) < 2 || kv.dictCount < 2 || kv.dictCount > 3 {
		return v.findRestartKey(key)
	}
	alphabetEnd := int(binary.LittleEndian.Uint16(kv.dictDir))
	prefixEnd := alphabetEnd
	if kv.dictCount == 3 {
		if len(kv.dictDir) < 4 {
			return v.findRestartKey(key)
		}
		prefixEnd = int(binary.LittleEndian.Uint16(kv.dictDir[2:]))
	}
	if alphabetEnd <= 0 || prefixEnd < alphabetEnd || prefixEnd > len(kv.dictData) {
		return v.findRestartKey(key)
	}
	alphabet := kv.dictData[:alphabetEnd]
	prefix := kv.dictData[alphabetEnd:prefixEnd]
	suffix := kv.dictData[prefixEnd:]

	if len(key) < len(prefix) {
		return 0, false
	}
	if !bytes.Equal(prefix, key[:len(prefix)]) {
		return 0, false
	}
	keyAfterPrefix := key[len(prefix):]

	numBlocks := (v.rows + compactStreamRestart - 1) / compactStreamRestart
	if numBlocks*4 > len(kv.data) {
		return 0, false
	}
	symWidth := int(kv.width)
	dataBits := len(kv.data) * 8

	cmpAt := func(bitPos int, length int) (int, bool) {
		endBit := bitPos + length*symWidth
		if endBit > dataBits {
			return 0, false
		}
		cmpLen := min(length, len(keyAfterPrefix))
		if symWidth == 0 {
			ch := alphabet[0]
			for i := 0; i < cmpLen; i++ {
				if ch != keyAfterPrefix[i] {
					if ch < keyAfterPrefix[i] {
						return -1, true
					}
					return 1, true
				}
			}
		} else {
			bp := bitPos
			for i := 0; i < cmpLen; i++ {
				code := compactReadBits(kv.data, bp, symWidth)
				bp += symWidth
				if int(code) >= len(alphabet) {
					return 0, false
				}
				ch := alphabet[code]
				if ch != keyAfterPrefix[i] {
					if ch < keyAfterPrefix[i] {
						return -1, true
					}
					return 1, true
				}
			}
		}
		// Middle matched cmpLen bytes.
		if length > len(keyAfterPrefix) {
			// Candidate middle is strictly longer than remaining key (even before suffix).
			return 1, true
		}
		// Compare suffix against keyAfterPrefix[length:].
		rest := keyAfterPrefix[length:]
		return bytes.Compare(suffix, rest), true
	}

	loBlock, hiBlock := 0, numBlocks
	for loBlock < hiBlock {
		midBlock := int(uint(loBlock+hiBlock) >> 1)
		cursor := int(binary.LittleEndian.Uint32(kv.data[midBlock*4:]))
		if cursor < 0 || cursor >= len(kv.data) {
			return 0, false
		}
		base, n, ok := readCompactUvarint(kv.data[cursor:])
		if !ok || cursor+n >= len(kv.data) {
			return 0, false
		}
		lengthWidth := int(kv.data[cursor+n])
		rowsInBlock := min(compactStreamRestart, v.rows-midBlock*compactStreamRestart)
		lengthBytes := (rowsInBlock*lengthWidth + 7) / 8
		headerEnd := cursor + n + 1
		if lengthBytes > len(kv.data)-headerEnd {
			return 0, false
		}
		length := uint64(base)
		if lengthWidth != 0 {
			length += compactReadBits(kv.data, headerEnd*8, lengthWidth)
		}
		if length > CommonPrimaryLeafMaxExtentBytes {
			return 0, false
		}
		cmp, valid := cmpAt((headerEnd+lengthBytes)*8, int(length))
		if !valid {
			return 0, false
		}
		if cmp == 0 {
			return midBlock * compactStreamRestart, true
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
	rowEnd := min(rowStart+compactStreamRestart, v.rows)
	if rowStart+1 >= rowEnd {
		return 0, false
	}
	cursor := int(binary.LittleEndian.Uint32(kv.data[block*4:]))
	if cursor < 0 || cursor >= len(kv.data) {
		return 0, false
	}
	base, n, ok := readCompactUvarint(kv.data[cursor:])
	if !ok || cursor+n >= len(kv.data) {
		return 0, false
	}
	lengthWidth := int(kv.data[cursor+n])
	rowsInBlock := rowEnd - rowStart
	lengthBytes := (rowsInBlock*lengthWidth + 7) / 8
	headerEnd := cursor + n + 1
	if lengthBytes > len(kv.data)-headerEnd {
		return 0, false
	}
	lengthBit := headerEnd * 8
	dataBit := (headerEnd + lengthBytes) * 8

	// Fast path: constant middle length inside block -> binary search in <= 4 probes.
	if lengthWidth == 0 {
		if base > CommonPrimaryLeafMaxExtentBytes {
			return 0, false
		}
		middleLen := int(base)
		strideBits := middleLen * symWidth
		lo, hi := 1, rowsInBlock
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			cmp, valid := cmpAt(dataBit+mid*strideBits, middleLen)
			if !valid {
				return 0, false
			}
			if cmp == 0 {
				return rowStart + mid, true
			}
			if cmp < 0 {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		return 0, false
	}

	// Variable middle length inside block: skip row 0's bits, then compare linearly.
	len0 := uint64(base) + compactReadBits(kv.data, lengthBit, lengthWidth)
	if len0 > CommonPrimaryLeafMaxExtentBytes {
		return 0, false
	}
	lengthBit += lengthWidth
	bitPos := dataBit + int(len0)*symWidth
	for offset := 1; offset < rowsInBlock; offset++ {
		length := uint64(base) + compactReadBits(kv.data, lengthBit, lengthWidth)
		lengthBit += lengthWidth
		if length > CommonPrimaryLeafMaxExtentBytes {
			return 0, false
		}
		cmp, valid := cmpAt(bitPos, int(length))
		if !valid {
			return 0, false
		}
		if cmp == 0 {
			return rowStart + offset, true
		}
		if cmp > 0 {
			return 0, false
		}
		bitPos += int(length) * symWidth
	}
	return 0, false
}

func (v *CompactPrimaryStripeView) findRestartKey(key []byte) (int, bool) {
	numBlocks := (v.rows + compactStreamRestart - 1) / compactStreamRestart
	var scratch [CommonPrimaryLeafMaxKeyBytes]byte
	loBlock, hiBlock := 0, numBlocks
	for loBlock < hiBlock {
		midBlock := int(uint(loBlock+hiBlock) >> 1)
		row := midBlock * compactStreamRestart
		candidate, ok := v.key.appendValue(scratch[:0], row)
		if !ok {
			return 0, false
		}
		cmp := bytes.Compare(candidate, key)
		if cmp == 0 {
			return row, true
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
	rowStart := (loBlock - 1) * compactStreamRestart
	rowEnd := min(rowStart+compactStreamRestart, v.rows)
	if rowStart+1 >= rowEnd {
		return 0, false
	}
	state := compactStreamSequentialState{next: -1}
	state.seek(&v.key, rowStart+1)
	for row := rowStart + 1; row < rowEnd; row++ {
		candidate, ok := state.appendValue(scratch[:0], &v.key, row)
		if !ok {
			return 0, false
		}
		cmp := bytes.Compare(candidate, key)
		if cmp == 0 {
			return row, true
		}
		if cmp > 0 {
			return 0, false
		}
	}
	return 0, false
}
