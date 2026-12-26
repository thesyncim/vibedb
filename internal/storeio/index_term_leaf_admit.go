package storeio

import (
	"bytes"
	"encoding/binary"
	"math/bits"
)

func (v IndexTermLeafView) admitDictionaries() error {
	expected := 0
	for i := 0; i < int(v.dictionaryN); i++ {
		record := v.dictionaryRecord(i)
		offset := int(binary.LittleEndian.Uint16(record[0:2]))
		length := int(binary.LittleEndian.Uint16(record[2:4]))
		rows := binary.LittleEndian.Uint16(record[4:6])
		codec := TermPostingCodec(record[6])
		if offset != expected || length <= TermPostingInlineBytes ||
			length > TermPostingMaxPayloadBytes || rows == 0 ||
			codec > TermPostingSparseRows || record[7] != 0 ||
			int(v.dictionaryDataAt)+offset+length > len(v.encoded) {
			return indexTermLeafCorrupt("dictionary layout")
		}
		payload := v.encoded[int(v.dictionaryDataAt)+offset : int(v.dictionaryDataAt)+offset+length]
		for previous := 0; previous < i; previous++ {
			other, otherCodec, otherRows, ok :=
				v.dictionaryPayload(previous)
			if !ok {
				return indexTermLeafCorrupt("dictionary predecessor")
			}
			if codec == otherCodec && rows == otherRows &&
				bytes.Equal(payload, other) {
				return indexTermLeafCorrupt("duplicate dictionary payload")
			}
		}
		expected += length
	}
	if int(v.dictionaryDataAt)+expected != len(v.encoded) {
		return indexTermLeafCorrupt("dictionary data length")
	}
	return nil
}

func (v IndexTermLeafView) admitTermsAndPostings() error {
	expectedSuffix := 0
	expectedPosting := 0
	seenPostings := 0
	var previous [IndexTermMaxKeyBytes]byte
	previousLen := 0
	var restartKey [IndexTermMaxKeyBytes]byte
	restartLen := 0
	nextDictionary := uint16(0)
	for i := 0; i < int(v.termCount); i++ {
		record := v.descriptor(i)
		suffixAt := int(binary.LittleEndian.Uint16(record[0:2]))
		firstPosting := int(binary.LittleEndian.Uint16(record[2:4]))
		keyLength := int(binary.LittleEndian.Uint16(record[4:6]))
		shared := int(binary.LittleEndian.Uint16(record[6:8]))
		suffixLength := int(binary.LittleEndian.Uint16(record[8:10]))
		count := int(binary.LittleEndian.Uint16(record[10:12]))
		globalDirect := v.flags != 0
		firstPostingInvalid := !globalDirect && firstPosting != expectedPosting ||
			globalDirect && (firstPosting != i || count != 1)
		if suffixAt != expectedSuffix || firstPostingInvalid ||
			keyLength == 0 || keyLength > IndexTermMaxKeyBytes ||
			shared+suffixLength != keyLength || count == 0 ||
			i%IndexTermLeafRestartInterval == 0 && shared != 0 ||
			i%IndexTermLeafRestartInterval != 0 && shared > previousLen ||
			int(v.keyAt)+suffixAt+suffixLength > int(v.postingAt) {
			return indexTermLeafCorrupt("term descriptor")
		}
		var current [IndexTermMaxKeyBytes]byte
		copy(current[:shared], restartKey[:shared])
		copy(current[shared:keyLength], v.encoded[int(v.keyAt)+suffixAt:int(v.keyAt)+suffixAt+suffixLength])
		key := current[:keyLength]
		if !ValidIndexTermKey(key) ||
			i != 0 && bytes.Compare(previous[:previousLen], key) >= 0 ||
			i%IndexTermLeafRestartInterval != 0 &&
				shared != commonIndexTermLeafPrefix(restartKey[:restartLen], key) {
			return indexTermLeafCorrupt("canonical term key or prefix")
		}
		if i%IndexTermLeafRestartInterval == 0 {
			copy(restartKey[:], key)
			restartLen = keyLength
		}
		expectedSuffix += suffixLength
		copy(previous[:], key)
		previousLen = keyLength

		if globalDirect {
			seenPostings++
			continue
		}
		position := int(v.postingAt) + firstPosting
		end := int(v.dictionaryAt)
		if i+1 < int(v.termCount) {
			end = int(v.postingAt) +
				int(binary.LittleEndian.Uint16(v.descriptor(i + 1)[2:4]))
		}
		if position < end && isIndexTermLeafDirectBlock(v.encoded[position]) {
			if isIndexTermLeafBP128Block(v.encoded[position]) {
				if !v.admitBP128Block(position, end, count) {
					return indexTermLeafCorrupt("bp128 posting block")
				}
				seenPostings += count
				expectedPosting = end - int(v.postingAt)
				continue
			}
			if v.encoded[position] == indexTermLeafDirectN1SameChunk {
				return indexTermLeafCorrupt("non-global same-chunk block")
			}
			if !v.admitDirectBlock(position, end, count) {
				return indexTermLeafCorrupt("direct posting block")
			}
			seenPostings += count
			expectedPosting = end - int(v.postingAt)
			continue
		}
		termPostingStart := position
		var previousTile uint32
		var firstTile uint32
		var maxTileDelta uint32
		var minRow, maxRow uint16
		var firstChunk byte
		var firstMask uint64
		sameChunk := true
		sameMask := true
		allDirect := true
		directShape := byte(0xff)
		contiguousDirect := true
		for j := range count {
			posting, ok := v.decodePosting(
				position, end, previousTile, j != 0, false,
			)
			if !ok || !v.admitPosting(posting) {
				return indexTermLeafCorrupt("posting")
			}
			if posting.kind == indexTermLeafAdaptiveDictionary {
				if posting.dictionary > nextDictionary {
					return indexTermLeafCorrupt("dictionary first-use order")
				}
				if posting.dictionary == nextDictionary {
					nextDictionary++
				}
			}
			position = posting.next
			if posting.kind == indexTermLeafDirect1 {
				if directShape == 0xff {
					directShape = indexTermLeafDirect1
				} else if directShape != indexTermLeafDirect1 {
					allDirect = false
				}
				r := binary.LittleEndian.Uint16(posting.direct[0:2])
				if j == 0 {
					minRow, maxRow = r, r
				} else {
					if r < minRow {
						minRow = r
					}
					if r > maxRow {
						maxRow = r
					}
				}
			} else if posting.kind == indexTermLeafDirectN {
				shape := posting.direct[0]
				if directShape == 0xff {
					directShape = shape
				} else if directShape != shape {
					allDirect = false
				}
				if shape == 1 {
					ch := posting.direct[1]
					m := binary.LittleEndian.Uint64(posting.direct[2:10])
					if j == 0 {
						firstChunk, firstMask = ch, m
					} else {
						if ch != firstChunk {
							sameChunk = false
							sameMask = false
						} else if m != firstMask {
							sameMask = false
						}
					}
				}
			} else {
				allDirect = false
			}
			if j == 0 {
				firstTile = posting.tileID
			} else {
				d := posting.tileID - previousTile - 1
				if d > maxTileDelta {
					maxTileDelta = d
				}
				if d != 0 {
					contiguousDirect = false
				}
			}
			previousTile = posting.tileID
			seenPostings++
		}
		if position != end || allDirect && contiguousDirect {
			return indexTermLeafCorrupt("posting aggregate boundary")
		}
		if allDirect && !contiguousDirect && isCanonicalBP128Candidate(
			firstTile, count,
			directShape == indexTermLeafDirect1,
			directShape == 1,
			maxTileDelta, minRow, maxRow, sameChunk, sameMask,
			end-termPostingStart,
		) {
			return indexTermLeafCorrupt("non-canonical uvarint posting run")
		}
		expectedPosting = end - int(v.postingAt)
	}
	if v.flags != 0 {
		kind := indexTermLeafGlobalDirectKind(v.flags)
		if kind == indexTermLeafNoDirectBlock || v.dictionaryN != 0 ||
			v.postingCount != v.termCount ||
			v.encoded[v.postingAt] != kind ||
			!v.admitDirectBlock(
				int(v.postingAt), int(v.dictionaryAt), int(v.termCount),
			) {
			return indexTermLeafCorrupt("global direct column")
		}
		expectedPosting = int(v.dictionaryAt) - int(v.postingAt)
	}
	if int(v.keyAt)+expectedSuffix != int(v.postingAt) ||
		int(v.postingAt)+expectedPosting != int(v.dictionaryAt) ||
		seenPostings != int(v.postingCount) ||
		nextDictionary != v.dictionaryN {
		return indexTermLeafCorrupt("aggregate totals")
	}
	return nil
}

func isIndexTermLeafDirectBlock(kind byte) bool {
	return kind >= indexTermLeafDirect1Contiguous &&
		kind <= indexTermLeafDirectN1BP128
}

func (v IndexTermLeafView) admitDirectBlock(
	position, end, count int,
) bool {
	kind := v.encoded[position]
	position++
	base, n := canonicalTermPostingUvarint(v.encoded[position:end])
	if n <= 0 || base > uint64(^uint32(0)) ||
		uint64(count-1) > uint64(^uint32(0))-base {
		return false
	}
	position += n
	bytesPerPosting := 2
	switch kind {
	case indexTermLeafDirect1Contiguous:
	case indexTermLeafDirectN1Contiguous:
		bytesPerPosting = 9
	case indexTermLeafDirectN2Contiguous:
		bytesPerPosting = 18
	case indexTermLeafDirectN1SameChunk:
		if position >= end {
			return false
		}
		chunk := int(v.encoded[position])
		position++
		padding := indexTermLeafAlign8Padding(position)
		if position+padding > end {
			return false
		}
		for _, value := range v.encoded[position : position+padding] {
			if value != 0 {
				return false
			}
		}
		position += padding
		if chunk >= TermPostingTileChunks ||
			position+count*8 != end {
			return false
		}
		for i := range count {
			tileID := uint32(base) + uint32(i)
			live := v.live(tileID)
			mask := binary.LittleEndian.Uint64(
				v.encoded[position+i*8 : position+i*8+8],
			)
			if live == nil || bits.OnesCount64(mask) <= 1 ||
				mask&^live[chunk] != 0 {
				return false
			}
		}
		return true
	case indexTermLeafDirect1SameRow:
		if position+2 != end {
			return false
		}
		row := int(binary.LittleEndian.Uint16(
			v.encoded[position : position+2],
		))
		if row >= TermPostingTileRows {
			return false
		}
		for i := range count {
			live := v.live(uint32(base) + uint32(i))
			if live == nil ||
				live[row>>6]&(uint64(1)<<uint(row&63)) == 0 {
				return false
			}
		}
		return true
	case indexTermLeafDirectN1SameMask:
		if position+9 != end {
			return false
		}
		chunk := int(v.encoded[position])
		mask := binary.LittleEndian.Uint64(
			v.encoded[position+1 : position+9],
		)
		if chunk >= TermPostingTileChunks || bits.OnesCount64(mask) <= 1 {
			return false
		}
		for i := range count {
			live := v.live(uint32(base) + uint32(i))
			if live == nil || mask&^live[chunk] != 0 {
				return false
			}
		}
		return true
	default:
		return false
	}
	if position+count*bytesPerPosting != end {
		return false
	}
	for i := range count {
		tileID := uint32(base) + uint32(i)
		live := v.live(tileID)
		if live == nil {
			return false
		}
		switch kind {
		case indexTermLeafDirect1Contiguous:
			row := int(binary.LittleEndian.Uint16(
				v.encoded[position : position+2],
			))
			if row >= TermPostingTileRows ||
				live[row>>6]&(uint64(1)<<uint(row&63)) == 0 {
				return false
			}
			position += 2
		case indexTermLeafDirectN1Contiguous:
			chunk := int(v.encoded[position])
			mask := binary.LittleEndian.Uint64(
				v.encoded[position+1 : position+9],
			)
			if chunk >= TermPostingTileChunks || bits.OnesCount64(mask) <= 1 ||
				mask&^live[chunk] != 0 {
				return false
			}
			position += 9
		case indexTermLeafDirectN2Contiguous:
			firstChunk := int(v.encoded[position])
			firstMask := binary.LittleEndian.Uint64(
				v.encoded[position+1 : position+9],
			)
			secondChunk := int(v.encoded[position+9])
			secondMask := binary.LittleEndian.Uint64(
				v.encoded[position+10 : position+18],
			)
			if firstChunk >= TermPostingTileChunks ||
				secondChunk <= firstChunk ||
				secondChunk >= TermPostingTileChunks ||
				firstMask == 0 || secondMask == 0 ||
				firstMask&^live[firstChunk] != 0 ||
				secondMask&^live[secondChunk] != 0 {
				return false
			}
			position += 18
		}
	}
	return true
}

func (v IndexTermLeafView) admitEqualityTable() error {
	for slot := 0; slot < int(v.equalitySlots); slot++ {
		index := binary.LittleEndian.Uint16(v.encoded[int(v.equalityAt)+slot*2 : int(v.equalityAt)+slot*2+2])
		if index != ^uint16(0) && index >= v.termCount {
			return indexTermLeafCorrupt("equality table index")
		}
	}
	var scratch [IndexTermMaxKeyBytes]byte
	for index := 0; index < int(v.termCount); index++ {
		key, ok := v.reconstructKey(index, scratch[:0])
		if !ok {
			return indexTermLeafCorrupt("equality table key")
		}
		hash := IndexTermRouteHash(v.storeID, key)
		slot := int(hash & uint64(v.equalitySlots-1))
		found := false
		for probes := 0; probes < int(v.equalitySlots); probes++ {
			candidate := binary.LittleEndian.Uint16(v.encoded[int(v.equalityAt)+slot*2 : int(v.equalityAt)+slot*2+2])
			if candidate == uint16(index) {
				found = true
				break
			}
			// Canonical construction inserts terms in key order. Therefore an
			// empty slot or a later term before this term proves a different
			// (even if lookup-equivalent) table serialization.
			if candidate == ^uint16(0) || candidate > uint16(index) {
				break
			}
			slot = (slot + 1) & (int(v.equalitySlots) - 1)
		}
		if !found {
			return indexTermLeafCorrupt("non-canonical equality table")
		}
	}
	return nil
}

func (v IndexTermLeafView) admitPosting(posting indexTermLeafDecodedPosting) bool {
	live := v.live(posting.tileID)
	if live == nil {
		return false
	}
	switch posting.kind {
	case indexTermLeafDirect1:
		row := int(binary.LittleEndian.Uint16(posting.direct))
		return row < TermPostingTileRows &&
			live[row>>6]&(uint64(1)<<uint(row&63)) != 0
	case indexTermLeafDirectN:
		count := int(posting.direct[0])
		rows := 0
		previousChunk := -1
		for i := range count {
			record := posting.direct[1+i*9:]
			chunk := int(record[0])
			mask := binary.LittleEndian.Uint64(record[1:9])
			if chunk <= previousChunk || chunk >= TermPostingTileChunks ||
				mask == 0 || mask&^live[chunk] != 0 {
				return false
			}
			rows += bits.OnesCount64(mask)
			previousChunk = chunk
		}
		return rows > 1
	case indexTermLeafAdaptiveInline, indexTermLeafAdaptiveDictionary:
		record, component := makeIndexTermLeafPosting(
			posting.tileID, posting.rows, posting.codec, posting.payload,
		)
		view, err := OpenTermPosting(record, component, live)
		if err != nil {
			return false
		}
		iterator := view.Iterator()
		masks := 0
		for {
			_, ok := iterator.Next()
			if !ok {
				break
			}
			masks++
			if masks > 2 {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func (v IndexTermLeafView) admitCanonicalDictionaryChoice() error {
	for dictionary := 0; dictionary < int(v.dictionaryN); dictionary++ {
		payload, codec, rows, ok := v.dictionaryPayload(dictionary)
		if !ok {
			return indexTermLeafCorrupt("dictionary reference")
		}
		uses := v.countAdaptiveIdentity(codec, rows, payload)
		if uses < 2 || (uses-1)*len(payload) <= indexTermLeafDictionaryBytes {
			return indexTermLeafCorrupt("unprofitable dictionary")
		}
	}
	// Any repeated out-of-line inline payload that would save bytes is a
	// second valid representation of the same logical leaf and is rejected.
	return v.walkPostings(func(posting indexTermLeafDecodedPosting) error {
		if posting.kind != indexTermLeafAdaptiveInline ||
			len(posting.payload) <= TermPostingInlineBytes {
			return nil
		}
		uses := v.countAdaptiveIdentity(posting.codec, posting.rows, posting.payload)
		if (uses-1)*len(posting.payload) > indexTermLeafDictionaryBytes {
			return indexTermLeafCorrupt("missing profitable dictionary")
		}
		return nil
	})
}

func (v IndexTermLeafView) countAdaptiveIdentity(
	codec TermPostingCodec,
	rows uint16,
	payload []byte,
) int {
	count := 0
	_ = v.walkPostings(func(posting indexTermLeafDecodedPosting) error {
		if (posting.kind == indexTermLeafAdaptiveInline ||
			posting.kind == indexTermLeafAdaptiveDictionary) &&
			posting.codec == codec && posting.rows == rows &&
			bytes.Equal(posting.payload, payload) {
			count++
		}
		return nil
	})
	return count
}

func (v IndexTermLeafView) walkPostings(
	fn func(indexTermLeafDecodedPosting) error,
) error {
	if v.flags != 0 {
		return nil
	}
	for i := 0; i < int(v.termCount); i++ {
		record := v.descriptor(i)
		position := int(v.postingAt) +
			int(binary.LittleEndian.Uint16(record[2:4]))
		count := int(binary.LittleEndian.Uint16(record[10:12]))
		end := int(v.dictionaryAt)
		if i+1 < int(v.termCount) {
			end = int(v.postingAt) +
				int(binary.LittleEndian.Uint16(v.descriptor(i + 1)[2:4]))
		}
		if position < end && isIndexTermLeafDirectBlock(v.encoded[position]) {
			continue
		}
		var previousTile uint32
		for j := range count {
			posting, ok := v.decodePosting(
				position, end, previousTile, j != 0, true,
			)
			if !ok {
				return indexTermLeafCorrupt("trusted posting walk")
			}
			if err := fn(posting); err != nil {
				return err
			}
			position = posting.next
			previousTile = posting.tileID
		}
	}
	return nil
}

func (v IndexTermLeafView) decodePosting(
	position, end int,
	previousTile uint32,
	havePrevious, trusted bool,
) (indexTermLeafDecodedPosting, bool) {
	if position < int(v.postingAt) || position >= end || end > int(v.dictionaryAt) {
		return indexTermLeafDecodedPosting{}, false
	}
	kind := v.encoded[position]
	position++
	var delta uint64
	var n int
	if trusted {
		delta, n = trustedTermPostingUvarint(v.encoded[position:end])
	} else {
		delta, n = canonicalTermPostingUvarint(v.encoded[position:end])
	}
	if n <= 0 {
		return indexTermLeafDecodedPosting{}, false
	}
	position += n
	tile := delta
	if havePrevious {
		tile = uint64(previousTile) + 1 + delta
	}
	if tile > uint64(^uint32(0)) ||
		havePrevious && uint32(tile) <= previousTile {
		return indexTermLeafDecodedPosting{}, false
	}
	result := indexTermLeafDecodedPosting{kind: kind, tileID: uint32(tile)}
	switch kind {
	case indexTermLeafDirect1:
		if position+2 > end {
			return result, false
		}
		result.rows = 1
		result.direct = v.encoded[position : position+2]
		result.next = position + 2
	case indexTermLeafDirectN:
		if position >= end {
			return result, false
		}
		count := int(v.encoded[position])
		if count < 1 || count > 2 || position+1+count*9 > end {
			return result, false
		}
		result.direct = v.encoded[position : position+1+count*9]
		for i := range count {
			result.rows += uint16(bits.OnesCount64(binary.LittleEndian.Uint64(
				result.direct[1+i*9+1 : 1+i*9+9],
			)))
		}
		result.next = position + 1 + count*9
	case indexTermLeafAdaptiveInline:
		if position+5 > end {
			return result, false
		}
		result.rows = binary.LittleEndian.Uint16(v.encoded[position : position+2])
		result.codec = TermPostingCodec(v.encoded[position+2])
		length := int(binary.LittleEndian.Uint16(v.encoded[position+3 : position+5]))
		if length > TermPostingMaxPayloadBytes || position+5+length > end {
			return result, false
		}
		result.payload = v.encoded[position+5 : position+5+length]
		result.next = position + 5 + length
	case indexTermLeafAdaptiveDictionary:
		if position+5 > end {
			return result, false
		}
		result.rows = binary.LittleEndian.Uint16(v.encoded[position : position+2])
		result.codec = TermPostingCodec(v.encoded[position+2])
		result.dictionary = binary.LittleEndian.Uint16(v.encoded[position+3 : position+5])
		payload, codec, rows, ok := v.dictionaryPayload(int(result.dictionary))
		if !ok || codec != result.codec || rows != result.rows {
			return result, false
		}
		result.payload = payload
		result.next = position + 5
	default:
		return result, false
	}
	return result, true
}

func (v IndexTermLeafView) dictionaryPayload(
	index int,
) ([]byte, TermPostingCodec, uint16, bool) {
	if index < 0 || index >= int(v.dictionaryN) {
		return nil, 0, 0, false
	}
	record := v.dictionaryRecord(index)
	offset := int(binary.LittleEndian.Uint16(record[0:2]))
	length := int(binary.LittleEndian.Uint16(record[2:4]))
	start := int(v.dictionaryDataAt) + offset
	if start < int(v.dictionaryDataAt) || start+length > len(v.encoded) {
		return nil, 0, 0, false
	}
	return v.encoded[start : start+length],
		TermPostingCodec(record[6]),
		binary.LittleEndian.Uint16(record[4:6]),
		true
}

func makeIndexTermLeafPostingNoID(
	tileID uint32,
	rows uint16,
	codec TermPostingCodec,
	payload []byte,
) (TermPosting, []byte) {
	record := TermPosting{
		TileID: tileID, Rows: rows, EncodedBytes: uint16(len(payload)),
		Codec: codec, Placement: TermPostingInline,
	}
	if len(payload) <= TermPostingInlineBytes {
		copy(record.Inline[:], payload)
		return record, nil
	}
	record.Placement = TermPostingManifest
	return record, payload
}

func makeIndexTermLeafPosting(
	tileID uint32,
	rows uint16,
	codec TermPostingCodec,
	payload []byte,
) (TermPosting, []byte) {
	record := TermPosting{
		TileID: tileID, Rows: rows, EncodedBytes: uint16(len(payload)),
		Codec: codec, Placement: TermPostingInline,
	}
	if len(payload) <= TermPostingInlineBytes {
		copy(record.Inline[:], payload)
		return record, nil
	}
	record.Placement = TermPostingManifest
	record.ComponentID = termPostingComponentID(codec, rows, payload)
	return record, payload
}
