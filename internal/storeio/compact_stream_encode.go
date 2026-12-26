package storeio

import (
	"bytes"
	"encoding/binary"
	"hash/maphash"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

func (s *compactStreamScratch) measureDictionary(values [][]byte) int {
	return s.measureDictionaryWithLimit(values, int(^uint(0)>>2))
}

func (s *compactStreamScratch) measureDictionaryWithLimit(values [][]byte, limit int) int {
	// Keep the linear census small even for a long, low-cardinality
	// column. Reserve space for every row only when hashing starts.
	dictionary := slices.Grow(s.dict[0][:0], min(len(values), compactDictionaryHashThreshold))
	s.dict[0] = dictionary
	rowIDs := slices.Grow(s.dictRowIDs[:0], len(values))[:len(values)]
	s.dictRowIDs = rowIDs
	dictionaryBytes := 0
	hashed := false
	nValues := len(values)
	for row, value := range values {
		if hashed {
			id, found := s.dictionaryFindOrInsert(value, uint32(len(dictionary)))
			rowIDs[row] = id
			if found {
				continue
			}
			dictionary = append(dictionary, value)
			s.dict[0] = dictionary
			dictionaryBytes += len(value)
			nDict := len(dictionary)
			if nDict > compactDictionaryHashThreshold &&
				compactStreamHeader+2*nDict+dictionaryBytes+(nValues*bits.Len(uint(nDict-1))+7)/8 > limit {
				s.dict[0] = s.dict[0][:0]
				return int(^uint(0) >> 2)
			}
			continue
		}
		found := false
		for id, existing := range dictionary {
			if len(existing) == len(value) && bytes.Equal(existing, value) {
				rowIDs[row] = uint32(id)
				found = true
				break
			}
		}
		if found {
			continue
		}
		id := uint32(len(dictionary))
		dictionary = append(dictionary, value)
		s.dict[0] = dictionary
		rowIDs[row] = id
		dictionaryBytes += len(value)
		if len(dictionary) == compactDictionaryHashThreshold {
			if compactStreamHeader+2*len(dictionary)+dictionaryBytes+(nValues*bits.Len(uint(len(dictionary)-1))+7)/8 > limit {
				s.dict[0] = s.dict[0][:0]
				return int(^uint(0) >> 2)
			}
			dictionary = slices.Grow(dictionary, len(values)-len(dictionary))
			s.dict[0] = dictionary
			s.resetDictionaryTable(len(values))
			for existingID, existing := range dictionary {
				s.dictionaryInsert(existing, uint32(existingID))
			}
			hashed = true
		}
	}
	width := bits.Len(uint(max(0, len(dictionary)-1)))
	return compactStreamHeader + 2*len(dictionary) + dictionaryBytes +
		(len(values)*width+7)/8
}

// Keep one source row per spelling. Sorting row numbers lets us rebuild
// the dictionary directly from the input without a second array of pointers.
func (s *compactStreamScratch) sortDictionary(values [][]byte, rowIDs []uint32) []uint32 {
	dictionary := s.dict[0]
	order := slices.Grow(s.dictOrder[:0], len(dictionary))
	for row, id := range rowIDs {
		// The census assigns IDs in order of first occurrence.
		if int(id) == len(order) {
			order = append(order, uint32(row))
			if len(order) == len(dictionary) {
				break
			}
		}
	}
	slices.SortFunc(order, func(a, b uint32) int { return bytes.Compare(values[a], values[b]) })
	remap := slices.Grow(s.dictRemap[:0], len(dictionary))[:len(dictionary)]
	for newID, row := range order {
		dictionary[newID] = values[row]
		remap[rowIDs[row]] = uint32(newID)
	}
	s.dictOrder, s.dictRemap = order, remap
	return remap
}

func (s *compactStreamScratch) finishDictionary(values [][]byte) compactStreamEncoding {
	dictionary := s.dict[0]
	nDict := len(dictionary)
	width := bits.Len(uint(max(0, nDict-1)))
	dataBytes := (len(values)*width + 7) / 8
	data := slices.Grow(s.data[0][:0], dataBytes)[:dataBytes]
	if nDict <= 1 {
		clear(data)
		s.data[0] = data
		return compactStreamEncoding{
			kind: compactStreamDictionary, width: uint8(width), count: len(values),
			data: data, dict: dictionary,
		}
	}
	rowIDs := s.dictRowIDs[:len(values)]
	remap := s.sortDictionary(values, rowIDs)
	var reservoir uint64
	bufferedBits, packedAt := 0, 0
	for _, oldID := range rowIDs {
		reservoir |= uint64(remap[oldID]) << uint(bufferedBits)
		bufferedBits += width
		if bufferedBits >= 56 && packedAt+8 <= len(data) {
			binary.LittleEndian.PutUint64(data[packedAt:], reservoir)
			flushBytes := bufferedBits >> 3
			packedAt += flushBytes
			reservoir >>= uint(flushBytes << 3)
			bufferedBits &= 7
		} else {
			for bufferedBits >= 8 {
				data[packedAt] = byte(reservoir)
				packedAt++
				reservoir >>= 8
				bufferedBits -= 8
			}
		}
	}
	for bufferedBits >= 8 {
		data[packedAt] = byte(reservoir)
		packedAt++
		reservoir >>= 8
		bufferedBits -= 8
	}
	if bufferedBits != 0 {
		data[packedAt] = byte(reservoir)
		packedAt++
	}
	if packedAt != dataBytes {
		panic("compact dictionary bit-pack sizing drift")
	}
	s.data[0] = data
	return compactStreamEncoding{
		kind: compactStreamDictionary, width: uint8(width), count: len(values),
		data: data, dict: dictionary,
	}
}

func (s *compactStreamScratch) resetDictionaryTable(entries int) {
	size := 2
	for size < entries*2 {
		size <<= 1
	}
	if len(s.dictionaryTable) < size {
		s.dictionaryTable = make([]uint32, size)
		s.dictionaryStamp = make([]uint32, size)
		s.dictionaryEpoch = 1
	} else {
		s.dictionaryEpoch++
		if s.dictionaryEpoch == 0 {
			clear(s.dictionaryStamp)
			s.dictionaryEpoch = 1
		}
	}
	if !s.dictionaryReady {
		var h maphash.Hash
		h.SetSeed(maphash.MakeSeed())
		s.dictionarySeed = h.Sum64() ^ 0x9e3779b97f4a7c15
		s.dictionaryReady = true
	}
}

func compactDictHash(seed uint64, b []byte) uint64 {
	n := len(b)
	h := seed ^ uint64(n)*0x9e3779b97f4a7c15
	if n <= 8 {
		h ^= loadUpTo8(b)
	} else if n <= 16 {
		h ^= binary.LittleEndian.Uint64(b) * 0xbf58476d1ce4e5b9
		h ^= binary.LittleEndian.Uint64(b[n-8:]) * 0x94d049bb133111eb
	} else {
		i := 0
		for i+8 <= n {
			h = (h ^ binary.LittleEndian.Uint64(b[i:])) * 0x9e3779b97f4a7c15
			h ^= h >> 32
			i += 8
		}
		h ^= binary.LittleEndian.Uint64(b[n-8:])
	}
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	return h ^ (h >> 31)
}

func (s *compactStreamScratch) dictionaryFindOrInsert(value []byte, nextID uint32) (uint32, bool) {
	mask := uint64(len(s.dictionaryTable) - 1)
	at := compactDictHash(s.dictionarySeed, value) & mask
	for s.dictionaryStamp[at] == s.dictionaryEpoch {
		id := s.dictionaryTable[at]
		existing := s.dict[0][id]
		if len(existing) == len(value) && bytes.Equal(existing, value) {
			return id, true
		}
		at = (at + 1) & mask
	}
	s.dictionaryTable[at] = nextID
	s.dictionaryStamp[at] = s.dictionaryEpoch
	return nextID, false
}

func (s *compactStreamScratch) dictionaryInsert(value []byte, id uint32) {
	mask := uint64(len(s.dictionaryTable) - 1)
	at := compactDictHash(s.dictionarySeed, value) & mask
	for s.dictionaryStamp[at] == s.dictionaryEpoch {
		at = (at + 1) & mask
	}
	s.dictionaryTable[at] = id
	s.dictionaryStamp[at] = s.dictionaryEpoch
}

func (s *compactStreamScratch) encodeFront(slot int, values [][]byte) compactStreamEncoding {
	restarts := (len(values) + compactStreamRestart - 1) / compactStreamRestart
	data := slices.Grow(s.data[slot][:0], 4*restarts)[:4*restarts]
	clear(data)
	var previous []byte
	for row, value := range values {
		if row%compactStreamRestart == 0 {
			binary.LittleEndian.PutUint32(data[(row/compactStreamRestart)*4:], uint32(len(data)))
			data = appendCompactUvarint(data, uint64(len(value)))
			data = append(data, value...)
		} else {
			prefix := compactCommonPrefix(previous, value)
			suffix := len(value) - prefix
			if prefix < 15 && suffix < 15 {
				data = append(data, byte(prefix<<4|suffix))
			} else {
				data = append(data, 0xff)
				data = appendCompactUvarint(data, uint64(prefix))
				data = appendCompactUvarint(data, uint64(suffix))
			}
			data = append(data, value[prefix:]...)
		}
		previous = value
	}
	s.data[slot] = data
	s.dict[slot] = s.dict[slot][:0]
	return compactStreamEncoding{kind: compactStreamFront, count: len(values), data: data}
}

func measureCompactFront(values [][]byte) int {
	dataBytes := 4 * ((len(values) + compactStreamRestart - 1) / compactStreamRestart)
	var previous []byte
	for row, value := range values {
		if row%compactStreamRestart == 0 {
			dataBytes += compactUvarintLen(uint64(len(value))) + len(value)
		} else {
			prefix := compactCommonPrefix(previous, value)
			suffix := len(value) - prefix
			dataBytes += 1 + suffix
			if prefix >= 15 || suffix >= 15 {
				dataBytes += compactUvarintLen(uint64(prefix)) +
					compactUvarintLen(uint64(suffix))
			}
		}
		previous = value
	}
	return compactStreamHeader + dataBytes
}

func (s *compactStreamScratch) encodeAlphabet(
	slot int,
	values [][]byte,
	limit int,
) (compactStreamEncoding, bool) {
	plan, ok := s.measureAlphabet(slot, values, limit)
	if !ok {
		return compactStreamEncoding{}, false
	}
	return s.finishAlphabet(slot, values, plan), true
}

func (s *compactStreamScratch) measureAlphabet(
	slot int,
	values [][]byte,
	limit int,
) (compactAlphabetPlan, bool) {
	return s.measureAlphabetWithSpellings(slot, values, values, limit)
}

// measureAlphabetWithSpellings measures ordered row geometry from values and
// the byte alphabet from spellings. spellings must be a complete set of exact
// representatives drawn from values; the planner passes its already-built
// dictionary census here so repeated spellings do not need to be scanned again.
func (s *compactStreamScratch) measureAlphabetWithSpellings(
	slot int,
	values [][]byte,
	spellings [][]byte,
	limit int,
) (compactAlphabetPlan, bool) {
	if len(values) >= 2 && len(spellings) <= 1 {
		return compactAlphabetPlan{}, false
	}
	blocks := (len(values) + compactStreamRestart - 1) / compactStreamRestart
	prefix, suffix := 0, 0
	if len(values) >= 2 {
		prefix, suffix = compactSharedAffixes(spellings)
	}
	var present [256]bool
	count := 0
	for _, value := range spellings {
		middle := value[prefix : len(value)-suffix]
		for _, b := range middle {
			if !present[b] {
				present[b] = true
				count++
				if count > 64 {
					return compactAlphabetPlan{}, false
				}
			}
		}
	}
	if count == 0 {
		return compactAlphabetPlan{}, false
	}
	width := bits.Len(uint(count - 1))
	totalBytes := 4 * blocks
	for first := 0; first < len(values); first += compactStreamRestart {
		last := min(first+compactStreamRestart, len(values))
		lo, hi, characters := 0, 0, 0
		for row, value := range values[first:last] {
			middle := len(value) - prefix - suffix
			if row == 0 {
				lo, hi = middle, middle
			} else {
				lo, hi = min(lo, middle), max(hi, middle)
			}
			characters += middle
		}
		lengthWidth := bits.Len(uint(hi - lo))
		totalBytes += compactUvarintLen(uint64(lo)) + 1 +
			((last-first)*lengthWidth+7)/8
		totalBytes += (characters*width + 7) / 8
	}
	dictionaryEntries, affixBytes := 1, 0
	if prefix != 0 || suffix != 0 {
		dictionaryEntries = 3
		affixBytes = prefix + suffix
	}
	encodedBytes := compactStreamHeader + 2*dictionaryEntries + count +
		affixBytes + totalBytes
	if limit > 0 && encodedBytes >= limit {
		return compactAlphabetPlan{}, false
	}
	alphabet := slices.Grow(s.alphabet[slot][:0], count)[:0]
	for b := range present {
		if present[b] {
			alphabet = append(alphabet, byte(b))
		}
	}
	s.alphabet[slot] = alphabet
	return compactAlphabetPlan{
		width: width, prefix: prefix, suffix: suffix,
		totalBytes: totalBytes, encoded: encodedBytes,
	}, true
}

func compactSharedAffixes(values [][]byte) (prefix, suffix int) {
	if len(values) < 2 {
		return 0, 0
	}
	first := values[0]
	prefix = len(first)
	for _, value := range values[1:] {
		if prefix == 0 {
			break
		}
		limit := min(prefix, len(value))
		prefix = compactCommonPrefix(first[:limit], value[:limit])
	}
	suffix = len(first) - prefix
	for _, value := range values[1:] {
		if suffix == 0 {
			break
		}
		limit := min(suffix, len(value)-prefix)
		shared := 0
		for shared < limit &&
			first[len(first)-1-shared] == value[len(value)-1-shared] {
			shared++
		}
		suffix = shared
	}
	return prefix, suffix
}

func (s *compactStreamScratch) finishAlphabet(
	slot int,
	values [][]byte,
	plan compactAlphabetPlan,
) compactStreamEncoding {
	alphabet := s.alphabet[slot]
	var code [256]uint8
	for id, b := range alphabet {
		code[b] = uint8(id)
	}
	blocks := (len(values) + compactStreamRestart - 1) / compactStreamRestart
	width, totalBytes := plan.width, plan.totalBytes
	data := slices.Grow(s.data[slot][:0], totalBytes)[:4*blocks]
	clear(data)
	for first := 0; first < len(values); first += compactStreamRestart {
		last := min(first+compactStreamRestart, len(values))
		block := first / compactStreamRestart
		binary.LittleEndian.PutUint32(data[block*4:], uint32(len(data)))
		lo, hi, characters := 0, 0, 0
		for row, value := range values[first:last] {
			middle := len(value) - plan.prefix - plan.suffix
			if row == 0 {
				lo, hi = middle, middle
			} else {
				lo, hi = min(lo, middle), max(hi, middle)
			}
			characters += middle
		}
		lengthWidth := bits.Len(uint(hi - lo))
		data = appendCompactUvarint(data, uint64(lo))
		data = append(data, byte(lengthWidth))
		lengthBytes := ((last-first)*lengthWidth + 7) / 8
		lengthStart := len(data)
		data = data[:lengthStart+lengthBytes]
		clear(data[lengthStart:])
		for row, value := range values[first:last] {
			middle := len(value) - plan.prefix - plan.suffix
			compactPutBits(
				data[lengthStart:], row*lengthWidth, lengthWidth,
				uint64(middle-lo),
			)
		}
		start := len(data)
		packedBytes := (characters*width + 7) / 8
		data = data[:start+packedBytes]
		if width != 0 {
			// The reservoir is LSB-first and spans adjacent rows. Localizing it
			// here resets packing only at the restart boundary above.
			dst := data[start : start+packedBytes]
			var reservoir uint64
			bufferedBits, packedAt := 0, 0
			if width == 6 {
				for _, value := range values[first:last] {
					middle := value[plan.prefix : len(value)-plan.suffix]
					i := 0
					for i+8 <= len(middle) && packedAt+8 <= len(dst) {
						if bufferedBits >= 16 {
							binary.LittleEndian.PutUint64(dst[packedAt:], reservoir)
							flushBytes := bufferedBits >> 3
							packedAt += flushBytes
							reservoir >>= uint(flushBytes << 3)
							bufferedBits &= 7
							if packedAt+8 > len(dst) {
								break
							}
						}
						chunk := uint64(code[middle[i]]) |
							uint64(code[middle[i+1]])<<6 |
							uint64(code[middle[i+2]])<<12 |
							uint64(code[middle[i+3]])<<18 |
							uint64(code[middle[i+4]])<<24 |
							uint64(code[middle[i+5]])<<30 |
							uint64(code[middle[i+6]])<<36 |
							uint64(code[middle[i+7]])<<42
						reservoir |= chunk << uint(bufferedBits)
						bufferedBits += 48
						i += 8
					}
					for bufferedBits >= 8 {
						dst[packedAt] = byte(reservoir)
						packedAt++
						reservoir >>= 8
						bufferedBits -= 8
					}
					for ; i < len(middle); i++ {
						reservoir |= uint64(code[middle[i]]) << uint(bufferedBits)
						bufferedBits += 6
						if bufferedBits >= 8 {
							dst[packedAt] = byte(reservoir)
							packedAt++
							reservoir >>= 8
							bufferedBits -= 8
						}
					}
				}
			} else {
				w := uint(width)
				step := 8 * width
				for _, value := range values[first:last] {
					middle := value[plan.prefix : len(value)-plan.suffix]
					i := 0
					for i+8 <= len(middle) && packedAt+8 <= len(dst) {
						if bufferedBits >= 16 {
							binary.LittleEndian.PutUint64(dst[packedAt:], reservoir)
							flushBytes := bufferedBits >> 3
							packedAt += flushBytes
							reservoir >>= uint(flushBytes << 3)
							bufferedBits &= 7
							if packedAt+8 > len(dst) {
								break
							}
						}
						chunk := uint64(code[middle[i]]) |
							uint64(code[middle[i+1]])<<w |
							uint64(code[middle[i+2]])<<(2*w) |
							uint64(code[middle[i+3]])<<(3*w) |
							uint64(code[middle[i+4]])<<(4*w) |
							uint64(code[middle[i+5]])<<(5*w) |
							uint64(code[middle[i+6]])<<(6*w) |
							uint64(code[middle[i+7]])<<(7*w)
						reservoir |= chunk << uint(bufferedBits)
						bufferedBits += step
						i += 8
					}
					for bufferedBits >= 8 {
						dst[packedAt] = byte(reservoir)
						packedAt++
						reservoir >>= 8
						bufferedBits -= 8
					}
					for ; i < len(middle); i++ {
						reservoir |= uint64(code[middle[i]]) << uint(bufferedBits)
						bufferedBits += width
						if bufferedBits >= 8 {
							dst[packedAt] = byte(reservoir)
							packedAt++
							reservoir >>= 8
							bufferedBits -= 8
						}
					}
				}
			}
			for bufferedBits >= 8 {
				dst[packedAt] = byte(reservoir)
				packedAt++
				reservoir >>= 8
				bufferedBits -= 8
			}
			if bufferedBits != 0 {
				dst[packedAt] = byte(reservoir)
				packedAt++
			}
			if packedAt != packedBytes {
				panic("compact alphabet bit-pack sizing drift")
			}
		}
	}
	if len(data) != totalBytes {
		panic("compact alphabet sizing drift")
	}
	dictionaryEntries := 1
	if plan.prefix != 0 || plan.suffix != 0 {
		dictionaryEntries = 3
	}
	dictionary := slices.Grow(s.dict[slot][:0], dictionaryEntries)[:dictionaryEntries]
	dictionary[0] = alphabet
	if dictionaryEntries == 3 {
		dictionary[1] = values[0][:plan.prefix]
		dictionary[2] = values[0][len(values[0])-plan.suffix:]
	}
	s.data[slot], s.dict[slot] = data, dictionary
	return compactStreamEncoding{
		kind: compactStreamAlphabet, width: uint8(width), count: len(values),
		data: data, dict: dictionary,
	}
}

func (s *compactStreamScratch) encodeFOR(slot int, values []int64) compactStreamEncoding {
	lo, hi := values[0], values[0]
	for _, value := range values[1:] {
		lo = min(lo, value)
		hi = max(hi, value)
	}
	width := bits.Len64(uint64(hi - lo))
	dataBytes := 8 + (len(values)*width+7)/8
	data := slices.Grow(s.data[slot][:0], dataBytes)[:dataBytes]
	clear(data)
	binary.LittleEndian.PutUint64(data, uint64(lo))
	for row, value := range values {
		compactPutBits(data[8:], row*width, width, uint64(value-lo))
	}
	s.data[slot] = data
	s.dict[slot] = s.dict[slot][:0]
	return compactStreamEncoding{
		kind: compactStreamFOR, width: uint8(width), count: len(values), data: data,
	}
}

func (s *compactStreamScratch) encodeDelta(slot int, values []int64) compactStreamEncoding {
	restarts := (len(values) + compactStreamRestart - 1) / compactStreamRestart
	data := slices.Grow(s.data[slot][:0], 4*restarts)[:4*restarts]
	clear(data)
	var previous int64
	for row, value := range values {
		if row%compactStreamRestart == 0 {
			binary.LittleEndian.PutUint32(data[(row/compactStreamRestart)*4:], uint32(len(data)))
			var fixed [8]byte
			binary.LittleEndian.PutUint64(fixed[:], uint64(value))
			data = append(data, fixed[:]...)
		} else {
			delta := value - previous
			data = appendCompactUvarint(data, uint64(delta<<1)^uint64(delta>>63))
		}
		previous = value
	}
	s.data[slot] = data
	s.dict[slot] = s.dict[slot][:0]
	return compactStreamEncoding{kind: compactStreamDelta, count: len(values), data: data}
}

func (s *compactStreamScratch) encodeDeltaPack(slot int, values []int64) compactStreamEncoding {
	blocks := (len(values) + compactStreamRestart - 1) / compactStreamRestart
	totalBytes := 4 * blocks
	for first := 0; first < len(values); first += compactStreamRestart {
		last := min(first+compactStreamRestart, len(values))
		width := 0
		previous := values[first]
		for row := first + 1; row < last; row++ {
			delta := values[row] - previous
			zigzag := uint64(delta<<1) ^ uint64(delta>>63)
			width = max(width, bits.Len64(zigzag))
			previous = values[row]
		}
		totalBytes += 9 + ((last-first-1)*width+7)/8
	}
	data := slices.Grow(s.data[slot][:0], totalBytes)[:totalBytes]
	clear(data)
	cursor := 4 * blocks
	for first := 0; first < len(values); first += compactStreamRestart {
		last := min(first+compactStreamRestart, len(values))
		width := 0
		previous := values[first]
		for row := first + 1; row < last; row++ {
			delta := values[row] - previous
			zigzag := uint64(delta<<1) ^ uint64(delta>>63)
			width = max(width, bits.Len64(zigzag))
			previous = values[row]
		}
		block := first / compactStreamRestart
		binary.LittleEndian.PutUint32(data[block*4:], uint32(cursor))
		blockStart := cursor
		packedBytes := ((last-first-1)*width + 7) / 8
		cursor += 9 + packedBytes
		binary.LittleEndian.PutUint64(data[blockStart:], uint64(values[first]))
		data[blockStart+8] = byte(width)
		previous = values[first]
		for row := first + 1; row < last; row++ {
			delta := values[row] - previous
			zigzag := uint64(delta<<1) ^ uint64(delta>>63)
			compactPutBits(data[blockStart+9:], (row-first-1)*width, width, zigzag)
			previous = values[row]
		}
	}
	if cursor != len(data) {
		panic("compact packed delta sizing drift")
	}
	s.data[slot] = data
	s.dict[slot] = s.dict[slot][:0]
	return compactStreamEncoding{kind: compactStreamDeltaPack, count: len(values), data: data}
}

func (s *compactStreamScratch) encodeDate(slot int, values []int32) compactStreamEncoding {
	lo, hi := values[0], values[0]
	for _, value := range values[1:] {
		lo = min(lo, value)
		hi = max(hi, value)
	}
	width := bits.Len32(uint32(hi - lo))
	dataBytes := 4 + (len(values)*width+7)/8
	data := slices.Grow(s.data[slot][:0], dataBytes)[:dataBytes]
	clear(data)
	binary.LittleEndian.PutUint32(data, uint32(lo))
	for row, value := range values {
		compactPutBits(data[4:], row*width, width, uint64(value-lo))
	}
	s.data[slot] = data
	s.dict[slot] = s.dict[slot][:0]
	return compactStreamEncoding{
		kind: compactStreamDate, width: uint8(width), count: len(values), data: data,
	}
}

func encodeCompactDictionary(values [][]byte) compactStreamEncoding {
	if len(values) == 0 {
		return compactStreamEncoding{kind: compactStreamDictionary}
	}
	hint := min(len(values), 256)
	ids := bytemap.NewTable[int](hint)
	defer ids.Close()
	rawIDs := make([]int, len(values))
	dictArena := make([]byte, 0, hint*16)
	dictOff := make([]int, 1, hint+1)
	for row, value := range values {
		if id, ok := ids.Get(value); ok {
			rawIDs[row] = id
			continue
		}
		id := len(dictOff) - 1
		ids.Put(value, id)
		dictArena = append(dictArena, value...)
		dictOff = append(dictOff, len(dictArena))
		rawIDs[row] = id
	}
	nDict := len(dictOff) - 1
	order := make([]int, nDict)
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int {
		return bytes.Compare(dictArena[dictOff[a]:dictOff[a+1]], dictArena[dictOff[b]:dictOff[b+1]])
	})
	dictionary := make([][]byte, nDict)
	remap := make([]uint64, nDict)
	for rank, origID := range order {
		dictionary[rank] = dictArena[dictOff[origID]:dictOff[origID+1]:dictOff[origID+1]]
		remap[origID] = uint64(rank)
	}
	width := bits.Len(uint(max(0, nDict-1)))
	data := make([]byte, (len(values)*width+7)/8)
	for row, rawID := range rawIDs {
		compactPutBits(data, row*width, width, remap[rawID])
	}
	return compactStreamEncoding{
		kind: compactStreamDictionary, width: uint8(width), count: len(values),
		data: data, dict: dictionary,
	}
}

func encodeCompactFront(values [][]byte) compactStreamEncoding {
	restarts := (len(values) + compactStreamRestart - 1) / compactStreamRestart
	data := make([]byte, 4*restarts)
	var previous []byte
	for row, value := range values {
		if row%compactStreamRestart == 0 {
			binary.LittleEndian.PutUint32(data[(row/compactStreamRestart)*4:], uint32(len(data)))
			data = appendCompactUvarint(data, uint64(len(value)))
			data = append(data, value...)
		} else {
			prefix := compactCommonPrefix(previous, value)
			suffix := len(value) - prefix
			if prefix < 15 && suffix < 15 {
				data = append(data, byte(prefix<<4|suffix))
			} else {
				data = append(data, 0xff)
				data = appendCompactUvarint(data, uint64(prefix))
				data = appendCompactUvarint(data, uint64(suffix))
			}
			data = append(data, value[prefix:]...)
		}
		previous = value
	}
	return compactStreamEncoding{kind: compactStreamFront, count: len(values), data: data}
}

func encodeCompactFOR(values []int64) compactStreamEncoding {
	lo, hi := values[0], values[0]
	for _, value := range values[1:] {
		lo = min(lo, value)
		hi = max(hi, value)
	}
	width := bits.Len64(uint64(hi - lo))
	data := make([]byte, 8+(len(values)*width+7)/8)
	binary.LittleEndian.PutUint64(data, uint64(lo))
	for row, value := range values {
		compactPutBits(data[8:], row*width, width, uint64(value-lo))
	}
	return compactStreamEncoding{
		kind: compactStreamFOR, width: uint8(width), count: len(values), data: data,
	}
}

func encodeCompactDelta(values []int64) compactStreamEncoding {
	restarts := (len(values) + compactStreamRestart - 1) / compactStreamRestart
	data := make([]byte, 4*restarts)
	var previous int64
	for row, value := range values {
		if row%compactStreamRestart == 0 {
			binary.LittleEndian.PutUint32(data[(row/compactStreamRestart)*4:], uint32(len(data)))
			var fixed [8]byte
			binary.LittleEndian.PutUint64(fixed[:], uint64(value))
			data = append(data, fixed[:]...)
		} else {
			delta := value - previous
			data = appendCompactUvarint(data, uint64(delta<<1)^uint64(delta>>63))
		}
		previous = value
	}
	return compactStreamEncoding{kind: compactStreamDelta, count: len(values), data: data}
}

func encodeCompactDate(values []int32) compactStreamEncoding {
	lo, hi := values[0], values[0]
	for _, value := range values[1:] {
		lo = min(lo, value)
		hi = max(hi, value)
	}
	width := bits.Len32(uint32(hi - lo))
	data := make([]byte, 4+(len(values)*width+7)/8)
	binary.LittleEndian.PutUint32(data, uint32(lo))
	for row, value := range values {
		compactPutBits(data[4:], row*width, width, uint64(value-lo))
	}
	return compactStreamEncoding{
		kind: compactStreamDate, width: uint8(width), count: len(values), data: data,
	}
}

type compactPrefixIntValue struct {
	prefix, suffix []byte
	value          uint64
	width          int
	canonical      bool
}

func parseCompactPrefixInt(src []byte) (compactPrefixIntValue, bool) {
	start := 0
	for start < len(src) && (src[start] < '0' || src[start] > '9') {
		start++
	}
	if start == len(src) {
		return compactPrefixIntValue{}, false
	}
	end := start
	for end < len(src) && src[end] >= '0' && src[end] <= '9' {
		end++
	}
	for at := end; at < len(src); at++ {
		if src[at] >= '0' && src[at] <= '9' {
			return compactPrefixIntValue{}, false
		}
	}
	width := end - start
	var value uint64
	if width <= 18 {
		for _, digit := range src[start:end] {
			value = value*10 + uint64(digit-'0')
		}
	} else {
		const maxInt64Prefix = uint64(1<<63-1) / 10
		const maxInt64Remainder = uint64(1<<63-1) % 10
		for _, digit := range src[start:end] {
			n := uint64(digit - '0')
			if value >= maxInt64Prefix &&
				(value != maxInt64Prefix || n > maxInt64Remainder) {
				return compactPrefixIntValue{}, false
			}
			value = value*10 + n
		}
	}
	return compactPrefixIntValue{
		prefix: src[:start], suffix: src[end:], value: value, width: width,
		canonical: width == 1 || src[start] != '0',
	}, true
}

func encodeCompactPrefixInt(values [][]byte) (compactStreamEncoding, bool) {
	var scratch compactStreamScratch
	return scratch.encodePrefixInt(0, values)
}

func (s *compactStreamScratch) encodePrefixInt(
	slot int,
	values [][]byte,
) (compactStreamEncoding, bool) {
	return s.encodePrefixIntShape(slot, values, nil, 0)
}

func (s *compactStreamScratch) encodePrefixIntShape(slot int, values [][]byte, ranks []uint16, leafRows int) (compactStreamEncoding, bool) {
	return s.encodePrefixIntShapeWithRankContext(slot, values, ranks, leafRows, nil, nil)
}

func parseCompactPrefixIntDigits(digits []byte) (value uint64, canonical, ok bool) {
	width := len(digits)
	if width == 0 {
		return 0, false, false
	}
	if width <= 18 {
		for _, ch := range digits {
			if ch < '0' || ch > '9' {
				return 0, false, false
			}
			value = value*10 + uint64(ch-'0')
		}
	} else {
		const maxInt64Prefix = uint64(1<<63-1) / 10
		const maxInt64Remainder = uint64(1<<63-1) % 10
		for _, ch := range digits {
			if ch < '0' || ch > '9' {
				return 0, false, false
			}
			n := uint64(ch - '0')
			if value >= maxInt64Prefix &&
				(value != maxInt64Prefix || n > maxInt64Remainder) {
				return 0, false, false
			}
			value = value*10 + n
		}
	}
	return value, width == 1 || digits[0] != '0', true
}

func (s *compactStreamScratch) encodePrefixIntShapeWithRankContext(
	slot int,
	values [][]byte,
	ranks []uint16,
	leafRows int,
	rankContext *compactRankContext,
	rankView *CompactPrimaryStripeView,
) (compactStreamEncoding, bool) {
	first, ok := parseCompactPrefixInt(values[0])
	if !ok {
		return compactStreamEncoding{}, false
	}
	s.parsed = slices.Grow(s.parsed[:0], len(values))[:len(values)]
	parsed := s.parsed
	parsed[0] = first.value
	allCanonical, fixedWidth := first.canonical, true
	prefixLen, suffixLen := len(first.prefix), len(first.suffix)
	minLen := prefixLen + suffixLen
	for row := 1; row < len(values); row++ {
		raw := values[row]
		if len(raw) <= minLen ||
			!bytes.Equal(raw[:prefixLen], first.prefix) ||
			!bytes.Equal(raw[len(raw)-suffixLen:], first.suffix) {
			return compactStreamEncoding{}, false
		}
		digits := raw[prefixLen : len(raw)-suffixLen]
		val, canonical, ok := parseCompactPrefixIntDigits(digits)
		if !ok {
			return compactStreamEncoding{}, false
		}
		parsed[row] = val
		allCanonical = allCanonical && canonical
		fixedWidth = fixedWidth && len(digits) == first.width
	}
	if !allCanonical && !fixedWidth {
		return compactStreamEncoding{}, false
	}
	linear := true
	delta := int64(0)
	if len(parsed) > 1 {
		delta = int64(parsed[1] - parsed[0])
		for row := 2; row < len(parsed); row++ {
			if int64(parsed[row]-parsed[row-1]) != delta {
				linear = false
				break
			}
		}
	}
	if linear {
		data := slices.Grow(s.data[slot][:0], 18)[:18]
		clear(data)
		if fixedWidth {
			if first.width > int(^uint8(0)) {
				return compactStreamEncoding{}, false
			}
			data[0], data[1] = 1, byte(first.width)
		}
		data[0] |= 2
		binary.LittleEndian.PutUint64(data[2:], parsed[0])
		binary.LittleEndian.PutUint64(data[10:], uint64(delta))
		dictionary := slices.Grow(s.dict[slot][:0], 2)[:2]
		dictionary[0], dictionary[1] = first.prefix, first.suffix
		s.data[slot], s.dict[slot] = data, dictionary
		return compactStreamEncoding{
			kind: compactStreamPrefixInt, count: len(values), data: data,
			dict: dictionary,
		}, true
	}
	if affine, ok := s.encodeRankAffineParsed(
		slot, first, allCanonical, fixedWidth, ranks, leafRows, rankContext, rankView,
	); ok {
		return affine, true
	}
	restarts := (len(values) + compactStreamRestart - 1) / compactStreamRestart
	if fixedWidth {
		if first.width > int(^uint8(0)) {
			return compactStreamEncoding{}, false
		}
	}
	headerBytes := 2 + 4*restarts
	varintBytes, packedBytes := headerBytes, headerBytes
	for blockFirst := 0; blockFirst < len(parsed); blockFirst += compactStreamRestart {
		last := min(blockFirst+compactStreamRestart, len(parsed))
		width := 0
		previous := parsed[blockFirst]
		varintBytes += 8
		for row := blockFirst + 1; row < last; row++ {
			delta := int64(parsed[row] - previous)
			zigzag := uint64(delta<<1) ^ uint64(delta>>63)
			varintBytes += (bits.Len64(zigzag|1) + 6) / 7
			width = max(width, bits.Len64(zigzag))
			previous = parsed[row]
		}
		packedBytes += 9 + ((last-blockFirst-1)*width+7)/8
	}
	var data []byte
	if packedBytes < varintBytes {
		data = slices.Grow(s.data[slot][:0], packedBytes)[:packedBytes]
		clear(data)
		if fixedWidth {
			data[0], data[1] = 1, byte(first.width)
		}
		data[0] |= 4
		cursor := headerBytes
		for blockFirst := 0; blockFirst < len(parsed); blockFirst += compactStreamRestart {
			last := min(blockFirst+compactStreamRestart, len(parsed))
			width := 0
			previous := parsed[blockFirst]
			for row := blockFirst + 1; row < last; row++ {
				delta := int64(parsed[row] - previous)
				zigzag := uint64(delta<<1) ^ uint64(delta>>63)
				width = max(width, bits.Len64(zigzag))
				previous = parsed[row]
			}
			block := blockFirst / compactStreamRestart
			binary.LittleEndian.PutUint32(data[2+block*4:], uint32(cursor))
			blockStart := cursor
			cursor += 9 + ((last-blockFirst-1)*width+7)/8
			binary.LittleEndian.PutUint64(data[blockStart:], parsed[blockFirst])
			data[blockStart+8] = byte(width)
			previous = parsed[blockFirst]
			for row := blockFirst + 1; row < last; row++ {
				delta := int64(parsed[row] - previous)
				zigzag := uint64(delta<<1) ^ uint64(delta>>63)
				compactPutBits(data[blockStart+9:], (row-blockFirst-1)*width, width, zigzag)
				previous = parsed[row]
			}
		}
	} else {
		data = slices.Grow(s.data[slot][:0], varintBytes)[:varintBytes]
		clear(data[:headerBytes])
		if fixedWidth {
			data[0], data[1] = 1, byte(first.width)
		}
		cursor := headerBytes
		for blockFirst := 0; blockFirst < len(parsed); blockFirst += compactStreamRestart {
			last := min(blockFirst+compactStreamRestart, len(parsed))
			block := blockFirst / compactStreamRestart
			binary.LittleEndian.PutUint32(data[2+block*4:], uint32(cursor))
			previous := parsed[blockFirst]
			binary.LittleEndian.PutUint64(data[cursor:], previous)
			cursor += 8
			for row := blockFirst + 1; row < last; row++ {
				delta := int64(parsed[row] - previous)
				zigzag := uint64(delta<<1) ^ uint64(delta>>63)
				for zigzag >= 0x80 {
					data[cursor] = byte(zigzag) | 0x80
					cursor++
					zigzag >>= 7
				}
				data[cursor] = byte(zigzag)
				cursor++
				previous = parsed[row]
			}
		}
	}
	dictionary := slices.Grow(s.dict[slot][:0], 2)[:2]
	dictionary[0], dictionary[1] = first.prefix, first.suffix
	s.data[slot], s.dict[slot] = data, dictionary
	return compactStreamEncoding{
		kind: compactStreamPrefixInt, count: len(values), data: data,
		dict: dictionary,
	}, true
}
