package storeio

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"slices"
)

// Fixed-width, single-row keys need neither a per-term descriptor nor an
// equality table. Keep the first key intact for catalog routing and store
// only the varying middle of each subsequent key in lexical order.
// Single-chunk postings use a base position with implicit, byte,
// uint16, packed (9–15 bits) or block-coded offsets.
const denseLeafMagic = "VJDS"

func takeRetiredLeaf(spares *[][]byte, i int) []byte {
	pool := *spares
	buf := pool[i]
	last := len(pool) - 1
	pool[i] = pool[last]
	pool[last] = nil
	*spares = pool[:last]
	return buf[:0]
}

func appendDenseLeaf(dst []byte, terms []indexTermLeafDerivedTerm, keyBytes int, spares *[][]byte) ([]byte, bool) {
	if len(terms) < 4 {
		return dst, false
	}
	first := terms[0].key
	prefix := commonIndexTermLeafPrefix(first, terms[len(terms)-1].key)
	tail := len(first) - prefix - 1
	var low, high uint64
	sequential := true
	for i := range terms {
		t := &terms[i]
		if len(t.key) != len(first) || len(t.postings) != 1 || t.directBlock != indexTermLeafDirect1SameRow {
			return dst, false
		}
		for tail > 0 && !bytes.Equal(t.key[len(first)-tail:], first[len(first)-tail:]) {
			tail--
		}
		if t.postings[0].direct[0].Chunk != 0 {
			return dst, false
		}
		x := t.densePosition()
		if i == 0 {
			low, high = x, x
		} else {
			if x != low+uint64(i) {
				sequential = false
			}
			low = min(low, x)
			high = max(high, x)
		}
	}
	stride := 0
	if !sequential {
		switch {
		case high-low <= 255:
			stride = 1
		case high-low <= 65535:
			stride = 2
		default:
			return dst, false
		}
	}
	width := len(first) - prefix - tail
	at := indexTermLeafHeaderBytes + len(first) + (len(terms)-1)*width
	var symbols [16]byte
	alphabet, base, words := denseAlphabet(terms, prefix, width, &symbols)
	if len(alphabet) > 0 {
		at = indexTermLeafHeaderBytes + len(first) + len(alphabet) + 8*words
	}
	postingBytes := len(terms) * stride
	var steps [4]uint16
	if stride == 2 && denseStepBytes(len(terms)) < postingBytes && denseSteps(terms, &steps) {
		stride = denseStepStride
		postingBytes = denseStepBytes(len(terms))
	} else if stride == 2 {
		// Irregular singleton postings need only the bit width of this
		// leaf's position span. Preserve O(1) lookup without a delta scan.
		width := bits.Len64(high - low)
		if width < 16 && (len(terms)*width+7)/8 < postingBytes {
			stride = width
			postingBytes = (len(terms)*width + 7) / 8
		}
	}
	total := at + postingBytes
	// A sparse outlier can widen the middle beyond the front-coded budget.
	if at > indexTermLeafHeaderBytes+keyBytes+len(terms)*indexTermLeafDescriptorBytes || total > IndexTermLeafMaxBytes {
		return dst, false
	}
	if spares != nil {
		best := -1
		for i, b := range *spares {
			if cap(b) >= total && (best < 0 || cap(b) < cap((*spares)[best])) {
				best = i
				if cap(b) == total {
					break
				}
			}
		}
		if best >= 0 {
			dst = takeRetiredLeaf(spares, best)
		} else if total <= 4096 {
			// Leave modest room for the next dirty run without copying
			// any bytes from a retired image that is too small.
			dst = make([]byte, 0, total+total/8)
		}
	}
	old := len(dst)
	dst = slices.Grow(dst, total)[:old+total]
	out := dst[old:]
	clear(out[:indexTermLeafHeaderBytes])
	copy(out, denseLeafMagic)
	out[4] = indexTermLeafVersion
	out[5] = byte(stride)
	binary.LittleEndian.PutUint16(out[6:], uint16(len(terms)))
	binary.LittleEndian.PutUint16(out[8:], uint16(len(first)))
	binary.LittleEndian.PutUint16(out[10:], uint16(prefix))
	binary.LittleEndian.PutUint16(out[12:], uint16(width))
	binary.LittleEndian.PutUint64(out[14:], low)
	out[22] = byte(len(alphabet))
	out[23] = byte(words)
	binary.LittleEndian.PutUint32(out[24:], base)
	pos := indexTermLeafHeaderBytes + copy(out[indexTermLeafHeaderBytes:], first)
	pos += copy(out[pos:], alphabet)
	if words > 0 {
		bitmap := out[pos:at]
		clear(bitmap)
		for i := range terms {
			ordinal, _ := denseOrdinal(alphabet, terms[i].key[prefix:prefix+width])
			offset := ordinal - base
			bitmap[offset/8] |= 1 << (offset % 8)
		}
	}
	if stride == denseStepStride {
		putDenseSteps(out[at:], terms, low, steps)
	} else if stride >= 9 {
		clear(out[at:])
	}
	for i := range terms {
		t := &terms[i]
		if i != 0 && len(alphabet) == 0 {
			pos += copy(out[pos:], t.key[prefix:prefix+width])
		}
		switch stride {
		case 9, 10, 11, 12, 13, 14, 15:
			bit := i * stride
			p := out[at+bit/8:]
			x := uint32(t.densePosition()-low) << uint(bit&7)
			p[0] |= byte(x)
			p[1] = byte(x >> 8)
			if (bit&7)+stride > 16 {
				p[2] = byte(x >> 16)
			}
			continue
		case 1:
			out[at] = byte(t.densePosition() - low)
		case 2:
			binary.LittleEndian.PutUint16(out[at:], uint16(t.densePosition()-low))
		}
		at += stride
	}
	binary.LittleEndian.PutUint32(out[28:], indexTermLeafChecksum(out))
	return dst, true
}

func openDenseLeaf(raw []byte, storeID [16]byte, live IndexTermLeafLiveLookup, admit bool) (IndexTermLeafView, error) {
	n := int(binary.LittleEndian.Uint16(raw[6:]))
	size := int(binary.LittleEndian.Uint16(raw[8:]))
	prefix := int(binary.LittleEndian.Uint16(raw[10:]))
	width := int(binary.LittleEndian.Uint16(raw[12:]))
	stride := int(raw[5])
	radix := int(raw[22])
	words := int(raw[23])
	keys := uint64(indexTermLeafHeaderBytes+size) + uint64(n-1)*uint64(width)
	if radix != 0 {
		keys = uint64(indexTermLeafHeaderBytes + size + radix + 8*words)
	}
	postingBytes := n * stride
	if stride == denseStepStride {
		postingBytes = denseStepBytes(n)
	} else if stride >= 9 && stride <= 15 {
		postingBytes = (n*stride + 7) / 8
	} else if stride > denseStepStride {
		return IndexTermLeafView{}, indexTermLeafCorrupt("dense posting width")
	}
	if n < 4 || size > IndexTermMaxKeyBytes || prefix+width > size || width < 1 || binary.LittleEndian.Uint64(raw[14:])>>38 != 0 || live == nil ||
		raw[4] != indexTermLeafVersion || admit && binary.LittleEndian.Uint32(raw[28:]) != indexTermLeafChecksum(raw) ||
		keys+uint64(postingBytes) != uint64(len(raw)) {
		return IndexTermLeafView{}, indexTermLeafCorrupt("dense layout")
	}
	base := binary.LittleEndian.Uint32(raw[24:])
	if words > denseMaxWords || radix == 0 && (base != 0 || words != 0) {
		return IndexTermLeafView{}, indexTermLeafCorrupt("dense reserved")
	}
	if radix != 0 {
		if radix < 2 || radix > 16 || width > 8 {
			return IndexTermLeafView{}, indexTermLeafCorrupt("dense radix")
		}
		start := indexTermLeafHeaderBytes + size
		digits := raw[start : start+radix]
		for i := 1; i < radix; i++ {
			if digits[i-1] >= digits[i] {
				return IndexTermLeafView{}, indexTermLeafCorrupt("dense alphabet")
			}
		}
		first, ok := denseOrdinal(digits, raw[indexTermLeafHeaderBytes+prefix:indexTermLeafHeaderBytes+prefix+width])
		limit := uint64(1)
		for range width {
			limit *= uint64(radix)
		}
		span := n
		if words > 0 {
			bitmap := raw[start+radix : int(keys)]
			count := 0
			for i := 0; i < len(bitmap); i += 8 {
				count += bits.OnesCount64(binary.LittleEndian.Uint64(bitmap[i:]))
			}
			last := binary.LittleEndian.Uint64(bitmap[len(bitmap)-8:])
			if last == 0 || bitmap[0]&1 == 0 || count != n {
				return IndexTermLeafView{}, indexTermLeafCorrupt("dense bitmap")
			}
			span = (words-1)*64 + bits.Len64(last)
		}
		if !ok || first != base || uint64(base)+uint64(span) > limit {
			return IndexTermLeafView{}, indexTermLeafCorrupt("dense ordinal")
		}
	}
	at := len(raw) - postingBytes
	v := IndexTermLeafView{encoded: raw, storeID: storeID, live: live, termCount: uint16(n), postingCount: uint16(n), keyAt: indexTermLeafHeaderBytes, postingAt: uint16(at), dictionaryAt: uint16(len(raw)), dictionaryDataAt: uint16(len(raw)), globalStride: byte(stride)}
	if !admit {
		return v, nil
	}
	var buf [IndexTermMaxKeyBytes]byte
	for i := 0; i < n; i++ {
		key, _ := v.reconstructKey(i, buf[:0])
		if !ValidIndexTermKey(key) || radix == 0 && i > 0 && bytes.Compare(v.denseMiddle(i-1), v.denseMiddle(i)) >= 0 || !v.denseLive(i) {
			return IndexTermLeafView{}, indexTermLeafCorrupt("dense key or posting")
		}
	}
	return v, nil
}

func (v *IndexTermLeafView) denseMiddle(i int) []byte {
	w := int(binary.LittleEndian.Uint16(v.encoded[12:]))
	start := indexTermLeafHeaderBytes + int(binary.LittleEndian.Uint16(v.encoded[10:]))
	if i > 0 {
		start = indexTermLeafHeaderBytes + int(binary.LittleEndian.Uint16(v.encoded[8:])) + (i-1)*w
	}
	return v.encoded[start : start+w]
}

func (v *IndexTermLeafView) denseLookup(key []byte) (int, bool) {
	first := v.FirstCanonical()
	prefix := int(binary.LittleEndian.Uint16(v.encoded[10:]))
	end := prefix + int(binary.LittleEndian.Uint16(v.encoded[12:]))
	if len(key) != len(first) || !bytes.Equal(key[:prefix], first[:prefix]) || !bytes.Equal(key[end:], first[end:]) {
		return 0, false
	}
	mid := key[prefix:end]
	if radix := int(v.encoded[22]); radix != 0 {
		start := indexTermLeafHeaderBytes + len(first)
		x, ok := denseOrdinal(v.encoded[start:start+radix], mid)
		rank := x - binary.LittleEndian.Uint32(v.encoded[24:])
		if !ok {
			return 0, false
		}
		if v.encoded[23] != 0 {
			bitmap := v.encoded[start+radix : v.postingAt]
			if rank >= uint32(len(bitmap)*8) || bitmap[rank/8]&(1<<(rank%8)) == 0 {
				return 0, false
			}
			count := 0
			for rank >= 64 {
				count += bits.OnesCount64(binary.LittleEndian.Uint64(bitmap))
				bitmap = bitmap[8:]
				rank -= 64
			}
			return count + bits.OnesCount64(binary.LittleEndian.Uint64(bitmap)&((uint64(1)<<rank)-1)), true
		}
		if rank >= uint32(v.termCount) {
			return 0, false
		}
		return int(rank), true
	}
	lo, hi := 0, int(v.termCount)
	for lo < hi {
		i := (lo + hi) / 2
		cmp := bytes.Compare(v.denseMiddle(i), mid)
		if cmp == 0 {
			return i, true
		}
		if cmp < 0 {
			lo = i + 1
		} else {
			hi = i
		}
	}
	return 0, false
}

func (t *indexTermLeafDerivedTerm) densePosition() uint64 {
	p := &t.postings[0]
	return uint64(p.tileID)<<6 | uint64(bits.TrailingZeros64(p.direct[0].Bits))
}
func (v *IndexTermLeafView) densePosition(i int) uint64 {
	base := binary.LittleEndian.Uint64(v.encoded[14:])
	switch v.globalStride {
	case 9, 10, 11, 12, 13, 14, 15:
		width := int(v.globalStride)
		bit := i * width
		p := v.encoded[int(v.postingAt)+bit/8:]
		x := uint32(binary.LittleEndian.Uint16(p))
		if (bit&7)+width > 16 {
			x |= uint32(p[2]) << 16
		}
		return base + uint64((x>>uint(bit&7))&((1<<width)-1))
	case denseStepStride:
		return base + uint64(readDenseStep(v.encoded[v.postingAt:], i))
	case 1:
		return base + uint64(v.encoded[int(v.postingAt)+i])
	case 2:
		return base + uint64(binary.LittleEndian.Uint16(v.encoded[int(v.postingAt)+2*i:]))
	default:
		return base + uint64(i)
	}
}
func (v *IndexTermLeafView) denseLive(i int) bool {
	pos := v.densePosition(i)
	if pos>>38 != 0 {
		return false
	}
	live := v.live(uint32(pos >> 6))
	return live != nil && live[0]&(uint64(1)<<(pos&63)) != 0
}

const denseMaxWords = 32

// Dense lexical runs can use an implicit sequence over a sorted alphabet.
// Fixed-width sorted keys map monotonically into this radix. A short
// bitmap captures gaps. At most 16^8 ordinals fit in uint32.
func denseAlphabet(terms []indexTermLeafDerivedTerm, prefix, width int, storage *[16]byte) ([]byte, uint32, int) {
	if width > 8 || (len(terms)-1)*width <= 16 {
		return nil, 0, 0
	}
	var used [4]uint64
	for i := range terms {
		for _, b := range terms[i].key[prefix : prefix+width] {
			used[b>>6] |= 1 << (b & 63)
		}
	}
	digits := storage[:0]
	for i, w := range used {
		for w != 0 {
			if len(digits) == cap(digits) {
				return nil, 0, 0
			}
			digits = append(digits, byte(i*64+bits.TrailingZeros64(w)))
			w &= w - 1
		}
	}
	base, _ := denseOrdinal(digits, terms[0].key[prefix:prefix+width])
	last, _ := denseOrdinal(digits, terms[len(terms)-1].key[prefix:prefix+width])
	if uint64(last)-uint64(base) == uint64(len(terms)-1) {
		return digits, base, 0
	}
	words := int((last-base)/64) + 1
	if words > denseMaxWords || len(digits)+8*words >= (len(terms)-1)*width {
		return nil, 0, 0
	}
	return digits, base, words
}

func denseSelect(bitmap []byte, index int) uint32 {
	offset := uint32(0)
	for len(bitmap) > 0 {
		word := binary.LittleEndian.Uint64(bitmap)
		count := bits.OnesCount64(word)
		if index < count {
			for range index {
				word &= word - 1
			}
			return offset + uint32(bits.TrailingZeros64(word))
		}
		index -= count
		offset += 64
		bitmap = bitmap[8:]
	}
	return offset
}

func denseOrdinal(digits, key []byte) (uint32, bool) {
	var x uint32
	for _, b := range key {
		d := bytes.IndexByte(digits, b)
		if d < 0 {
			return 0, false
		}
		x = x*uint32(len(digits)) + uint32(d)
	}
	return x, true
}

// Dense postings with recurring gaps can store four uint16 deltas and
// restart every eight rows. Arithmetic wraps within the 16-bit offset
// column so descending gaps and forward gaps use the same representation.
// Each block has a uint16 base and seven two-bit delta selectors.
const denseStepStride = 3

func denseStepBytes(n int) int { return 8 + 4*((n+7)/8) }

func denseSteps(terms []indexTermLeafDerivedTerm, steps *[4]uint16) bool {
	count := 0
	prev := uint64(0)
	for i := range terms {
		x := terms[i].densePosition()
		if i%8 != 0 {
			step := uint16(x - prev)
			if !slices.Contains(steps[:count], step) {
				if count == len(steps) {
					return false
				}
				steps[count] = step
				count++
			}
		}
		prev = x
	}
	return true
}

func putDenseSteps(dst []byte, terms []indexTermLeafDerivedTerm, base uint64, steps [4]uint16) {
	for i, d := range steps {
		binary.LittleEndian.PutUint16(dst[2*i:], d)
	}
	for at := 0; at < len(terms); at += 8 {
		x := terms[at].densePosition()
		block := dst[8+at/2:]
		binary.LittleEndian.PutUint16(block, uint16(x-base))
		var selectors uint16
		for j := 1; j < 8 && at+j < len(terms); j++ {
			y := terms[at+j].densePosition()
			selectors |= uint16(slices.Index(steps[:], uint16(y-x))) << (2 * (j - 1))
			x = y
		}
		binary.LittleEndian.PutUint16(block[2:], selectors)
	}
}

func readDenseStep(src []byte, i int) uint16 {
	block := src[8+4*(i/8):]
	x := binary.LittleEndian.Uint16(block)
	selectors := binary.LittleEndian.Uint16(block[2:])
	for range i % 8 {
		x += binary.LittleEndian.Uint16(src[2*(selectors&3):])
		selectors >>= 2
	}
	return x
}
