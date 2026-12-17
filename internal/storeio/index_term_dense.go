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
// Single-chunk postings use a base position and zero, one or two
// delta bytes. An ordered run needs only its starting position.
const denseLeafMagic = "VJDS"

func appendDenseLeaf(dst []byte, terms []indexTermLeafDerivedTerm, keyBytes int) ([]byte, bool) {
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
		x := densePosition(t)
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
	alphabet, base := denseAlphabet(terms, prefix, width, &symbols)
	if len(alphabet) > 0 {
		at = indexTermLeafHeaderBytes + len(first) + len(alphabet)
	}
	total := at + len(terms)*stride
	// A sparse outlier can widen the middle beyond the front-coded budget.
	if at > indexTermLeafHeaderBytes+keyBytes+len(terms)*indexTermLeafDescriptorBytes || total > IndexTermLeafMaxBytes {
		return dst, false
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
	binary.LittleEndian.PutUint32(out[24:], base)
	pos := indexTermLeafHeaderBytes + copy(out[indexTermLeafHeaderBytes:], first)
	copy(out[pos:], alphabet)
	for i := range terms {
		t := &terms[i]
		if i != 0 && len(alphabet) == 0 {
			pos += copy(out[pos:], t.key[prefix:prefix+width])
		}
		switch stride {
		case 1:
			out[at] = byte(densePosition(t) - low)
		case 2:
			binary.LittleEndian.PutUint16(out[at:], uint16(densePosition(t)-low))
		}
		at += stride
	}
	binary.LittleEndian.PutUint32(out[28:], indexTermLeafChecksum(out))
	return dst, true
}

func openDenseLeaf(raw []byte, storeID [16]byte, live IndexTermLeafLiveLookup) (IndexTermLeafView, error) {
	n := int(binary.LittleEndian.Uint16(raw[6:]))
	size := int(binary.LittleEndian.Uint16(raw[8:]))
	prefix := int(binary.LittleEndian.Uint16(raw[10:]))
	width := int(binary.LittleEndian.Uint16(raw[12:]))
	stride := int(raw[5])
	radix := int(raw[22])
	keys := uint64(indexTermLeafHeaderBytes+size) + uint64(n-1)*uint64(width)
	if radix != 0 {
		keys = uint64(indexTermLeafHeaderBytes + size + radix)
	}
	if n < 4 || size > IndexTermMaxKeyBytes || prefix+width > size || width < 1 || stride > 2 || binary.LittleEndian.Uint64(raw[14:])>>38 != 0 || live == nil ||
		raw[4] != indexTermLeafVersion || binary.LittleEndian.Uint32(raw[28:]) != indexTermLeafChecksum(raw) ||
		keys+uint64(n*stride) != uint64(len(raw)) {
		return IndexTermLeafView{}, indexTermLeafCorrupt("dense layout")
	}
	base := binary.LittleEndian.Uint32(raw[24:])
	if raw[23] != 0 || radix == 0 && base != 0 {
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
		if !ok || first != base || uint64(base)+uint64(n) > limit {
			return IndexTermLeafView{}, indexTermLeafCorrupt("dense ordinal")
		}
	}
	at := len(raw) - n*stride
	v := IndexTermLeafView{encoded: raw, storeID: storeID, live: live, termCount: uint16(n), postingCount: uint16(n), keyAt: indexTermLeafHeaderBytes, postingAt: uint16(at), dictionaryAt: uint16(len(raw)), dictionaryDataAt: uint16(len(raw)), globalStride: byte(stride)}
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
		if !ok || rank >= uint32(v.termCount) {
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

func densePosition(t *indexTermLeafDerivedTerm) uint64 {
	p := &t.postings[0]
	return uint64(p.tileID)<<6 | uint64(bits.TrailingZeros64(p.direct[0].Bits))
}
func (v *IndexTermLeafView) densePosition(i int) uint64 {
	base := binary.LittleEndian.Uint64(v.encoded[14:])
	switch v.globalStride {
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

// Dense lexical runs can use an implicit sequence over a sorted alphabet.
// Verify every ordinal before eliding bytes. Arbitrary or gapped keys keep
// the explicit sorted middle column. At most 16^8 ordinals fit in uint32.
func denseAlphabet(terms []indexTermLeafDerivedTerm, prefix, width int, storage *[16]byte) ([]byte, uint32) {
	if width > 8 || (len(terms)-1)*width <= 16 {
		return nil, 0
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
				return nil, 0
			}
			digits = append(digits, byte(i*64+bits.TrailingZeros64(w)))
			w &= w - 1
		}
	}
	base, _ := denseOrdinal(digits, terms[0].key[prefix:prefix+width])
	for i := 1; i < len(terms); i++ {
		x, _ := denseOrdinal(digits, terms[i].key[prefix:prefix+width])
		if uint64(x) != uint64(base)+uint64(i) {
			return nil, 0
		}
	}
	return digits, base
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
