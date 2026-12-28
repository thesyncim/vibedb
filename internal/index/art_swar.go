package index

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
)

const (
	artNull        uint32 = 0
	artLeafFlag    uint32 = 1 << 31
	artKindShift          = 29
	artIdxMask     uint32 = (1 << 29) - 1
	artKindNode4   uint32 = 0
	artKindNode16  uint32 = 1
	artKindNode48  uint32 = 2
	artKindNode256 uint32 = 3

	artInlinePrefixCap = 10
	artNode48Empty     = uint8(0)
)

// ErrARTOverflow is returned (via panic) when the flat key arena exceeds uint32
// offset bounds or any node/leaf slab exceeds the 29-bit slab ID space.
var ErrARTOverflow = errors.New("index: art slab or arena overflow")

type artLeaf struct {
	val    uint64
	keyOff uint32
	keyLen uint32
}

type artHdr struct {
	leaf      uint32
	prefixLen uint32
	prefix    [artInlinePrefixCap]byte
	count     uint16
}

type artNode4 struct {
	hdr      artHdr
	keys     [4]byte
	children [4]uint32
}

type artNode16 struct {
	hdr      artHdr
	keys     [16]byte
	children [16]uint32
}

type artNode48 struct {
	hdr      artHdr
	index    [256]uint8
	children [48]uint32
}

type artNode256 struct {
	hdr      artHdr
	children [256]uint32
}

// ART is a slab-indexed, pointer-free Adaptive Radix Tree keyed directly by
// []byte with uint64 values. Every internal link and leaf reference is a tagged
// uint32 slab index, so Go's GC scans zero tree pointers regardless of key
// count. Not safe for concurrent use.
type ART struct {
	root      uint32
	count     int
	deadBytes int

	arena   []byte
	leaves  []artLeaf
	node4s  []artNode4
	node16s []artNode16
	node48s []artNode48
	node256 []artNode256

	freeLeaves []uint32
	free4      []uint32
	free16     []uint32
	free48     []uint32
	free256    []uint32
}

// NewART returns an empty ART pre-sized for hint keys (0 allocates lazily).
func NewART(hint int) *ART {
	t := &ART{}
	if hint > 0 {
		t.leaves = make([]artLeaf, 0, hint)
		t.arena = make([]byte, 0, hint*16)
		n4 := max(1, hint/4)
		t.node4s = make([]artNode4, 0, n4)
	}
	return t
}

// Len returns the number of live keys stored in the tree.
func (t *ART) Len() int { return t.count }

// Reset clears the tree in O(1) while retaining slab and arena backing memory
// for zero-allocation warm reuse.
func (t *ART) Reset() {
	t.root = artNull
	t.count = 0
	t.deadBytes = 0
	t.arena = t.arena[:0]
	t.leaves = t.leaves[:0]
	t.node4s = t.node4s[:0]
	t.node16s = t.node16s[:0]
	t.node48s = t.node48s[:0]
	t.node256 = t.node256[:0]
	t.freeLeaves = t.freeLeaves[:0]
	t.free4 = t.free4[:0]
	t.free16 = t.free16[:0]
	t.free48 = t.free48[:0]
	t.free256 = t.free256[:0]
}

// ArenaBytes returns the current byte length of the contiguous key arena.
func (t *ART) ArenaBytes() int { return len(t.arena) }

func makeLeafRef(idx uint32) uint32 {
	if idx > artIdxMask {
		panic(ErrARTOverflow)
	}
	return artLeafFlag | idx
}

func makeNodeRef(kind, idx uint32) uint32 {
	if idx >= artIdxMask {
		panic(ErrARTOverflow)
	}
	return (kind << artKindShift) | (idx + 1)
}

func refIsLeaf(ref uint32) bool    { return ref&artLeafFlag != 0 }
func refLeafIdx(ref uint32) uint32 { return ref &^ artLeafFlag }
func refNodeKind(ref uint32) uint32 {
	return (ref >> artKindShift) & 3
}
func refNodeIdx(ref uint32) uint32 { return (ref & artIdxMask) - 1 }

// artMatchByte8 returns a word with bit 7 set in every byte lane equal to b.
// Masking x with 0x7F before adding 0x7F prevents inter-byte carry for all
// byte values 0x00..0xFF.
func artMatchByte8(g uint64, b byte) uint64 {
	const (
		loBits uint64 = 0x0101010101010101
		mask7F uint64 = 0x7F7F7F7F7F7F7F7F
	)
	x := g ^ (uint64(b) * loBits)
	return ^(((x & mask7F) + mask7F) | x | mask7F)
}

func (n *artNode16) findSlot(b byte) int {
	cnt := int(n.hdr.count)
	if cnt == 0 {
		return -1
	}
	g0 := binary.LittleEndian.Uint64(n.keys[0:8])
	if m := artMatchByte8(g0, b); m != 0 {
		idx := bits.TrailingZeros64(m) >> 3
		if idx < cnt {
			return idx
		}
		return -1
	}
	if cnt <= 8 {
		return -1
	}
	g1 := binary.LittleEndian.Uint64(n.keys[8:16])
	if m := artMatchByte8(g1, b); m != 0 {
		idx := 8 + (bits.TrailingZeros64(m) >> 3)
		if idx < cnt {
			return idx
		}
	}
	return -1
}

func (t *ART) leafKey(l *artLeaf) []byte {
	return t.arena[l.keyOff : l.keyOff+l.keyLen : l.keyOff+l.keyLen]
}

func (t *ART) allocLeaf(key []byte, val uint64) uint32 {
	if uint64(len(t.arena))+uint64(len(key)) > math.MaxUint32 {
		panic(ErrARTOverflow)
	}
	off := uint32(len(t.arena))
	t.arena = append(t.arena, key...)
	var idx uint32
	if n := len(t.freeLeaves); n > 0 {
		idx = t.freeLeaves[n-1]
		t.freeLeaves = t.freeLeaves[:n-1]
		t.leaves[idx] = artLeaf{val: val, keyOff: off, keyLen: uint32(len(key))}
	} else {
		if len(t.leaves) >= int(artIdxMask) {
			panic(ErrARTOverflow)
		}
		idx = uint32(len(t.leaves))
		t.leaves = append(t.leaves, artLeaf{val: val, keyOff: off, keyLen: uint32(len(key))})
	}
	return makeLeafRef(idx)
}

func (t *ART) freeLeaf(ref uint32) {
	idx := refLeafIdx(ref)
	t.deadBytes += int(t.leaves[idx].keyLen)
	t.leaves[idx] = artLeaf{}
	t.freeLeaves = append(t.freeLeaves, idx)
}

func allocNodeSlot[T any](slab *[]T, free *[]uint32, kind uint32) (uint32, *T) {
	var zero T
	var idx uint32
	if n := len(*free); n > 0 {
		idx = (*free)[n-1]
		*free = (*free)[:n-1]
		(*slab)[idx] = zero
	} else {
		if len(*slab) >= int(artIdxMask) {
			panic(ErrARTOverflow)
		}
		idx = uint32(len(*slab))
		*slab = append(*slab, zero)
	}
	return makeNodeRef(kind, idx), &(*slab)[idx]
}

func (t *ART) allocNode4() (uint32, *artNode4) {
	return allocNodeSlot(&t.node4s, &t.free4, artKindNode4)
}

func (t *ART) allocNode16() (uint32, *artNode16) {
	return allocNodeSlot(&t.node16s, &t.free16, artKindNode16)
}

func (t *ART) allocNode48() (uint32, *artNode48) {
	return allocNodeSlot(&t.node48s, &t.free48, artKindNode48)
}

func (t *ART) allocNode256() (uint32, *artNode256) {
	return allocNodeSlot(&t.node256, &t.free256, artKindNode256)
}

func (t *ART) freeNode(ref uint32) {
	idx := refNodeIdx(ref)
	switch refNodeKind(ref) {
	case artKindNode4:
		t.node4s[idx] = artNode4{}
		t.free4 = append(t.free4, idx)
	case artKindNode16:
		t.node16s[idx] = artNode16{}
		t.free16 = append(t.free16, idx)
	case artKindNode48:
		t.node48s[idx] = artNode48{}
		t.free48 = append(t.free48, idx)
	case artKindNode256:
		t.node256[idx] = artNode256{}
		t.free256 = append(t.free256, idx)
	}
}

func (t *ART) nodeHdr(ref uint32) *artHdr {
	idx := refNodeIdx(ref)
	switch refNodeKind(ref) {
	case artKindNode4:
		return &t.node4s[idx].hdr
	case artKindNode16:
		return &t.node16s[idx].hdr
	case artKindNode48:
		return &t.node48s[idx].hdr
	default:
		return &t.node256[idx].hdr
	}
}

func (t *ART) findChild(ref uint32, b byte) uint32 {
	idx := refNodeIdx(ref)
	switch refNodeKind(ref) {
	case artKindNode4:
		n := &t.node4s[idx]
		cnt := int(n.hdr.count)
		for i := 0; i < cnt; i++ {
			if n.keys[i] == b {
				return n.children[i]
			}
		}
		return artNull
	case artKindNode16:
		n := &t.node16s[idx]
		if pos := n.findSlot(b); pos >= 0 {
			return n.children[pos]
		}
		return artNull
	case artKindNode48:
		n := &t.node48s[idx]
		if slot := n.index[b]; slot != artNode48Empty {
			return n.children[slot-1]
		}
		return artNull
	default:
		return t.node256[idx].children[b]
	}
}

func (t *ART) setChildPtr(ref uint32, b byte, child uint32) {
	idx := refNodeIdx(ref)
	switch refNodeKind(ref) {
	case artKindNode4:
		n := &t.node4s[idx]
		for i := 0; i < int(n.hdr.count); i++ {
			if n.keys[i] == b {
				n.children[i] = child
				return
			}
		}
	case artKindNode16:
		n := &t.node16s[idx]
		if pos := n.findSlot(b); pos >= 0 {
			n.children[pos] = child
		}
	case artKindNode48:
		n := &t.node48s[idx]
		if slot := n.index[b]; slot != artNode48Empty {
			n.children[slot-1] = child
		}
	default:
		t.node256[idx].children[b] = child
	}
}

func (t *ART) addChild(ref uint32, b byte, child uint32) uint32 {
	idx := refNodeIdx(ref)
	switch refNodeKind(ref) {
	case artKindNode4:
		n := &t.node4s[idx]
		cnt := int(n.hdr.count)
		if cnt < 4 {
			pos := cnt
			for pos > 0 && n.keys[pos-1] > b {
				n.keys[pos] = n.keys[pos-1]
				n.children[pos] = n.children[pos-1]
				pos--
			}
			n.keys[pos] = b
			n.children[pos] = child
			n.hdr.count++
			return ref
		}
		newRef, n16 := t.allocNode16()
		n = &t.node4s[idx] // reload after potential slab append
		n16.hdr = n.hdr
		copy(n16.keys[:4], n.keys[:4])
		copy(n16.children[:4], n.children[:4])
		t.freeNode(ref)
		return t.addChild(newRef, b, child)

	case artKindNode16:
		n := &t.node16s[idx]
		cnt := int(n.hdr.count)
		if cnt < 16 {
			pos := cnt
			for pos > 0 && n.keys[pos-1] > b {
				n.keys[pos] = n.keys[pos-1]
				n.children[pos] = n.children[pos-1]
				pos--
			}
			n.keys[pos] = b
			n.children[pos] = child
			n.hdr.count++
			return ref
		}
		newRef, n48 := t.allocNode48()
		n = &t.node16s[idx]
		n48.hdr = n.hdr
		for i := 0; i < 16; i++ {
			n48.index[n.keys[i]] = uint8(i + 1)
			n48.children[i] = n.children[i]
		}
		t.freeNode(ref)
		return t.addChild(newRef, b, child)

	case artKindNode48:
		n := &t.node48s[idx]
		if n.hdr.count < 48 {
			slot := 0
			for slot < 48 && n.children[slot] != artNull {
				slot++
			}
			n.children[slot] = child
			n.index[b] = uint8(slot + 1)
			n.hdr.count++
			return ref
		}
		newRef, n256 := t.allocNode256()
		n = &t.node48s[idx]
		n256.hdr = n.hdr
		for ch := 0; ch < 256; ch++ {
			if slot := n.index[ch]; slot != artNode48Empty {
				n256.children[ch] = n.children[slot-1]
			}
		}
		t.freeNode(ref)
		return t.addChild(newRef, b, child)

	default:
		n := &t.node256[idx]
		n.children[b] = child
		n.hdr.count++
		return ref
	}
}

func (t *ART) removeChild(ref uint32, b byte) uint32 {
	idx := refNodeIdx(ref)
	switch refNodeKind(ref) {
	case artKindNode4:
		n := &t.node4s[idx]
		cnt := int(n.hdr.count)
		pos := -1
		for i := 0; i < cnt; i++ {
			if n.keys[i] == b {
				pos = i
				break
			}
		}
		if pos < 0 {
			return ref
		}
		for i := pos; i < cnt-1; i++ {
			n.keys[i] = n.keys[i+1]
			n.children[i] = n.children[i+1]
		}
		n.keys[cnt-1] = 0
		n.children[cnt-1] = artNull
		n.hdr.count--
		return ref

	case artKindNode16:
		n := &t.node16s[idx]
		pos := n.findSlot(b)
		if pos < 0 {
			return ref
		}
		cnt := int(n.hdr.count)
		for i := pos; i < cnt-1; i++ {
			n.keys[i] = n.keys[i+1]
			n.children[i] = n.children[i+1]
		}
		n.keys[cnt-1] = 0
		n.children[cnt-1] = artNull
		n.hdr.count--
		if n.hdr.count <= 3 {
			newRef, n4 := t.allocNode4()
			n = &t.node16s[idx]
			n4.hdr = n.hdr
			copy(n4.keys[:n.hdr.count], n.keys[:n.hdr.count])
			copy(n4.children[:n.hdr.count], n.children[:n.hdr.count])
			t.freeNode(ref)
			return newRef
		}
		return ref

	case artKindNode48:
		n := &t.node48s[idx]
		slot := n.index[b]
		if slot == artNode48Empty {
			return ref
		}
		n.index[b] = artNode48Empty
		n.children[slot-1] = artNull
		n.hdr.count--
		if n.hdr.count <= 12 {
			newRef, n16 := t.allocNode16()
			n = &t.node48s[idx]
			n16.hdr = n.hdr
			w := 0
			for ch := 0; ch < 256; ch++ {
				if s := n.index[ch]; s != artNode48Empty {
					n16.keys[w] = byte(ch)
					n16.children[w] = n.children[s-1]
					w++
				}
			}
			t.freeNode(ref)
			return newRef
		}
		return ref

	default:
		n := &t.node256[idx]
		if n.children[b] == artNull {
			return ref
		}
		n.children[b] = artNull
		n.hdr.count--
		if n.hdr.count <= 37 {
			newRef, n48 := t.allocNode48()
			n = &t.node256[idx]
			n48.hdr = n.hdr
			w := uint8(0)
			for ch := 0; ch < 256; ch++ {
				if c := n.children[ch]; c != artNull {
					n48.index[ch] = w + 1
					n48.children[w] = c
					w++
				}
			}
			t.freeNode(ref)
			return newRef
		}
		return ref
	}
}

func (t *ART) minLeaf(ref uint32) uint32 {
	for ref != artNull {
		if refIsLeaf(ref) {
			return ref
		}
		hdr := t.nodeHdr(ref)
		if hdr.leaf != artNull {
			return hdr.leaf
		}
		idx := refNodeIdx(ref)
		switch refNodeKind(ref) {
		case artKindNode4:
			ref = t.node4s[idx].children[0]
		case artKindNode16:
			ref = t.node16s[idx].children[0]
		case artKindNode48:
			n := &t.node48s[idx]
			next := artNull
			for ch := 0; ch < 256; ch++ {
				if s := n.index[ch]; s != artNode48Empty {
					next = n.children[s-1]
					break
				}
			}
			ref = next
		default:
			n := &t.node256[idx]
			next := artNull
			for ch := 0; ch < 256; ch++ {
				if n.children[ch] != artNull {
					next = n.children[ch]
					break
				}
			}
			ref = next
		}
	}
	return artNull
}

func (t *ART) prefixMismatch(ref uint32, depth int, key []byte) int {
	hdr := t.nodeHdr(ref)
	pLen := int(hdr.prefixLen)
	if pLen == 0 {
		return 0
	}
	rem := len(key) - depth
	limit := pLen
	if rem < limit {
		limit = rem
	}
	inlineLim := artInlinePrefixCap
	if limit < inlineLim {
		inlineLim = limit
	}
	for i := 0; i < inlineLim; i++ {
		if hdr.prefix[i] != key[depth+i] {
			return i
		}
	}
	if limit > artInlinePrefixCap {
		ml := &t.leaves[refLeafIdx(t.minLeaf(ref))]
		mk := t.leafKey(ml)
		for i := artInlinePrefixCap; i < limit; i++ {
			if mk[depth+i] != key[depth+i] {
				return i
			}
		}
	}
	return limit
}

// Get returns the value associated with key and true if present.
// Uses optimistic prefix matching and verifies the full key once at the leaf.
