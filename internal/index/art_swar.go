package index

import (
	"bytes"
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

func (t *ART) allocNode4() (uint32, *artNode4) {
	var idx uint32
	if n := len(t.free4); n > 0 {
		idx = t.free4[n-1]
		t.free4 = t.free4[:n-1]
		t.node4s[idx] = artNode4{}
	} else {
		if len(t.node4s) >= int(artIdxMask) {
			panic(ErrARTOverflow)
		}
		idx = uint32(len(t.node4s))
		t.node4s = append(t.node4s, artNode4{})
	}
	return makeNodeRef(artKindNode4, idx), &t.node4s[idx]
}

func (t *ART) allocNode16() (uint32, *artNode16) {
	var idx uint32
	if n := len(t.free16); n > 0 {
		idx = t.free16[n-1]
		t.free16 = t.free16[:n-1]
		t.node16s[idx] = artNode16{}
	} else {
		if len(t.node16s) >= int(artIdxMask) {
			panic(ErrARTOverflow)
		}
		idx = uint32(len(t.node16s))
		t.node16s = append(t.node16s, artNode16{})
	}
	return makeNodeRef(artKindNode16, idx), &t.node16s[idx]
}

func (t *ART) allocNode48() (uint32, *artNode48) {
	var idx uint32
	if n := len(t.free48); n > 0 {
		idx = t.free48[n-1]
		t.free48 = t.free48[:n-1]
		t.node48s[idx] = artNode48{}
	} else {
		if len(t.node48s) >= int(artIdxMask) {
			panic(ErrARTOverflow)
		}
		idx = uint32(len(t.node48s))
		t.node48s = append(t.node48s, artNode48{})
	}
	return makeNodeRef(artKindNode48, idx), &t.node48s[idx]
}

func (t *ART) allocNode256() (uint32, *artNode256) {
	var idx uint32
	if n := len(t.free256); n > 0 {
		idx = t.free256[n-1]
		t.free256 = t.free256[:n-1]
		t.node256[idx] = artNode256{}
	} else {
		if len(t.node256) >= int(artIdxMask) {
			panic(ErrARTOverflow)
		}
		idx = uint32(len(t.node256))
		t.node256 = append(t.node256, artNode256{})
	}
	return makeNodeRef(artKindNode256, idx), &t.node256[idx]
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
func (t *ART) Get(key []byte) (uint64, bool) {
	ref := t.root
	depth := 0
	kLen := len(key)
	for ref != artNull {
		if refIsLeaf(ref) {
			l := &t.leaves[refLeafIdx(ref)]
			if int(l.keyLen) == kLen && bytes.Equal(t.arena[l.keyOff:l.keyOff+l.keyLen], key) {
				return l.val, true
			}
			return 0, false
		}
		idx := refNodeIdx(ref)
		switch refNodeKind(ref) {
		case artKindNode4:
			n := &t.node4s[idx]
			if pLen := int(n.hdr.prefixLen); pLen > 0 {
				if kLen-depth < pLen {
					return 0, false
				}
				inlineLim := pLen
				if inlineLim > artInlinePrefixCap {
					inlineLim = artInlinePrefixCap
				}
				for i := 0; i < inlineLim; i++ {
					if n.hdr.prefix[i] != key[depth+i] {
						return 0, false
					}
				}
				depth += pLen
			}
			if depth == kLen {
				if n.hdr.leaf == artNull {
					return 0, false
				}
				l := &t.leaves[refLeafIdx(n.hdr.leaf)]
				if int(l.keyLen) == kLen && bytes.Equal(t.arena[l.keyOff:l.keyOff+l.keyLen], key) {
					return l.val, true
				}
				return 0, false
			}
			b := key[depth]
			cnt := int(n.hdr.count)
			ref = artNull
			for i := 0; i < cnt; i++ {
				if n.keys[i] == b {
					ref = n.children[i]
					break
				}
			}
		case artKindNode16:
			n := &t.node16s[idx]
			if pLen := int(n.hdr.prefixLen); pLen > 0 {
				if kLen-depth < pLen {
					return 0, false
				}
				inlineLim := pLen
				if inlineLim > artInlinePrefixCap {
					inlineLim = artInlinePrefixCap
				}
				for i := 0; i < inlineLim; i++ {
					if n.hdr.prefix[i] != key[depth+i] {
						return 0, false
					}
				}
				depth += pLen
			}
			if depth == kLen {
				if n.hdr.leaf == artNull {
					return 0, false
				}
				l := &t.leaves[refLeafIdx(n.hdr.leaf)]
				if int(l.keyLen) == kLen && bytes.Equal(t.arena[l.keyOff:l.keyOff+l.keyLen], key) {
					return l.val, true
				}
				return 0, false
			}
			if pos := n.findSlot(key[depth]); pos >= 0 {
				ref = n.children[pos]
			} else {
				return 0, false
			}
		case artKindNode48:
			n := &t.node48s[idx]
			if pLen := int(n.hdr.prefixLen); pLen > 0 {
				if kLen-depth < pLen {
					return 0, false
				}
				inlineLim := pLen
				if inlineLim > artInlinePrefixCap {
					inlineLim = artInlinePrefixCap
				}
				for i := 0; i < inlineLim; i++ {
					if n.hdr.prefix[i] != key[depth+i] {
						return 0, false
					}
				}
				depth += pLen
			}
			if depth == kLen {
				if n.hdr.leaf == artNull {
					return 0, false
				}
				l := &t.leaves[refLeafIdx(n.hdr.leaf)]
				if int(l.keyLen) == kLen && bytes.Equal(t.arena[l.keyOff:l.keyOff+l.keyLen], key) {
					return l.val, true
				}
				return 0, false
			}
			if slot := n.index[key[depth]]; slot != artNode48Empty {
				ref = n.children[slot-1]
			} else {
				return 0, false
			}
		default:
			n := &t.node256[idx]
			if pLen := int(n.hdr.prefixLen); pLen > 0 {
				if kLen-depth < pLen {
					return 0, false
				}
				inlineLim := pLen
				if inlineLim > artInlinePrefixCap {
					inlineLim = artInlinePrefixCap
				}
				for i := 0; i < inlineLim; i++ {
					if n.hdr.prefix[i] != key[depth+i] {
						return 0, false
					}
				}
				depth += pLen
			}
			if depth == kLen {
				if n.hdr.leaf == artNull {
					return 0, false
				}
				l := &t.leaves[refLeafIdx(n.hdr.leaf)]
				if int(l.keyLen) == kLen && bytes.Equal(t.arena[l.keyOff:l.keyOff+l.keyLen], key) {
					return l.val, true
				}
				return 0, false
			}
			ref = n.children[key[depth]]
		}
		depth++
	}
	return 0, false
}

// Put inserts key with val or updates val in place if key already exists.
// Returns the previous value and true if key was replaced.
func (t *ART) Put(key []byte, val uint64) (prev uint64, replaced bool) {
	if t.root == artNull {
		t.root = t.allocLeaf(key, val)
		t.count = 1
		return 0, false
	}
	t.root, prev, replaced = t.putRec(t.root, key, val, 0)
	if !replaced {
		t.count++
	}
	return prev, replaced
}

func (t *ART) putRec(ref uint32, key []byte, val uint64, depth int) (newRef uint32, prev uint64, replaced bool) {
	if refIsLeaf(ref) {
		lIdx := refLeafIdx(ref)
		l := &t.leaves[lIdx]
		ek := t.leafKey(l)
		if bytes.Equal(ek, key) {
			prev = l.val
			l.val = val
			return ref, prev, true
		}
		// Compute longest common prefix starting at depth.
		maxLCP := len(ek) - depth
		if rem := len(key) - depth; rem < maxLCP {
			maxLCP = rem
		}
		lcp := 0
		for lcp < maxLCP && ek[depth+lcp] == key[depth+lcp] {
			lcp++
		}
		// Copy prefix bytes before allocNode4/allocLeaf may grow slices.
		var pfx [artInlinePrefixCap]byte
		pfxCopy := lcp
		if pfxCopy > artInlinePrefixCap {
			pfxCopy = artInlinePrefixCap
		}
		copy(pfx[:pfxCopy], key[depth:depth+pfxCopy])

		var oldEdge, newEdge byte
		hasOld := depth+lcp < len(ek)
		if hasOld {
			oldEdge = ek[depth+lcp]
		}
		hasNew := depth+lcp < len(key)
		if hasNew {
			newEdge = key[depth+lcp]
		}

		leafRef := t.allocLeaf(key, val)
		nodeRef, n4 := t.allocNode4()
		n4.hdr.prefixLen = uint32(lcp)
		n4.hdr.prefix = pfx
		if hasOld {
			nodeRef = t.addChild(nodeRef, oldEdge, ref)
		} else {
			n4.hdr.leaf = ref
		}
		if hasNew {
			nodeRef = t.addChild(nodeRef, newEdge, leafRef)
		} else {
			t.nodeHdr(nodeRef).leaf = leafRef
		}
		return nodeRef, 0, false
	}

	hdr := t.nodeHdr(ref)
	pLen := int(hdr.prefixLen)
	mismatch := t.prefixMismatch(ref, depth, key)
	if mismatch < pLen {
		// Need exact old prefix byte at mismatch (may lie past inline prefix).
		var oldEdge byte
		if mismatch < artInlinePrefixCap {
			oldEdge = hdr.prefix[mismatch]
		} else {
			ml := &t.leaves[refLeafIdx(t.minLeaf(ref))]
			oldEdge = t.leafKey(ml)[depth+mismatch]
		}
		var newPrefix [artInlinePrefixCap]byte
		copyLen := mismatch
		if copyLen > artInlinePrefixCap {
			copyLen = artInlinePrefixCap
		}
		copy(newPrefix[:copyLen], key[depth:depth+copyLen])

		// Capture remaining suffix of existing node's prefix before allocNode4.
		remLen := pLen - mismatch - 1
		var remPrefix [artInlinePrefixCap]byte
		if remLen > 0 {
			rCopy := remLen
			if rCopy > artInlinePrefixCap {
				rCopy = artInlinePrefixCap
			}
			ml := &t.leaves[refLeafIdx(t.minLeaf(ref))]
			mk := t.leafKey(ml)
			copy(remPrefix[:rCopy], mk[depth+mismatch+1:depth+mismatch+1+rCopy])
		}

		hdr = t.nodeHdr(ref)
		hdr.prefixLen = uint32(remLen)
		hdr.prefix = remPrefix

		newNodeRef, n4 := t.allocNode4()
		n4.hdr.prefixLen = uint32(mismatch)
		n4.hdr.prefix = newPrefix
		newNodeRef = t.addChild(newNodeRef, oldEdge, ref)
		leafRef := t.allocLeaf(key, val)
		if depth+mismatch == len(key) {
			t.nodeHdr(newNodeRef).leaf = leafRef
		} else {
			newNodeRef = t.addChild(newNodeRef, key[depth+mismatch], leafRef)
		}
		return newNodeRef, 0, false
	}

	depth += pLen
	if depth == len(key) {
		hdr = t.nodeHdr(ref)
		if hdr.leaf != artNull {
			l := &t.leaves[refLeafIdx(hdr.leaf)]
			prev = l.val
			l.val = val
			return ref, prev, true
		}
		leafRef := t.allocLeaf(key, val)
		t.nodeHdr(ref).leaf = leafRef
		return ref, 0, false
	}

	b := key[depth]
	child := t.findChild(ref, b)
	if child == artNull {
		leafRef := t.allocLeaf(key, val)
		return t.addChild(ref, b, leafRef), 0, false
	}
	newChild, prev, replaced := t.putRec(child, key, val, depth+1)
	if newChild != child {
		t.setChildPtr(ref, b, newChild)
	}
	return ref, prev, replaced
}

// Delete removes key from the tree, returning its previous value and true if
// it existed. Collapses single-child internal nodes and shrinks node widths.
func (t *ART) Delete(key []byte) (val uint64, deleted bool) {
	if t.root == artNull {
		return 0, false
	}
	t.root, val, deleted = t.delRec(t.root, key, 0)
	if deleted {
		t.count--
		if t.count == 0 {
			t.Reset()
		}
	}
	return val, deleted
}

func (t *ART) delRec(ref uint32, key []byte, depth int) (newRef uint32, val uint64, deleted bool) {
	if refIsLeaf(ref) {
		l := &t.leaves[refLeafIdx(ref)]
		if bytes.Equal(t.leafKey(l), key) {
			val = l.val
			t.freeLeaf(ref)
			return artNull, val, true
		}
		return ref, 0, false
	}

	hdr := t.nodeHdr(ref)
	pLen := int(hdr.prefixLen)
	if t.prefixMismatch(ref, depth, key) < pLen {
		return ref, 0, false
	}
	nextDepth := depth + pLen
	if nextDepth == len(key) {
		if hdr.leaf == artNull {
			return ref, 0, false
		}
		l := &t.leaves[refLeafIdx(hdr.leaf)]
		val = l.val
		t.freeLeaf(hdr.leaf)
		hdr.leaf = artNull
		return t.collapseIfNeeded(ref, depth), val, true
	}

	b := key[nextDepth]
	child := t.findChild(ref, b)
	if child == artNull {
		return ref, 0, false
	}
	newChild, val, deleted := t.delRec(child, key, nextDepth+1)
	if !deleted {
		return ref, 0, false
	}
	if newChild == artNull {
		ref = t.removeChild(ref, b)
		ref = t.collapseIfNeeded(ref, depth)
	} else if newChild != child {
		t.setChildPtr(ref, b, newChild)
	}
	return ref, val, true
}

func (t *ART) collapseIfNeeded(ref uint32, depth int) uint32 {
	if refIsLeaf(ref) || refNodeKind(ref) != artKindNode4 {
		return ref
	}
	n := &t.node4s[refNodeIdx(ref)]
	if n.hdr.count == 0 {
		leaf := n.hdr.leaf
		t.freeNode(ref)
		return leaf
	}
	if n.hdr.count == 1 && n.hdr.leaf == artNull {
		child := n.children[0]
		parentPfxLen := n.hdr.prefixLen
		t.freeNode(ref)
		if refIsLeaf(child) {
			return child
		}
		chHdr := t.nodeHdr(child)
		newPfxLen := chHdr.prefixLen + parentPfxLen + 1
		chHdr.prefixLen = newPfxLen
		// Refresh inline prefix bytes from minLeaf(child) at parent depth.
		ml := &t.leaves[refLeafIdx(t.minLeaf(child))]
		mk := t.leafKey(ml)
		copyLen := int(newPfxLen)
		if copyLen > artInlinePrefixCap {
			copyLen = artInlinePrefixCap
		}
		clear(chHdr.prefix[:])
		copy(chHdr.prefix[:copyLen], mk[depth:depth+copyLen])
		return child
	}
	return ref
}

func (t *ART) prefixCompare(ref uint32, depth int, target []byte) int {
	hdr := t.nodeHdr(ref)
	pLen := int(hdr.prefixLen)
	if pLen == 0 {
		return 0
	}
	rem := len(target) - depth
	limit := pLen
	if rem < limit {
		limit = rem
	}
	inlineLim := artInlinePrefixCap
	if limit < inlineLim {
		inlineLim = limit
	}
	for i := 0; i < inlineLim; i++ {
		pb := hdr.prefix[i]
		tb := target[depth+i]
		if pb < tb {
			return -1
		}
		if pb > tb {
			return 1
		}
	}
	if limit > artInlinePrefixCap {
		ml := &t.leaves[refLeafIdx(t.minLeaf(ref))]
		mk := t.leafKey(ml)
		for i := artInlinePrefixCap; i < limit; i++ {
			pb := mk[depth+i]
			tb := target[depth+i]
			if pb < tb {
				return -1
			}
			if pb > tb {
				return 1
			}
		}
	}
	if rem < pLen {
		// target is a strict prefix of this node's prefix, so node > target.
		return 1
	}
	return 0
}

// SeekGE returns the lexicographically smallest key >= target, its value, and
// true. The returned slice aliases the internal arena and is valid until a
// mutating Reset.
func (t *ART) SeekGE(target []byte) (foundKey []byte, val uint64, ok bool) {
	ref := t.seekGERef(t.root, 0, target)
	if ref == artNull {
		return nil, 0, false
	}
	l := &t.leaves[refLeafIdx(ref)]
	return t.leafKey(l), l.val, true
}

func (t *ART) seekGERef(ref uint32, depth int, target []byte) uint32 {
	if ref == artNull {
		return artNull
	}
	if refIsLeaf(ref) {
		l := &t.leaves[refLeafIdx(ref)]
		if bytes.Compare(t.leafKey(l), target) >= 0 {
			return ref
		}
		return artNull
	}
	cmp := t.prefixCompare(ref, depth, target)
	if cmp < 0 {
		return artNull
	}
	if cmp > 0 {
		return t.minLeaf(ref)
	}
	hdr := t.nodeHdr(ref)
	nd := depth + int(hdr.prefixLen)
	if nd == len(target) {
		return t.minLeaf(ref)
	}
	b := target[nd]
	idx := refNodeIdx(ref)
	switch refNodeKind(ref) {
	case artKindNode4:
		n := &t.node4s[idx]
		cnt := int(n.hdr.count)
		for i := 0; i < cnt; i++ {
			k := n.keys[i]
			if k < b {
				continue
			}
			if k == b {
				if res := t.seekGERef(n.children[i], nd+1, target); res != artNull {
					return res
				}
				continue
			}
			return t.minLeaf(n.children[i])
		}
		return artNull

	case artKindNode16:
		n := &t.node16s[idx]
		cnt := int(n.hdr.count)
		for i := 0; i < cnt; i++ {
			k := n.keys[i]
			if k < b {
				continue
			}
			if k == b {
				if res := t.seekGERef(n.children[i], nd+1, target); res != artNull {
					return res
				}
				continue
			}
			return t.minLeaf(n.children[i])
		}
		return artNull

	case artKindNode48:
		n := &t.node48s[idx]
		if s := n.index[b]; s != artNode48Empty {
			if res := t.seekGERef(n.children[s-1], nd+1, target); res != artNull {
				return res
			}
		}
		for ch := int(b) + 1; ch < 256; ch++ {
			if s := n.index[ch]; s != artNode48Empty {
				return t.minLeaf(n.children[s-1])
			}
		}
		return artNull

	default:
		n := &t.node256[idx]
		if c := n.children[b]; c != artNull {
			if res := t.seekGERef(c, nd+1, target); res != artNull {
				return res
			}
		}
		for ch := int(b) + 1; ch < 256; ch++ {
			if c := n.children[ch]; c != artNull {
				return t.minLeaf(c)
			}
		}
		return artNull
	}
}

// RangeScan invokes fn in ascending lexicographic byte order for every key
// satisfying lo <= key <= hi (nil lo means unbounded low; nil hi means
// unbounded high). Stops when fn returns false. Key slices alias the internal
// arena and perform zero heap allocations.
func (t *ART) RangeScan(lo, hi []byte, fn func(key []byte, val uint64) bool) {
	if t.root == artNull {
		return
	}
	if lo != nil && hi != nil && bytes.Compare(lo, hi) > 0 {
		return
	}
	t.rangeRec(t.root, 0, lo, hi, lo != nil, hi != nil, fn)
}

func (t *ART) rangeRec(ref uint32, depth int, lo, hi []byte, checkLo, checkHi bool, fn func(key []byte, val uint64) bool) bool {
	if ref == artNull {
		return true
	}
	if refIsLeaf(ref) {
		l := &t.leaves[refLeafIdx(ref)]
		k := t.leafKey(l)
		if checkLo && bytes.Compare(k, lo) < 0 {
			return true
		}
		if checkHi && bytes.Compare(k, hi) > 0 {
			return false
		}
		return fn(k, l.val)
	}

	if checkLo {
		cmp := t.prefixCompare(ref, depth, lo)
		if cmp < 0 {
			return true
		}
		if cmp > 0 {
			checkLo = false
		}
	}
	if checkHi {
		cmp := t.prefixCompare(ref, depth, hi)
		if cmp > 0 {
			return false
		}
		if cmp < 0 {
			checkHi = false
		}
	}

	hdr := t.nodeHdr(ref)
	nd := depth + int(hdr.prefixLen)
	if hdr.leaf != artNull {
		l := &t.leaves[refLeafIdx(hdr.leaf)]
		k := t.leafKey(l)
		okLo := !checkLo || bytes.Compare(k, lo) >= 0
		if checkHi && bytes.Compare(k, hi) > 0 {
			return false
		}
		if okLo && !fn(k, l.val) {
			return false
		}
	}

	minCh := 0
	if checkLo {
		if nd < len(lo) {
			minCh = int(lo[nd])
		} else {
			checkLo = false
		}
	}
	maxCh := 255
	if checkHi {
		if nd < len(hi) {
			maxCh = int(hi[nd])
		} else {
			// hi ended at this node, so all strict children are > hi.
			return false
		}
	}

	idx := refNodeIdx(ref)
	switch refNodeKind(ref) {
	case artKindNode4:
		n := &t.node4s[idx]
		cnt := int(n.hdr.count)
		for i := 0; i < cnt; i++ {
			ch := int(n.keys[i])
			if ch < minCh {
				continue
			}
			if ch > maxCh {
				break
			}
			cLo := checkLo && ch == minCh
			cHi := checkHi && ch == maxCh
			if !t.rangeRec(n.children[i], nd+1, lo, hi, cLo, cHi, fn) {
				return false
			}
		}
		return true

	case artKindNode16:
		n := &t.node16s[idx]
		cnt := int(n.hdr.count)
		for i := 0; i < cnt; i++ {
			ch := int(n.keys[i])
			if ch < minCh {
				continue
			}
			if ch > maxCh {
				break
			}
			cLo := checkLo && ch == minCh
			cHi := checkHi && ch == maxCh
			if !t.rangeRec(n.children[i], nd+1, lo, hi, cLo, cHi, fn) {
				return false
			}
		}
		return true

	case artKindNode48:
		n := &t.node48s[idx]
		for ch := minCh; ch <= maxCh; ch++ {
			s := n.index[ch]
			if s == artNode48Empty {
				continue
			}
			cLo := checkLo && ch == minCh
			cHi := checkHi && ch == maxCh
			if !t.rangeRec(n.children[s-1], nd+1, lo, hi, cLo, cHi, fn) {
				return false
			}
		}
		return true

	default:
		n := &t.node256[idx]
		for ch := minCh; ch <= maxCh; ch++ {
			c := n.children[ch]
			if c == artNull {
				continue
			}
			cLo := checkLo && ch == minCh
			cHi := checkHi && ch == maxCh
			if !t.rangeRec(c, nd+1, lo, hi, cLo, cHi, fn) {
				return false
			}
		}
		return true
	}
}
