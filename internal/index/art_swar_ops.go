package index

import (
	"bytes"
)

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
		kind := refNodeKind(ref)
		var hdr *artHdr
		switch kind {
		case artKindNode4:
			hdr = &t.node4s[idx].hdr
		case artKindNode16:
			hdr = &t.node16s[idx].hdr
		case artKindNode48:
			hdr = &t.node48s[idx].hdr
		default:
			hdr = &t.node256[idx].hdr
		}
		if pLen := int(hdr.prefixLen); pLen > 0 {
			if kLen-depth < pLen {
				return 0, false
			}
			inlineLim := pLen
			if inlineLim > artInlinePrefixCap {
				inlineLim = artInlinePrefixCap
			}
			for i := 0; i < inlineLim; i++ {
				if hdr.prefix[i] != key[depth+i] {
					return 0, false
				}
			}
			depth += pLen
		}
		if depth == kLen {
			if hdr.leaf == artNull {
				return 0, false
			}
			l := &t.leaves[refLeafIdx(hdr.leaf)]
			if int(l.keyLen) == kLen && bytes.Equal(t.arena[l.keyOff:l.keyOff+l.keyLen], key) {
				return l.val, true
			}
			return 0, false
		}
		b := key[depth]
		switch kind {
		case artKindNode4:
			n := &t.node4s[idx]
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
			if pos := n.findSlot(b); pos >= 0 {
				ref = n.children[pos]
			} else {
				return 0, false
			}
		case artKindNode48:
			n := &t.node48s[idx]
			if slot := n.index[b]; slot != artNode48Empty {
				ref = n.children[slot-1]
			} else {
				return 0, false
			}
		default:
			ref = t.node256[idx].children[b]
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
