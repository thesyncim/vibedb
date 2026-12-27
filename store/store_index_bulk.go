package store

import (
	"cmp"
	"math/bits"
	"slices"
)

type storeIndexBulkNode struct {
	chunk uint32
	next  uint32 // 1-based index into nodes (0 = end)
	mask  uint64
}

type storeIndexBulkGroup struct {
	hash  uint64
	head  uint32 // 1-based index into nodes
	tail  uint32 // 1-based index into nodes
	count uint32
	_     uint32
}

// storeIndexBulkMap is a pointer-free open-addressed hash table that groups
// backfill postings by tuple hash in O(1) per entry while preserving ascending
// chunk order per group, avoiding Go maps, per-hash slices, and O(N log N)
// sorting over all entries.
type storeIndexBulkMap struct {
	slots  []uint32 // 1-based index into groups (0 = empty)
	groups []storeIndexBulkGroup
	nodes  []storeIndexBulkNode
}

func (m *storeIndexBulkMap) reserve(entries int) {
	if entries <= 0 {
		return
	}
	if cap(m.nodes) < entries {
		m.nodes = make([]storeIndexBulkNode, 0, entries)
	}
	if len(m.slots) == 0 {
		size := 64
		for size < entries*2 && size < 1<<18 {
			size <<= 1
		}
		m.slots = make([]uint32, size)
		m.groups = make([]storeIndexBulkGroup, 0, min(entries, size/2))
	}
}

func (m *storeIndexBulkMap) grow() {
	size := len(m.slots) * 2
	if size == 0 {
		size = 64
	}
	slots := make([]uint32, size)
	mask := uint64(size - 1)
	for i := range m.groups {
		pos := m.groups[i].hash & mask
		for slots[pos] != 0 {
			pos = (pos + 1) & mask
		}
		slots[pos] = uint32(i + 1)
	}
	m.slots = slots
}

func (m *storeIndexBulkMap) add(hash uint64, chunk uint32, mask uint64) {
	if len(m.groups)*2 >= len(m.slots) {
		m.grow()
	}
	nodeIdx := uint32(len(m.nodes) + 1)
	m.nodes = append(m.nodes, storeIndexBulkNode{chunk: chunk, mask: mask})
	slotMask := uint64(len(m.slots) - 1)
	pos := hash & slotMask
	for {
		ref := m.slots[pos]
		if ref == 0 {
			m.groups = append(m.groups, storeIndexBulkGroup{
				hash:  hash,
				head:  nodeIdx,
				tail:  nodeIdx,
				count: 1,
			})
			m.slots[pos] = uint32(len(m.groups))
			return
		}
		g := &m.groups[ref-1]
		if g.hash == hash {
			m.nodes[g.tail-1].next = nodeIdx
			g.tail = nodeIdx
			g.count++
			return
		}
		pos = (pos + 1) & slotMask
	}
}

// storeIndexApplyBulkMap merges all grouped backfill postings into root while
// cloning each touched HAMT node at most once per batch. Untouched subtrees
// remain shared with older snapshots.
func storeIndexApplyBulkMap(root *storeIndexPostingNode, m *storeIndexBulkMap) *storeIndexPostingNode {
	if len(m.groups) == 0 {
		return root
	}
	slices.SortFunc(m.groups, func(a, b storeIndexBulkGroup) int {
		// The trie consumes low radix digits first.
		return cmp.Compare(bits.Reverse64(a.hash), bits.Reverse64(b.hash))
	})
	var stack [MaxChunkDocuments]storeIndexChunkMask
	scratch := stack[:0]
	return storeIndexPostingMergeBulk(root, m.groups, m.nodes, 0, &scratch)
}

func storeIndexBulkLeaf(
	g storeIndexBulkGroup,
	nodes []storeIndexBulkNode,
	existing *storeIndexPostingLeaf,
	scratch *[]storeIndexChunkMask,
) *storeIndexPostingLeaf {
	if existing == nil && g.count <= storeIndexInlineMasks {
		var masks storeIndexMasks
		masks.n = uint8(g.count)
		idx := 0
		for cur := g.head; cur != 0; cur = nodes[cur-1].next {
			n := nodes[cur-1]
			masks.chunks[idx] = n.chunk
			masks.masks[idx] = n.mask
			idx++
		}
		return &storeIndexPostingLeaf{hash: g.hash, masks: masks}
	}
	s := (*scratch)[:0]
	if cap(s) < int(g.count) {
		s = make([]storeIndexChunkMask, 0, int(g.count))
	}
	for cur := g.head; cur != 0; cur = nodes[cur-1].next {
		n := nodes[cur-1]
		s = append(s, storeIndexChunkMask{chunk: n.chunk, mask: n.mask})
	}
	*scratch = s
	if existing != nil {
		return &storeIndexPostingLeaf{hash: g.hash, masks: storeIndexMergeBulkMasks(existing.masks, s)}
	}
	return &storeIndexPostingLeaf{hash: g.hash, masks: storeIndexMasksFromSorted(s)}
}

func storeIndexPostingMergeBulk(
	root *storeIndexPostingNode,
	groups []storeIndexBulkGroup,
	nodes []storeIndexBulkNode,
	shift uint,
	scratch *[]storeIndexChunkMask,
) *storeIndexPostingNode {
	if len(groups) == 0 {
		return root
	}
	out := new(storeIndexPostingNode)
	if root != nil {
		*out = *root
	}
	storeIndexPostingMergeBulkInto(out, groups, nodes, shift, scratch)
	return out
}

func storeIndexPostingMergeBulkInto(
	out *storeIndexPostingNode,
	groups []storeIndexBulkGroup,
	nodes []storeIndexBulkNode,
	shift uint,
	scratch *[]storeIndexChunkMask,
) {
	nextShift := shift + storeIndexTrieBits
	for first := 0; first < len(groups); {
		i := (groups[first].hash >> shift) & storeIndexTrieMask
		last := first + 1
		for last < len(groups) && (groups[last].hash>>shift)&storeIndexTrieMask == i {
			last++
		}
		slot := out.slots[i]
		if last-first == 1 {
			g := groups[first]
			if slot.child != nil {
				slot.child = storeIndexPostingMergeBulk(slot.child, groups[first:last], nodes, nextShift, scratch)
			} else if slot.leaf == nil {
				slot.leaf = storeIndexBulkLeaf(g, nodes, nil, scratch)
			} else if slot.leaf.hash == g.hash {
				slot.leaf = storeIndexBulkLeaf(g, nodes, slot.leaf, scratch)
			} else {
				slot.child = storeIndexPostingSplit(nextShift, slot.leaf, storeIndexBulkLeaf(g, nodes, nil, scratch))
				slot.leaf = nil
			}
		} else if slot.child != nil {
			slot.child = storeIndexPostingMergeBulk(slot.child, groups[first:last], nodes, nextShift, scratch)
		} else if slot.leaf == nil {
			slot.child = storeIndexPostingMergeBulk(nil, groups[first:last], nodes, nextShift, scratch)
		} else {
			existing := slot.leaf
			seed := new(storeIndexPostingNode)
			seed.slots[(existing.hash>>nextShift)&storeIndexTrieMask].leaf = existing
			storeIndexPostingMergeBulkInto(seed, groups[first:last], nodes, nextShift, scratch)
			slot.child = seed
			slot.leaf = nil
		}
		out.slots[i] = slot
		first = last
	}
}

// storeIndexMergeBulkMasks merges an ordered backfill suffix into one current
// posting directly in the persistent radix tree without allocating an
// intermediate merged slice. Untouched subtrees of current are shared directly
// by pointer; touched nodes are path-copied.
// Provenance: ALGO-ROARING-001.
func storeIndexMergeBulkMasks(current storeIndexMasks, changes []storeIndexChunkMask) storeIndexMasks {
	if len(changes) == 0 {
		return current
	}
	if current.wide.root != nil {
		return storeIndexMasks{wide: current.wide.mergeSorted(changes)}
	}
	if current.n == 0 {
		return storeIndexMasksFromSorted(changes)
	}
	n := int(current.n) + len(changes)
	if n <= MaxChunkDocuments {
		var local [MaxChunkDocuments]storeIndexChunkMask
		out := local[:0]
		left, right := 0, 0
		leftN := int(current.n)
		for left < leftN && right < len(changes) {
			lc, rc := current.chunks[left], changes[right].chunk
			switch {
			case lc < rc:
				out = append(out, storeIndexChunkMask{chunk: lc, mask: current.masks[left]})
				left++
			case lc > rc:
				out = append(out, changes[right])
				right++
			default:
				out = append(out, storeIndexChunkMask{chunk: lc, mask: current.masks[left] | changes[right].mask})
				left++
				right++
			}
		}
		for ; left < leftN; left++ {
			out = append(out, storeIndexChunkMask{chunk: current.chunks[left], mask: current.masks[left]})
		}
		out = append(out, changes[right:]...)
		return storeIndexMasksFromSorted(out)
	}
	v := storeIndexMaskVector{}.mergeSorted(changes)
	// v is freshly constructed and unshared, so apply inline entries in place
	// rather than path-copying the brand-new branches and leaves a second time.
	for i := 0; i < int(current.n); i++ {
		v = v.setFresh(current.chunks[i], current.masks[i])
	}
	return storeIndexMasks{wide: v}
}
