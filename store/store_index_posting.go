package store

// A separate persistent HAMT maps a composite scalar fingerprint to its
// posting. Fingerprints are candidate routing only: a full-hash collision
// deliberately shares one posting and the lookup's exact JSON recheck removes
// false positives. That removes stored composite-key copies without weakening
// correctness.
type storeIndexPostingLeaf struct {
	hash  uint64
	masks storeIndexMasks
}

type storeIndexPostingSlot struct {
	child *storeIndexPostingNode
	leaf  *storeIndexPostingLeaf
}

const (
	storeIndexTrieBits = 4
	storeIndexTrieMask = (1 << storeIndexTrieBits) - 1
)

type storeIndexPostingNode struct {
	slots [1 << storeIndexTrieBits]storeIndexPostingSlot
}

func storeIndexPostingLookup(root *storeIndexPostingNode, hash uint64) (storeIndexMasks, bool) {
	for shift := uint(0); root != nil; shift += storeIndexTrieBits {
		slot := root.slots[(hash>>shift)&storeIndexTrieMask]
		if slot.leaf != nil {
			if slot.leaf.hash == hash {
				return slot.leaf.masks, true
			}
			return storeIndexMasks{}, false
		}
		root = slot.child
	}
	return storeIndexMasks{}, false
}

func storeIndexPostingSetMask(root *storeIndexPostingNode, hash uint64, chunk uint32, change uint64, present bool) *storeIndexPostingNode {
	masks, _ := storeIndexPostingLookup(root, hash)
	if present {
		masks = masks.update(chunk, change, 0)
	} else {
		masks = masks.update(chunk, 0, change)
	}
	if masks.empty() {
		return storeIndexPostingDelete(root, 0, hash)
	}
	return storeIndexPostingInsert(root, 0, &storeIndexPostingLeaf{hash: hash, masks: masks})
}

// storeIndexPostingUpdatePair applies one delete/update on oldHash and one
// insert/update on nextHash (with oldHash != nextHash) in a single path-copy
// pass, avoiding allocating and immediately discarding an intermediate root
// node on every indexed column update.
func storeIndexPostingUpdatePair(
	root *storeIndexPostingNode,
	shift uint,
	oldHash uint64, oldLeaf *storeIndexPostingLeaf,
	nextHash uint64, nextLeaf *storeIndexPostingLeaf,
) *storeIndexPostingNode {
	i1 := (oldHash >> shift) & storeIndexTrieMask
	i2 := (nextHash >> shift) & storeIndexTrieMask
	if i1 != i2 {
		var out storeIndexPostingNode
		if root != nil {
			out = *root
		}
		out.slots[i1] = storeIndexPostingApplySlot(out.slots[i1], shift+storeIndexTrieBits, oldHash, oldLeaf)
		out.slots[i2] = storeIndexPostingApplySlot(out.slots[i2], shift+storeIndexTrieBits, nextHash, nextLeaf)
		if oldLeaf == nil && nextLeaf == nil && storeIndexPostingNodeEmpty(&out) {
			return nil
		}
		return &out
	}
	if oldLeaf == nil {
		root = storeIndexPostingDelete(root, shift, oldHash)
	} else {
		root = storeIndexPostingInsert(root, shift, oldLeaf)
	}
	if nextLeaf == nil {
		return storeIndexPostingDelete(root, shift, nextHash)
	}
	return storeIndexPostingInsert(root, shift, nextLeaf)
}

func storeIndexPostingApplySlot(slot storeIndexPostingSlot, nextShift uint, hash uint64, leaf *storeIndexPostingLeaf) storeIndexPostingSlot {
	if leaf == nil {
		if slot.child != nil {
			next := storeIndexPostingDelete(slot.child, nextShift, hash)
			if next == slot.child {
				return slot
			}
			slot.child = next
			if single, ok := storeIndexPostingSingleton(next); ok {
				return storeIndexPostingSlot{leaf: single}
			}
			return slot
		}
		if slot.leaf != nil && slot.leaf.hash == hash {
			slot.leaf = nil
		}
		return slot
	}
	if slot.child != nil {
		slot.child = storeIndexPostingInsert(slot.child, nextShift, leaf)
		return slot
	}
	if slot.leaf == nil || slot.leaf.hash == hash {
		slot.leaf = leaf
		return slot
	}
	return storeIndexPostingSlot{child: storeIndexPostingSplit(nextShift, slot.leaf, leaf)}
}

// storeIndexPostingSplit creates the minimal subtree separating two distinct
// leaves without allocating and immediately re-copying intermediate nodes.
func storeIndexPostingSplit(shift uint, a, b *storeIndexPostingLeaf) *storeIndexPostingNode {
	node := new(storeIndexPostingNode)
	ia := (a.hash >> shift) & storeIndexTrieMask
	ib := (b.hash >> shift) & storeIndexTrieMask
	if ia != ib {
		node.slots[ia].leaf = a
		node.slots[ib].leaf = b
		return node
	}
	node.slots[ia].child = storeIndexPostingSplit(shift+storeIndexTrieBits, a, b)
	return node
}

func storeIndexPostingInsert(root *storeIndexPostingNode, shift uint, add *storeIndexPostingLeaf) *storeIndexPostingNode {
	var out storeIndexPostingNode
	if root != nil {
		out = *root
	}
	i := (add.hash >> shift) & storeIndexTrieMask
	slot := out.slots[i]
	if slot.child != nil {
		slot.child = storeIndexPostingInsert(slot.child, shift+storeIndexTrieBits, add)
		out.slots[i] = slot
		return &out
	}
	if slot.leaf == nil || slot.leaf.hash == add.hash {
		slot.leaf = add
		out.slots[i] = slot
		return &out
	}
	out.slots[i] = storeIndexPostingSlot{child: storeIndexPostingSplit(shift+storeIndexTrieBits, slot.leaf, add)}
	return &out
}

func storeIndexPostingDelete(root *storeIndexPostingNode, shift uint, hash uint64) *storeIndexPostingNode {
	if root == nil {
		return nil
	}
	i := (hash >> shift) & storeIndexTrieMask
	slot := root.slots[i]
	if slot.child != nil {
		next := storeIndexPostingDelete(slot.child, shift+storeIndexTrieBits, hash)
		if next == slot.child {
			return root
		}
		slot.child = next
		if leaf, ok := storeIndexPostingSingleton(next); ok {
			slot = storeIndexPostingSlot{leaf: leaf}
		}
	} else {
		if slot.leaf == nil || slot.leaf.hash != hash {
			return root
		}
		slot.leaf = nil
	}
	out := *root
	out.slots[i] = slot
	if storeIndexPostingNodeEmpty(&out) {
		return nil
	}
	return &out
}

func storeIndexPostingNodeEmpty(node *storeIndexPostingNode) bool {
	for i := range node.slots {
		if node.slots[i].child != nil || node.slots[i].leaf != nil {
			return false
		}
	}
	return true
}

func storeIndexPostingSingleton(node *storeIndexPostingNode) (*storeIndexPostingLeaf, bool) {
	if node == nil {
		return nil, false
	}
	var one *storeIndexPostingLeaf
	for i := range node.slots {
		slot := node.slots[i]
		if slot.child != nil {
			return nil, false
		}
		if slot.leaf != nil {
			if one != nil {
				return nil, false
			}
			one = slot.leaf
		}
	}
	return one, one != nil
}
