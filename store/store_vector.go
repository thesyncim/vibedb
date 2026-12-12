package store

// Persistent 16-way radix vector for immutable document chunks. Updating one
// chunk path-copies O(log16(chunks)) fixed nodes; appending grows the root by
// one level only when its address space is full. There is no corpus-wide chunk
// pointer slice to copy and no relocation or compaction event.
//
// Leaves and internal branches are split by level so every leaf holds only its
// 16 chunk pointers (128 bytes instead of 256 bytes with an unused child array),
// halving both steady-state memory and per-commit path-copy garbage for the
// dominant depth-0 case (up to 16 chunks / 1,024 documents) and for 15/16 of
// nodes in wider collections.

type storeChunkLeaf struct {
	leaves [16]*Chunk
}

type storeChunkBranch struct {
	children [16]*storeChunkBranch // live at level >= 2
	leaves   [16]*storeChunkLeaf   // live at level == 1
}

type storeChunkVector struct {
	root     *storeChunkBranch // live when depth >= 1
	rootLeaf *storeChunkLeaf   // live when depth == 0
	Count    uint32
	depth    uint8 // zero means rootLeaf; each higher level consumes four bits
}

func (v storeChunkVector) Get(id uint32) *Chunk {
	if id >= v.Count {
		return nil
	}
	if v.depth == 0 {
		if v.rootLeaf == nil {
			return nil
		}
		return v.rootLeaf.leaves[id&15]
	}
	node := v.root
	if node == nil {
		return nil
	}
	for level := v.depth; level > 1; level-- {
		node = node.children[(id>>(uint(level)*4))&15]
		if node == nil {
			return nil
		}
	}
	leaf := node.leaves[(id>>4)&15]
	if leaf == nil {
		return nil
	}
	return leaf.leaves[id&15]
}

func (v storeChunkVector) set(id uint32, chunk *Chunk) storeChunkVector {
	if id >= v.Count {
		panic("vibedb: store chunk vector index out of range")
	}
	if v.depth == 0 {
		v.rootLeaf = storeChunkLeafSet(v.rootLeaf, id, chunk)
		return v
	}
	v.root = storeChunkBranchSet(v.root, v.depth, id, chunk)
	return v
}

func storeChunkLeafEmpty(leaf *storeChunkLeaf) bool {
	for _, c := range leaf.leaves {
		if c != nil {
			return false
		}
	}
	return true
}

func storeChunkBranchEmpty(node *storeChunkBranch, level uint8) bool {
	if level == 1 {
		for _, leaf := range node.leaves {
			if leaf != nil {
				return false
			}
		}
		return true
	}
	for _, child := range node.children {
		if child != nil {
			return false
		}
	}
	return true
}

func storeChunkLeafSet(leaf *storeChunkLeaf, id uint32, chunk *Chunk) *storeChunkLeaf {
	var out storeChunkLeaf
	if leaf != nil {
		out = *leaf
	}
	out.leaves[id&15] = chunk
	if chunk == nil && storeChunkLeafEmpty(&out) {
		return nil
	}
	return &out
}

func storeChunkBranchSet(node *storeChunkBranch, level uint8, id uint32, chunk *Chunk) *storeChunkBranch {
	var out storeChunkBranch
	if node != nil {
		out = *node
	}
	if level == 1 {
		i := (id >> 4) & 15
		out.leaves[i] = storeChunkLeafSet(out.leaves[i], id, chunk)
	} else {
		i := (id >> (uint(level) * 4)) & 15
		out.children[i] = storeChunkBranchSet(out.children[i], level-1, id, chunk)
	}
	if chunk == nil && storeChunkBranchEmpty(&out, level) {
		return nil
	}
	return &out
}

func (v storeChunkVector) append(chunk *Chunk) (storeChunkVector, uint32) {
	id := v.Count
	capacity := uint64(16) << (uint(v.depth) * 4)
	if uint64(v.Count) == capacity {
		if v.depth == 0 {
			v.root = &storeChunkBranch{leaves: [16]*storeChunkLeaf{v.rootLeaf}}
			v.rootLeaf = nil
			v.depth = 1
		} else {
			v.root = &storeChunkBranch{children: [16]*storeChunkBranch{v.root}}
			v.depth++
		}
	}
	v.Count++
	if v.depth == 0 {
		v.rootLeaf = storeChunkLeafSet(v.rootLeaf, id, chunk)
		return v, id
	}
	v.root = storeChunkBranchSet(v.root, v.depth, id, chunk)
	return v, id
}

// appendTransient is Builder's uniquely-owned append. It creates only
// missing radix nodes and mutates existing ones in place; after Build publishes
// the vector, ordinary collection updates use the persistent append/set methods.
func (v *storeChunkVector) appendTransient(chunk *Chunk) uint32 {
	id := v.Count
	capacity := uint64(16) << (uint(v.depth) * 4)
	if uint64(v.Count) == capacity {
		if v.depth == 0 {
			v.root = &storeChunkBranch{leaves: [16]*storeChunkLeaf{v.rootLeaf}}
			v.rootLeaf = nil
			v.depth = 1
		} else {
			v.root = &storeChunkBranch{children: [16]*storeChunkBranch{v.root}}
			v.depth++
		}
	}
	v.Count++
	if v.depth == 0 {
		if v.rootLeaf == nil {
			v.rootLeaf = &storeChunkLeaf{}
		}
		v.rootLeaf.leaves[id&15] = chunk
		return id
	}
	storeChunkBranchSetTransient(&v.root, v.depth, id, chunk)
	return id
}

func storeChunkBranchSetTransient(node **storeChunkBranch, level uint8, id uint32, chunk *Chunk) {
	if *node == nil {
		*node = &storeChunkBranch{}
	}
	if level == 1 {
		i := (id >> 4) & 15
		if (*node).leaves[i] == nil {
			(*node).leaves[i] = &storeChunkLeaf{}
		}
		(*node).leaves[i].leaves[id&15] = chunk
		return
	}
	i := (id >> (uint(level) * 4)) & 15
	storeChunkBranchSetTransient(&(*node).children[i], level-1, id, chunk)
}

func (v storeChunkVector) Each(fn func(uint32, *Chunk) bool) {
	if v.depth == 0 {
		storeChunkLeafEach(v.rootLeaf, 0, v.Count, fn)
		return
	}
	storeChunkBranchEach(v.root, v.depth, 0, v.Count, fn)
}

// next returns the first materialized chunk whose id is at least from. It
// searches radix children rather than integer ids, so advancing an online
// maintenance cursor never walks a deleted high-water gap. from is uint64 so
// Count can be represented as the terminal cursor even at the uint32 limit.
func (v storeChunkVector) next(from uint64) (uint32, *Chunk, bool) {
	if from >= uint64(v.Count) {
		return 0, nil, false
	}
	if v.depth == 0 {
		return storeChunkLeafNext(v.rootLeaf, 0, uint64(v.Count), from)
	}
	if v.root == nil {
		return 0, nil, false
	}
	return storeChunkBranchNext(v.root, v.depth, 0, uint64(v.Count), from)
}

func storeChunkLeafNext(leaf *storeChunkLeaf, prefix, count, from uint64) (uint32, *Chunk, bool) {
	if leaf == nil || prefix >= count {
		return 0, nil, false
	}
	start := 0
	if from > prefix {
		delta := from - prefix
		if delta >= uint64(len(leaf.leaves)) {
			return 0, nil, false
		}
		start = int(delta)
	}
	for i := start; i < len(leaf.leaves); i++ {
		id := prefix + uint64(i)
		if id >= count {
			break
		}
		if chunk := leaf.leaves[i]; chunk != nil {
			return uint32(id), chunk, true
		}
	}
	return 0, nil, false
}

func storeChunkBranchNext(node *storeChunkBranch, level uint8, prefix, count, from uint64) (uint32, *Chunk, bool) {
	if node == nil || prefix >= count {
		return 0, nil, false
	}
	shift := uint(level) * 4
	start := 0
	if from > prefix {
		skip := (from - prefix) >> shift
		if skip >= 16 {
			return 0, nil, false
		}
		start = int(skip)
	}
	if level == 1 {
		for i := start; i < len(node.leaves); i++ {
			childPrefix := prefix + uint64(i)<<shift
			if childPrefix >= count {
				break
			}
			childFrom := max(from, childPrefix)
			if id, chunk, ok := storeChunkLeafNext(node.leaves[i], childPrefix, count, childFrom); ok {
				return id, chunk, true
			}
		}
		return 0, nil, false
	}
	for i := start; i < len(node.children); i++ {
		childPrefix := prefix + uint64(i)<<shift
		if childPrefix >= count {
			break
		}
		childFrom := max(from, childPrefix)
		if id, chunk, ok := storeChunkBranchNext(node.children[i], level-1, childPrefix, count, childFrom); ok {
			return id, chunk, true
		}
	}
	return 0, nil, false
}

func storeChunkLeafEach(leaf *storeChunkLeaf, prefix, count uint32, fn func(uint32, *Chunk) bool) bool {
	if leaf == nil {
		return true
	}
	for i, chunk := range leaf.leaves {
		id := prefix | uint32(i)
		if id >= count {
			return true
		}
		if chunk != nil && !fn(id, chunk) {
			return false
		}
	}
	return true
}

// storeChunkBranchEach descends only materialized branches. Empty chunks
// therefore never turn a delete-heavy scan into an O(historical high-water
// mark) walk; no compaction pass is needed to recover read performance.
func storeChunkBranchEach(node *storeChunkBranch, level uint8, prefix, count uint32, fn func(uint32, *Chunk) bool) bool {
	if node == nil {
		return true
	}
	shift := uint(level) * 4
	if level == 1 {
		for i, leaf := range node.leaves {
			if leaf == nil {
				continue
			}
			childPrefix := prefix | uint32(i)<<shift
			if childPrefix >= count {
				return true
			}
			if !storeChunkLeafEach(leaf, childPrefix, count, fn) {
				return false
			}
		}
		return true
	}
	for i, child := range node.children {
		if child == nil {
			continue
		}
		childPrefix := prefix | uint32(i)<<shift
		if childPrefix >= count {
			return true
		}
		if !storeChunkBranchEach(child, level-1, childPrefix, count, fn) {
			return false
		}
	}
	return true
}
