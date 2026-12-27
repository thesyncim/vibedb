package store

import "runtime"

// These reference readers let the tests compare the streaming iterator
// against direct radix searches and the packed index against a materialized
// posting map. Production scans need neither the map nor the search path.

func (m storeIndexMasks) get(chunk uint32) uint64 {
	if m.wide.root != nil {
		return m.wide.get(chunk)
	}
	for i := 0; i < int(m.n); i++ {
		if m.chunks[i] == chunk {
			return m.masks[i]
		}
	}
	return 0
}

func (m storeIndexMasks) next(from uint64) (uint32, uint64, bool) {
	if from > uint64(^uint32(0)) {
		return 0, 0, false
	}
	if m.wide.root != nil {
		return m.wide.next(from)
	}
	for i := 0; i < int(m.n); i++ {
		if uint64(m.chunks[i]) >= from {
			return m.chunks[i], m.masks[i], true
		}
	}
	return 0, 0, false
}

func (v storeIndexMaskVector) next(from uint64) (uint32, uint64, bool) {
	if v.root == nil || from > uint64(^uint32(0)) || from >= storeIndexMaskCapacity(v.depth) {
		return 0, 0, false
	}
	return storeIndexMaskBranchNext(v.root, v.depth, 0, from)
}

func storeIndexMaskLeafNext(leaf *storeIndexMaskLeaf, prefix, from uint64) (uint32, uint64, bool) {
	if leaf == nil {
		return 0, 0, false
	}
	start := 0
	if from > prefix {
		// Compare in uint64 before narrowing: a 32-bit int cannot hold every
		// chunk-id difference, and this package has broken the 386 build twice
		// on exactly that narrowing.
		skip := from - prefix
		if skip >= uint64(len(leaf.masks)) {
			return 0, 0, false
		}
		start = int(skip)
	}
	i := nextNonZeroMask32(&leaf.masks, start)
	if i < 32 {
		return uint32(prefix + uint64(i)), leaf.masks[i], true
	}
	return 0, 0, false
}

func storeIndexMaskBranchNext(node *storeIndexMaskBranch, level uint8, prefix, from uint64) (uint32, uint64, bool) {
	if node == nil {
		return 0, 0, false
	}
	shift := uint(level) * 5
	start := 0
	if from > prefix {
		skip := (from - prefix) >> shift
		if skip >= 32 {
			return 0, 0, false
		}
		start = int(skip)
	}
	for i := start; i < 32; i++ {
		childPrefix := prefix + uint64(i)<<shift
		childFrom := max(from, childPrefix)
		var id uint32
		var mask uint64
		var ok bool
		if level == 1 {
			id, mask, ok = storeIndexMaskLeafNext(node.leaves[i], childPrefix, childFrom)
		} else {
			id, mask, ok = storeIndexMaskBranchNext(node.children[i], level-1, childPrefix, childFrom)
		}
		if ok {
			return id, mask, true
		}
	}
	return 0, 0, false
}

func storeIndexPending(root *storeIndexPostingNode) map[uint64][]storeIndexChunkMask {
	if root == nil {
		return nil
	}
	pending := make(map[uint64][]storeIndexChunkMask)
	var walk func(*storeIndexPostingNode)
	walk = func(node *storeIndexPostingNode) {
		if node == nil {
			return
		}
		for i := range node.slots {
			slot := node.slots[i]
			if slot.child != nil {
				walk(slot.child)
			}
			if slot.leaf == nil {
				continue
			}
			entries := make([]storeIndexChunkMask, 0, int(slot.leaf.masks.n)+int(slot.leaf.masks.wide.words))
			slot.leaf.masks.each(func(chunk uint32, mask uint64) bool {
				entries = append(entries, storeIndexChunkMask{chunk: chunk, mask: mask})
				return true
			})
			pending[slot.leaf.hash] = entries
		}
	}
	walk(root)
	return pending
}

func newStorePackedIndex(pending map[uint64][]storeIndexChunkMask) (*storePackedIndex, error) {
	if len(pending) == 0 {
		return nil, nil
	}
	if uint64(len(pending)) > uint64(^uint32(0)) {
		return nil, ErrCheckpointTooLarge
	}
	var totalWords uint64
	for _, entries := range pending {
		totalWords += uint64(len(entries))
	}
	if totalWords > uint64(^uint32(0)) {
		return nil, ErrCheckpointTooLarge
	}
	spans := make([]storePackedStreamSpan, 0, len(pending))
	arena := make([]storeIndexChunkMask, 0, totalWords)
	for hash, entries := range pending {
		start := uint32(len(arena))
		arena = append(arena, entries...)
		spans = append(spans, storePackedStreamSpan{hash: hash, start: start, count: uint32(len(entries))})
	}
	sortStorePackedStreamSpans(spans)
	return newStorePackedIndexFromSpans(spans, arena)
}

func (p *storePackedIndex) each(hash uint64, visit func(uint32, uint64) bool) bool {
	it, ok := p.iterator(hash)
	if !ok {
		return true
	}
	for {
		chunk, mask, next := it.next()
		if !next {
			return true
		}
		if !visit(chunk, mask) {
			runtime.KeepAlive(p)
			return false
		}
	}
}
