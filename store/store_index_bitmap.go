package store

// Persistent bitmap postings for declared table indexes.
//
// Table slots are stable for the lifetime of a key and a chunk holds at
// most 64 slots. One uint64 is the native posting unit. A posting starts inline
// for the overwhelmingly common one-to-four-chunk case. Wider postings promote
// to a sparse persistent radix vector: an update path-copies only the nodes
// leading to one chunk word, old snapshots keep their words, and an absent
// address range costs no leaf storage. Shrinking postings demote immediately.

const storeIndexInlineMasks = 4

type storeIndexChunkMask struct {
	chunk uint32
	mask  uint64
}

type storeIndexMasks struct {
	// Split ids from words to avoid the four bytes of alignment padding that
	// an array-of-structs would pay for every inline entry.
	chunks [storeIndexInlineMasks]uint32
	masks  [storeIndexInlineMasks]uint64
	n      uint8
	wide   storeIndexMaskVector
}

func (m storeIndexMasks) update(chunk uint32, setBits, clearBits uint64) storeIndexMasks {
	if m.wide.root != nil {
		m.wide = m.wide.update(chunk, setBits, clearBits)
		if m.wide.words <= storeIndexInlineMasks {
			// Radix iteration already yields strictly increasing chunk IDs.
			var compact storeIndexMasks
			it := m.iterator()
			for i := range m.wide.words {
				compact.chunks[i], compact.masks[i], _ = it.next()
			}
			compact.n = uint8(m.wide.words)
			return compact
		}
		return m
	}
	for i := 0; i < int(m.n); i++ {
		if m.chunks[i] != chunk {
			continue
		}
		mask := (m.masks[i] &^ clearBits) | setBits
		if mask == m.masks[i] {
			return m
		}
		if mask == 0 {
			copy(m.chunks[i:], m.chunks[i+1:int(m.n)])
			copy(m.masks[i:], m.masks[i+1:int(m.n)])
			m.n--
			m.chunks[m.n] = 0
			m.masks[m.n] = 0
		} else {
			m.masks[i] = mask
		}
		return m
	}
	if setBits == 0 {
		return m
	}
	if m.n < storeIndexInlineMasks {
		i := int(m.n)
		for i > 0 && m.chunks[i-1] > chunk {
			m.chunks[i], m.masks[i] = m.chunks[i-1], m.masks[i-1]
			i--
		}
		m.chunks[i], m.masks[i] = chunk, setBits
		m.n++
		return m
	}
	// No reader can observe this new vector until promotion completes.
	// Populate it in place instead of path-copying each of the five words.
	var wide storeIndexMaskVector
	for i := range m.n {
		wide = wide.setFresh(m.chunks[i], m.masks[i])
	}
	return storeIndexMasks{wide: wide.setFresh(chunk, setBits)}
}

func (m storeIndexMasks) empty() bool {
	return m.n == 0 && m.wide.words == 0
}

func (m storeIndexMasks) each(fn func(uint32, uint64) bool) {
	if m.wide.root != nil {
		m.wide.each(fn)
		return
	}
	for i := 0; i < int(m.n); i++ {
		if !fn(m.chunks[i], m.masks[i]) {
			return
		}
	}
}

func (m storeIndexMasks) eachAll(visit func(uint32, uint64)) {
	if m.wide.root != nil {
		m.wide.root.eachAll(m.wide.depth, 0, visit)
		return
	}
	for i := 0; i < int(m.n); i++ {
		visit(m.chunks[i], m.masks[i])
	}
}

// storeIndexMaskIterator is a reusable cursor over one immutable posting.
// The radix has at most seven levels for a uint32 chunk id, so its complete
// traversal state fits inline. Advancing never allocates and never restarts at
// the root; this matters when a packed base is merged with a wide mutation
// delta one word at a time. The branch stack and the resident leaf are
// separate because the node types are: the stack holds levels depth..1 and the
// leaf is level zero, whose scan position must survive the calls between two
// words of the same leaf.
type storeIndexMaskIterator struct {
	inlineChunks [storeIndexInlineMasks]uint32
	inlineMasks  [storeIndexInlineMasks]uint64
	nodes        [8]*storeIndexMaskBranch
	prefixes     [8]uint32
	positions    [8]uint8
	leaf         *storeIndexMaskLeaf
	leafPrefix   uint32
	leafPos      uint8
	inlineN      uint8
	inlinePos    uint8
	depth        uint8
	top          int8
	wide         bool
}

func (m storeIndexMasks) iterator() storeIndexMaskIterator {
	if m.wide.root == nil {
		return storeIndexMaskIterator{
			inlineChunks: m.chunks,
			inlineMasks:  m.masks,
			inlineN:      m.n,
			top:          -1,
		}
	}
	it := storeIndexMaskIterator{depth: m.wide.depth, wide: true}
	it.nodes[0] = m.wide.root
	return it
}

// nextNonZeroMask32 returns the first index >= i in [0, 32) whose mask word is
// non-zero, or 32 if none remain. Checking 4 words per iteration skips sparse
// zero runs without growing storeIndexMaskLeaf's 256-byte size class.
func nextNonZeroMask32(m *[32]uint64, i int) int {
	for ; i < 32; i++ {
		if m[i] != 0 {
			return i
		}
	}
	return 32
}

func (it *storeIndexMaskIterator) next() (uint32, uint64, bool) {
	if it == nil {
		return 0, 0, false
	}
	if !it.wide {
		if it.inlinePos >= it.inlineN {
			return 0, 0, false
		}
		i := it.inlinePos
		it.inlinePos++
		return it.inlineChunks[i], it.inlineMasks[i], true
	}
	for {
		if it.leaf != nil {
			if i := nextNonZeroMask32(&it.leaf.masks, int(it.leafPos)); i < 32 {
				it.leafPos = uint8(i + 1)
				return it.leafPrefix | uint32(i), it.leaf.masks[i], true
			}
			it.leaf = nil
		}
		if it.top < 0 {
			return 0, 0, false
		}
		top := int(it.top)
		node := it.nodes[top]
		level := int(it.depth) - top
		descended := false
		for i := int(it.positions[top]); i < 32; i++ {
			if level == 1 {
				if leaf := node.leaves[i]; leaf != nil {
					it.positions[top] = uint8(i + 1)
					it.leaf, it.leafPrefix, it.leafPos = leaf, it.prefixes[top]|uint32(i)<<5, 0
					descended = true
					break
				}
			} else if child := node.children[i]; child != nil {
				it.positions[top] = uint8(i + 1)
				next := top + 1
				it.nodes[next], it.prefixes[next], it.positions[next], it.top = child, it.prefixes[top]|uint32(i)<<(uint(level)*5), 0, int8(next)
				descended = true
				break
			}
		}
		if !descended {
			it.top--
		}
	}
}

// storeIndexMasksFromSorted builds one immutable posting without the
// intermediate path copies used by online single-word updates. entries must be
// strictly ascending by chunk and contain no zero masks.
func storeIndexMasksFromSorted(entries []storeIndexChunkMask) storeIndexMasks {
	if len(entries) <= storeIndexInlineMasks {
		var out storeIndexMasks
		out.n = uint8(len(entries))
		for i, entry := range entries {
			out.chunks[i], out.masks[i] = entry.chunk, entry.mask
		}
		return out
	}
	maxID := entries[len(entries)-1].chunk
	depth := uint8(storeIndexMaskMinDepth)
	for uint64(maxID) >= storeIndexMaskCapacity(depth) {
		depth++
	}
	return storeIndexMasks{wide: storeIndexMaskVector{
		root:  storeIndexMaskBranchBuild(entries, depth),
		depth: depth,
		words: uint32(len(entries)),
	}}
}

// The radix node is split by level, because a level-tagged node that carries
// both arrays pays for both at every level while the level decides which one
// is live: half of every node is storage no read can ever reach. That waste is
// not a rounding error. On a 1000-distinct-value index over 50k documents the
// vector holds 1000 branches and 24848 leaves, and the dead arrays measured
// 6.62 MB — 49.1% of the entire index, 132 B per stored document. Splitting on
// the level every walk already computes removes it at the cost of one compare
// the loops already had.
//
// A branch still carries a child array and a leaf array because Go cannot type
// a pointer to "either", but that residue is bounded rather than proportional:
// a branch exists only to fan out to 32 children, so branches are at most one
// node per 32 below them, and the dead array they keep costs 1/32 of the array
// it replaces instead of 1/2. The maximum path is six branches plus a leaf for
// a uint32 chunk id.
type storeIndexMaskLeaf struct {
	masks [32]uint64
}

type storeIndexMaskBranch struct {
	children [32]*storeIndexMaskBranch // live at level >= 2
	leaves   [32]*storeIndexMaskLeaf   // live at level 1
}

// A wide vector is never shallower than one branch over its leaves, so the
// root always has the branch type and one pointer still describes it. The
// alternative — letting a posting confined to 32 chunks be a bare leaf —
// needs a second typed pointer in every vector, and because a vector is
// embedded in every posting that word is charged per distinct indexed value:
// it pushed storeIndexPostingLeaf from the 80-byte size class into the
// 96-byte one and cost 16 B per document on a unique-value index, to save one
// branch on postings that only exist in stores below 32 chunks.
type storeIndexMaskVector struct {
	root  *storeIndexMaskBranch
	depth uint8 // always >= 1 when root is non-nil
	words uint32
}

func (v storeIndexMaskVector) get(id uint32) uint64 {
	if v.root == nil || uint64(id) >= storeIndexMaskCapacity(v.depth) {
		return 0
	}
	node := v.root
	for level := v.depth; level > 1; level-- {
		node = node.children[(id>>(uint(level)*5))&31]
		if node == nil {
			return 0
		}
	}
	leaf := node.leaves[(id>>5)&31]
	if leaf == nil {
		return 0
	}
	return leaf.masks[id&31]
}

func (v storeIndexMaskVector) update(id uint32, setBits, clearBits uint64) storeIndexMaskVector {
	if v.root == nil || uint64(id) >= storeIndexMaskCapacity(v.depth) {
		if setBits == 0 {
			return v
		}
		v = v.extend(id)
	}
	root, old, mask := v.root.update(v.depth, id, setBits, clearBits)
	if old == mask {
		return v
	}
	v.root = root
	if old == 0 {
		v.words++
	} else if mask == 0 {
		v.words--
		if v.words == 0 {
			return storeIndexMaskVector{}
		}
		for v.depth > storeIndexMaskMinDepth && v.root.onlyFirstChild() {
			v.root = v.root.children[0]
			v.depth--
		}
	}
	return v
}

func (node *storeIndexMaskBranch) update(level uint8, id uint32, setBits, clearBits uint64) (*storeIndexMaskBranch, uint64, uint64) {
	if node == nil {
		if setBits == 0 {
			return nil, 0, 0
		}
		root := new(storeIndexMaskBranch)
		tail := root
		for ; level > 1; level-- {
			i := (id >> (uint(level) * 5)) & 31
			tail.children[i] = new(storeIndexMaskBranch)
			tail = tail.children[i]
		}
		leaf := new(storeIndexMaskLeaf)
		leaf.masks[id&31] = setBits
		tail.leaves[(id>>5)&31] = leaf
		return root, 0, setBits
	}
	if level == 1 {
		i := (id >> 5) & 31
		leaf := node.leaves[i]
		var old uint64
		if leaf != nil {
			old = leaf.masks[id&31]
		}
		mask := (old &^ clearBits) | setBits
		if mask == old {
			return node, old, old
		}
		out := *node
		out.leaves[i] = leaf.set(id, mask)
		if mask == 0 && out.empty(level) {
			return nil, old, 0
		}
		return &out, old, mask
	}
	i := (id >> (uint(level) * 5)) & 31
	child, old, mask := node.children[i].update(level-1, id, setBits, clearBits)
	if old == mask {
		return node, old, old
	}
	out := *node
	out.children[i] = child
	if mask == 0 && out.empty(level) {
		return nil, old, 0
	}
	return &out, old, mask
}

// Only levels above the minimum depth can be shortened.
func (node *storeIndexMaskBranch) onlyFirstChild() bool {
	if node.children[0] == nil {
		return false
	}
	for _, child := range node.children[1:] {
		if child != nil {
			return false
		}
	}
	return true
}

// storeIndexMaskMinDepth is the shallowest wide vector: one branch of leaves,
// addressing 1024 chunks. See storeIndexMaskVector for why zero is excluded.
const storeIndexMaskMinDepth = 1

func storeIndexMaskCapacity(depth uint8) uint64 {
	return uint64(32) << (uint(depth) * 5)
}

func (leaf *storeIndexMaskLeaf) set(id uint32, mask uint64) *storeIndexMaskLeaf {
	var out storeIndexMaskLeaf
	if leaf != nil {
		out = *leaf
	}
	out.masks[id&31] = mask
	if mask == 0 && out.empty() {
		return nil
	}
	return &out
}

func storeIndexMaskLeafBuild(entries []storeIndexChunkMask) *storeIndexMaskLeaf {
	leaf, _ := (*storeIndexMaskLeaf)(nil).merge(entries)
	return leaf
}

func storeIndexMaskBranchBuild(entries []storeIndexChunkMask, level uint8) *storeIndexMaskBranch {
	node, _ := (*storeIndexMaskBranch)(nil).merge(level, entries)
	return node
}

// extend returns a vector deep enough to address id. An empty vector
// needs no placeholders for the lower levels.
func (v storeIndexMaskVector) extend(id uint32) storeIndexMaskVector {
	v.depth = max(v.depth, storeIndexMaskMinDepth)
	for uint64(id) >= storeIndexMaskCapacity(v.depth) {
		if v.root != nil {
			v.root = &storeIndexMaskBranch{children: [32]*storeIndexMaskBranch{v.root}}
		}
		v.depth++
	}
	return v
}

// setFresh OR-merges a non-zero chunk mask into an unshared, freshly
// constructed wide vector without path-copying existing nodes.
func (v storeIndexMaskVector) setFresh(id uint32, mask uint64) storeIndexMaskVector {
	if mask == 0 {
		return v
	}
	v = v.extend(id)
	if v.root == nil {
		v.root = new(storeIndexMaskBranch)
	}
	node := v.root
	for level := v.depth; level > 1; level-- {
		i := (id >> (uint(level) * 5)) & 31
		if node.children[i] == nil {
			node.children[i] = new(storeIndexMaskBranch)
		}
		node = node.children[i]
	}
	li := (id >> 5) & 31
	leaf := node.leaves[li]
	if leaf == nil {
		leaf = new(storeIndexMaskLeaf)
		node.leaves[li] = leaf
	}
	slot := id & 31
	if leaf.masks[slot] == 0 {
		v.words++
	}
	leaf.masks[slot] |= mask
	return v
}

// mergeSorted OR-merges strictly ascending non-zero changes into v in one
// recursive radix pass without allocating an intermediate merged slice.
// Untouched subtrees of v are shared directly by pointer; touched nodes are
// path-copied so existing snapshots remain immutable.
func (v storeIndexMaskVector) mergeSorted(changes []storeIndexChunkMask) storeIndexMaskVector {
	if len(changes) == 0 {
		return v
	}
	v = v.extend(changes[len(changes)-1].chunk)
	var added uint32
	v.root, added = v.root.merge(v.depth, changes)
	v.words += added
	return v
}

func (old *storeIndexMaskLeaf) merge(entries []storeIndexChunkMask) (*storeIndexMaskLeaf, uint32) {
	if len(entries) == 0 {
		return old, 0
	}
	leaf := new(storeIndexMaskLeaf)
	if old != nil {
		*leaf = *old
	}
	var added uint32
	for _, entry := range entries {
		if entry.mask == 0 {
			continue
		}
		slot := entry.chunk & 31
		if leaf.masks[slot] == 0 {
			added++
		}
		leaf.masks[slot] |= entry.mask
	}
	return leaf, added
}

func (old *storeIndexMaskBranch) merge(level uint8, entries []storeIndexChunkMask) (*storeIndexMaskBranch, uint32) {
	if len(entries) == 0 {
		return old, 0
	}
	node := new(storeIndexMaskBranch)
	if old != nil {
		*node = *old
	}
	shift := uint(level) * 5
	var totalAdded uint32
	for first := 0; first < len(entries); {
		i := (entries[first].chunk >> shift) & 31
		last := first + 1
		for last < len(entries) && (entries[last].chunk>>shift)&31 == i {
			last++
		}
		var added uint32
		if level == 1 {
			node.leaves[i], added = node.leaves[i].merge(entries[first:last])
		} else {
			node.children[i], added = node.children[i].merge(level-1, entries[first:last])
		}
		totalAdded += added
		first = last
	}
	return node, totalAdded
}

func (leaf *storeIndexMaskLeaf) empty() bool {
	for _, w := range leaf.masks {
		if w != 0 {
			return false
		}
	}
	return true
}

func (node *storeIndexMaskBranch) empty(level uint8) bool {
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

func (v storeIndexMaskVector) each(fn func(uint32, uint64) bool) {
	v.root.each(v.depth, 0, fn)
}

func (leaf *storeIndexMaskLeaf) each(prefix uint32, fn func(uint32, uint64) bool) bool {
	if leaf == nil {
		return true
	}
	m := &leaf.masks
	for i := 0; i < 32; i += 4 {
		if m[i]|m[i+1]|m[i+2]|m[i+3] == 0 {
			continue
		}
		for k := range 4 {
			if w := m[i+k]; w != 0 && !fn(prefix|uint32(i+k), w) {
				return false
			}
		}
	}
	return true
}

func (node *storeIndexMaskBranch) each(level uint8, prefix uint32, fn func(uint32, uint64) bool) bool {
	if node == nil {
		return true
	}
	shift := uint(level) * 5
	if level == 1 {
		for i, leaf := range node.leaves {
			if leaf != nil && !leaf.each(prefix|uint32(i)<<shift, fn) {
				return false
			}
		}
		return true
	}
	for i, child := range node.children {
		if child != nil && !child.each(level-1, prefix|uint32(i)<<shift, fn) {
			return false
		}
	}
	return true
}

func (node *storeIndexMaskBranch) eachAll(level uint8, prefix uint32, visit func(uint32, uint64)) {
	node.each(level, prefix, func(chunk uint32, mask uint64) bool {
		visit(chunk, mask)
		return true
	})
}
