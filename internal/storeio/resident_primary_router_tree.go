package storeio

import (
	"bytes"
	"sync/atomic"
	"unsafe"
)

const residentRouteBlockSize = 128
const residentRouteFanout = 64

type residentRouteCell struct {
	seq        atomic.Uint64
	offset     atomic.Uint64
	generation atomic.Uint64
	meta       atomic.Uint64
	hint       pageCacheFrameHint
	empty      atomic.Uint32
}

type residentRouteEntry struct {
	fence []byte
	cell  *residentRouteCell
}
type residentRouteNode struct {
	leaves       []residentRouteEntry
	children     []residentRouteNode
	counts       []int
	first        []byte
	total        int
	bytes        int
	searchKeys   []uint64
	searchPrefix []byte
	vli1         vli1Model
}

func newResidentRouteLeaf(entries []residentRouteEntry) residentRouteNode {
	return ownedResidentRouteLeaf(append([]residentRouteEntry(nil), entries...))
}

func ownedResidentRouteLeaf(entries []residentRouteEntry) residentRouteNode {
	var n residentRouteNode
	n.initOwnedLeaf(entries)
	return n
}

func (n *residentRouteNode) initOwnedLeaf(owned []residentRouteEntry) *residentRouteNode {
	n.leaves, n.total = owned, len(owned)
	if len(owned) > 0 {
		n.first = owned[0].fence
	}
	n.initSearchLeaves(owned)
	n.bytes = int(unsafe.Sizeof(*n)) + cap(n.leaves)*int(unsafe.Sizeof(residentRouteEntry{})) + cap(n.searchKeys)*8
	// Structural images may share these immutable fences and coherent cells.
	// Count their logical reachable size per image, which is conservative when
	// multiple live snapshots share the same allocation.
	for _, entry := range owned {
		n.bytes += len(entry.fence) + int(unsafe.Sizeof(residentRouteCell{}))
	}
	return n
}

func newResidentRouteBranch(children []residentRouteNode) *residentRouteNode {
	var n *residentRouteNode
	switch len(children) {
	case 2:
		// The first branch after a split owns all three arrays for its lifetime.
		image := new(struct {
			node   residentRouteNode
			kids   [2]residentRouteNode
			counts [2]int
			keys   [2]uint64
		})
		n = &image.node
		copy(image.kids[:], children)
		n.children, n.counts, n.searchKeys = image.kids[:], image.counts[:], image.keys[:]
	case 3:
		image := new(struct {
			node   residentRouteNode
			kids   [3]residentRouteNode
			counts [3]int
			keys   [3]uint64
		})
		n = &image.node
		copy(image.kids[:], children)
		n.children, n.counts, n.searchKeys = image.kids[:], image.counts[:], image.keys[:]
	case 4:
		image := new(struct {
			node   residentRouteNode
			kids   [4]residentRouteNode
			counts [4]int
			keys   [4]uint64
		})
		n = &image.node
		copy(image.kids[:], children)
		n.children, n.counts, n.searchKeys = image.kids[:], image.counts[:], image.keys[:]
	default:
		n = &residentRouteNode{
			children:   append([]residentRouteNode(nil), children...),
			counts:     make([]int, len(children)),
			searchKeys: make([]uint64, len(children)),
		}
	}
	n.finalizeBranch(children)
	return n
}

func (n *residentRouteNode) initOwnedBranch(owned []residentRouteNode) {
	n.children = owned
	if len(owned) <= 4 {
		image := new(struct {
			counts [4]int
			keys   [4]uint64
		})
		n.counts = image.counts[:len(owned)]
		n.searchKeys = image.keys[:len(owned)]
	} else {
		n.counts = make([]int, len(owned))
		n.searchKeys = make([]uint64, len(owned))
	}
	n.finalizeBranch(owned)
}

func (n *residentRouteNode) initBranch(children []residentRouteNode) {
	switch len(children) {
	case 2:
		image := new(struct {
			kids   [2]residentRouteNode
			counts [2]int
			keys   [2]uint64
		})
		copy(image.kids[:], children)
		n.children, n.counts, n.searchKeys = image.kids[:], image.counts[:], image.keys[:]
	case 3:
		image := new(struct {
			kids   [3]residentRouteNode
			counts [3]int
			keys   [3]uint64
		})
		copy(image.kids[:], children)
		n.children, n.counts, n.searchKeys = image.kids[:], image.counts[:], image.keys[:]
	case 4:
		image := new(struct {
			kids   [4]residentRouteNode
			counts [4]int
			keys   [4]uint64
		})
		copy(image.kids[:], children)
		n.children, n.counts, n.searchKeys = image.kids[:], image.counts[:], image.keys[:]
	default:
		n.children = append([]residentRouteNode(nil), children...)
		n.counts = make([]int, len(children))
		n.searchKeys = make([]uint64, len(children))
	}
	n.finalizeBranch(children)
}

func (n *residentRouteNode) finalizeBranch(children []residentRouteNode) {
	if len(children) > 0 {
		n.first = children[0].first
	}
	n.initSearchBranches(children)
	nodeSize := int(unsafe.Sizeof(*n))
	for i := range children {
		c := &children[i]
		n.total += c.total
		n.counts[i] = n.total
		// Child headers live inline in n.children, accounted for below.
		n.bytes += c.bytes - nodeSize
	}
	n.bytes += nodeSize + cap(n.children)*nodeSize + cap(n.counts)*int(unsafe.Sizeof(int(0))) + cap(n.searchKeys)*8
}

func (n *residentRouteNode) initSearchLeaves(owned []residentRouteEntry) {
	count := len(owned)
	if n.searchKeys == nil {
		n.searchKeys = make([]uint64, count)
	}
	first := 0
	for first < count && len(owned[first].fence) == 0 {
		first++
	}
	if first == count {
		return
	}
	a, b := owned[first].fence, owned[count-1].fence
	skip := 0
	for skip < len(a) && skip < len(b) && a[skip] == b[skip] {
		skip++
	}
	n.searchPrefix = a[:skip]
	if n.vli1.buildASCIIDecimal(n.searchKeys, count, first, skip, n.searchPrefix, func(i int) []byte { return owned[i].fence }) {
		return
	}
	for i := range count {
		f := owned[i].fence
		if len(f) >= skip {
			n.searchKeys[i] = packLexicalWindow(f[skip:])
		}
	}
	n.vli1.build(n.searchKeys, first)
}

func (n *residentRouteNode) initSearchBranches(children []residentRouteNode) {
	count := len(children)
	if n.searchKeys == nil {
		n.searchKeys = make([]uint64, count)
	}
	first := 0
	for first < count && len(children[first].first) == 0 {
		first++
	}
	if first == count {
		return
	}
	a, b := children[first].first, children[count-1].first
	skip := 0
	for skip < len(a) && skip < len(b) && a[skip] == b[skip] {
		skip++
	}
	n.searchPrefix = a[:skip]
	if n.vli1.buildASCIIDecimal(n.searchKeys, count, first, skip, n.searchPrefix, func(i int) []byte { return children[i].first }) {
		return
	}
	for i := range count {
		f := children[i].first
		if len(f) >= skip {
			n.searchKeys[i] = packLexicalWindow(f[skip:])
		}
	}
	n.vli1.build(n.searchKeys, first)
}

func matchSearchPrefix(key, prefix []byte, count int) (int, bool) {
	skip := len(prefix)
	if len(key) < skip {
		if bytes.Compare(key, prefix) < 0 {
			return 0, false
		}
		return count - 1, false
	}
	if skip == 1 {
		if key[0] == prefix[0] {
			return 0, true
		}
		if key[0] < prefix[0] {
			return 0, false
		}
		return count - 1, false
	}
	if skip == 2 {
		if key[0] == prefix[0] && key[1] == prefix[1] {
			return 0, true
		}
	}
	if c := bytes.Compare(key[:skip], prefix); c != 0 {
		if c < 0 {
			return 0, false
		}
		return count - 1, false
	}
	return 0, true
}

func (n *residentRouteNode) searchFloorBranches(key []byte, packed uint64) int {
	count := len(n.children)
	skip := len(n.searchPrefix)
	if skip != 0 {
		if idx, ok := matchSearchPrefix(key, n.searchPrefix, count); !ok {
			return idx
		}
	}
	keys := n.searchKeys
	children := n.children
	if n.vli1.active != 0 {
		if n.vli1.mode == vli1ModeASCIIDecimal {
			tail := key[skip:]
			if len(tail) == int(n.vli1.digitLen) {
				if val, ok := parseASCIIDecimal(tail); ok {
					idx, _ := vli1SearchFloor(keys, &n.vli1, val)
					return idx
				}
			}
			return binarySearchBranchBytes(children, key)
		}
		window := packed
		if skip != 0 {
			window = packLexicalWindow(key[skip:])
		}
		idx, tie := vli1SearchFloor(keys, &n.vli1, window)
		if !tie {
			return idx
		}
		for idx > 0 && keys[idx] == window && bytes.Compare(children[idx].first, key) > 0 {
			idx--
		}
		return idx
	}
	window := packed
	if skip != 0 {
		window = packLexicalWindow(key[skip:])
	}
	lo, hi := 0, count
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		w := keys[m]
		if w < window || w == window && bytes.Compare(children[m].first, key) <= 0 {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return max(0, lo-1)
}

func binarySearchBranchBytes(children []residentRouteNode, key []byte) int {
	lo, hi := 0, len(children)
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if bytes.Compare(children[m].first, key) <= 0 {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return max(0, lo-1)
}

func binarySearchLeafBytes(leaves []residentRouteEntry, key []byte) int {
	lo, hi := 0, len(leaves)
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if bytes.Compare(leaves[m].fence, key) <= 0 {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return max(0, lo-1)
}

func (n *residentRouteNode) searchFloorLeaves(key []byte, packed uint64) int {
	count := len(n.leaves)
	skip := len(n.searchPrefix)
	if skip != 0 {
		if idx, ok := matchSearchPrefix(key, n.searchPrefix, count); !ok {
			return idx
		}
	}
	keys := n.searchKeys
	leaves := n.leaves
	if n.vli1.active != 0 {
		if n.vli1.mode == vli1ModeASCIIDecimal {
			tail := key[skip:]
			if len(tail) == int(n.vli1.digitLen) {
				if val, ok := parseASCIIDecimal(tail); ok {
					if n.vli1.maxErr == 0 && n.vli1.slope == 0 {
						if val < n.vli1.base {
							if n.vli1.start == 0 {
								return 0
							}
							return int(n.vli1.start) - 1
						}
						d := val - n.vli1.base
						start := int(n.vli1.start)
						if d >= uint64(count-start) {
							return count - 1
						}
						return start + int(d)
					}
					idx, _ := vli1SearchFloor(keys, &n.vli1, val)
					return idx
				}
			}
			return binarySearchLeafBytes(leaves, key)
		}
		window := packed
		if skip != 0 {
			window = packLexicalWindow(key[skip:])
		}
		idx, tie := vli1SearchFloor(keys, &n.vli1, window)
		if !tie {
			return idx
		}
		for idx > 0 && keys[idx] == window && bytes.Compare(leaves[idx].fence, key) > 0 {
			idx--
		}
		return idx
	}
	window := packed
	if skip != 0 {
		window = packLexicalWindow(key[skip:])
	}
	lo, hi := 0, count
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		w := keys[m]
		if w < window || w == window && bytes.Compare(leaves[m].fence, key) <= 0 {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return max(0, lo-1)
}

func buildResidentRouteTree(entries []residentRouteEntry) *residentRouteNode {
	level := make([]residentRouteNode, 0, (len(entries)+residentRouteBlockSize-1)/residentRouteBlockSize)
	for i := 0; i < len(entries); i += residentRouteBlockSize {
		j := min(i+residentRouteBlockSize, len(entries))
		level = append(level, newResidentRouteLeaf(entries[i:j]))
	}
	for len(level) > 1 {
		next := make([]residentRouteNode, 0, (len(level)+residentRouteFanout-1)/residentRouteFanout)
		for i := 0; i < len(level); i += residentRouteFanout {
			j := min(i+residentRouteFanout, len(level))
			next = append(next, residentRouteNode{})
			next[len(next)-1].initBranch(level[i:j])
		}
		level = next
	}
	if len(level) == 0 {
		return nil
	}
	root := level[0]
	return &root
}

func (n *residentRouteNode) at(rank int) (residentRouteEntry, bool) {
	if n == nil || rank < 0 || rank >= n.total {
		return residentRouteEntry{}, false
	}
	for len(n.children) != 0 {
		lo, hi := 0, len(n.counts)
		for lo < hi {
			m := int(uint(lo+hi) >> 1)
			if n.counts[m] <= rank {
				lo = m + 1
			} else {
				hi = m
			}
		}
		i := lo
		if i > 0 {
			rank -= n.counts[i-1]
		}
		n = &n.children[i]
	}
	return n.leaves[rank], true
}

func (n *residentRouteNode) floor(key []byte) (residentRouteEntry, int, bool) {
	if n == nil {
		return residentRouteEntry{}, 0, false
	}
	return n.floorWithWindow(key, packLexicalWindow(key))
}

func (n *residentRouteNode) floorWithWindow(key []byte, packed uint64) (residentRouteEntry, int, bool) {
	if n == nil {
		return residentRouteEntry{}, 0, false
	}
	base := 0
	for len(n.children) != 0 {
		i := n.searchFloorBranches(key, packed)
		if i > 0 {
			base += n.counts[i-1]
		}
		n = &n.children[i]
	}
	i := n.searchFloorLeaves(key, packed)
	return n.leaves[i], base + i, true
}

func residentCellRoute(e residentRouteEntry, rank int, hash uint64) (ResidentPrimaryRoute, bool) {
	c := e.cell
	for {
		before := c.seq.Load()
		if before&1 != 0 {
			continue
		}
		off := c.offset.Load()
		gen := c.generation.Load()
		meta := c.meta.Load()
		if before != c.seq.Load() {
			continue
		}
		bucket := BucketID(uint32(meta >> 32))
		id, ok := CommonPrimaryLeafLogicalID(bucket)
		if !ok {
			return ResidentPrimaryRoute{}, false
		}
		return ResidentPrimaryRoute{Ref: PageRef{Offset: off, LogicalID: id, Generation: gen, Length: uint32(meta), Kind: PagePrimaryLeaf}, Bucket: bucket, Hash: hash, rank: uint32(rank), cell: c}, true
	}
}

// ResidentPrimaryRankView provides O(1) flat-slice access to a router's live
// seqlock-protected leaf cells by lexical rank. It never caches mutable Refs,
// so in-place UpdateLeaf mutations are immediately visible with zero tree walk.
// Tie its lifetime to the router instance and generation because structural
// splits or merges replace or reshape ranks.
type ResidentPrimaryRankView struct {
	cells []*residentRouteCell
}

// Len returns the number of ranks captured in the view.
func (v ResidentPrimaryRankView) Len() int { return len(v.cells) }

// RouteAtRank resolves rank in O(1) through the cell seqlock with zero tree
// traversal and zero allocations.
func (v ResidentPrimaryRankView) RouteAtRank(rank int, hash uint64) (ResidentPrimaryRoute, bool) {
	if rank < 0 || rank >= len(v.cells) {
		return ResidentPrimaryRoute{}, false
	}
	return residentCellRoute(residentRouteEntry{cell: v.cells[rank]}, rank, hash)
}

// BuildRankView flattens the router's current rank-to-cell mapping once in O(L)
// so callers holding an immutable generation (e.g. LCI1 learned-CDF routing)
// can resolve leaf ranks in O(1) without walking the routing tree.
func (r *ResidentPrimaryRouter) BuildRankView() ResidentPrimaryRankView {
	if r == nil || r.tree == nil || r.Len() == 0 {
		return ResidentPrimaryRankView{}
	}
	return r.BuildRankViewInto(nil)
}

// BuildRankViewInto flattens the router's current rank-to-cell mapping into dst
// (reusing its backing array with zero allocations when cap(dst) >= r.Len()).
func (r *ResidentPrimaryRouter) BuildRankViewInto(dst []*residentRouteCell) ResidentPrimaryRankView {
	if r == nil || r.tree == nil || r.Len() == 0 {
		return ResidentPrimaryRankView{}
	}
	n := r.Len()
	if cap(dst) < n {
		dst = make([]*residentRouteCell, n)
	} else {
		dst = dst[:n]
	}
	r.tree.fillRankView(dst, 0)
	return ResidentPrimaryRankView{cells: dst}
}

func (node *residentRouteNode) fillRankView(cells []*residentRouteCell, pos int) int {
	if len(node.children) == 0 {
		for _, e := range node.leaves {
			cells[pos] = e.cell
			pos++
		}
		return pos
	}
	for i := range node.children {
		pos = node.children[i].fillRankView(cells, pos)
	}
	return pos
}

func (r *ResidentPrimaryRouter) buildPersistentTree() {
	count := len(r.rows) / residentPrimaryRouterWords
	leaves := make([]residentRouteNode, 0, (count+residentRouteBlockSize-1)/residentRouteBlockSize)
	for base := 0; base < count; base += residentRouteBlockSize {
		end := min(base+residentRouteBlockSize, count)
		// The entries retain their cells and fence bytes directly. Keep
		// the construction slices local to avoid two headers on every node.
		entries := make([]residentRouteEntry, end-base)
		cells := make([]residentRouteCell, end-base)
		fenceBytes := 0
		for rank := base; rank < end; rank++ {
			fenceBytes += len(r.flatFence(rank))
		}
		fences := make([]byte, 0, fenceBytes)
		for rank := base; rank < end; rank++ {
			at := rank * residentPrimaryRouterWords
			word := r.rows[at]
			f := r.fences[uint32(word):uint32(word>>32)]
			start := len(fences)
			fences = append(fences, f...)
			cell := &cells[rank-base]
			cell.offset.Store(r.rows[at+1])
			cell.generation.Store(r.rows[at+2])
			cell.meta.Store(r.rows[at+3])
			cell.empty.Store(r.empty[rank].Load())
			entries[rank-base] = residentRouteEntry{fence: fences[start:len(fences):len(fences)], cell: cell}
		}
		leaves = append(leaves, ownedResidentRouteLeaf(entries))
	}
	r.tree = residentTreeRoot(leaves)
	r.treeBytes = r.tree.bytes
	r.buckets = r.tree.denseBuckets()
	if r.buckets == nil {
		r.buckets, _ = residentBucketBuild(r.treeEntries())
	}
	r.refreshTreeFloor()
}

func (r *ResidentPrimaryRouter) refreshTreeFloor() {
	if r.tree == nil {
		r.floorEntry, r.firstRealFence, r.firstRealPacked = residentRouteEntry{}, nil, 0
		return
	}
	r.floorEntry, _ = r.tree.at(0)
	if r.tree.total > 1 {
		e, _ := r.tree.at(1)
		r.firstRealFence, r.firstRealPacked = e.fence, packLexicalWindow(e.fence)
	}
}

func (r *ResidentPrimaryRouter) flatFence(rank int) []byte {
	word := r.rows[rank*residentPrimaryRouterWords]
	return r.fences[uint32(word):uint32(word>>32)]
}

func (r *ResidentPrimaryRouter) treeEntries() []residentRouteEntry {
	entries := make([]residentRouteEntry, 0, r.Len())
	return appendResidentTreeEntries(entries, r.tree)
}

func appendResidentTreeEntries(dst []residentRouteEntry, node *residentRouteNode) []residentRouteEntry {
	if node == nil {
		return dst
	}
	if len(node.children) == 0 {
		return append(dst, node.leaves...)
	}
	for i := range node.children {
		dst = appendResidentTreeEntries(dst, &node.children[i])
	}
	return dst
}

func (root *residentRouteNode) replaceRange(rank, remove int, repl []residentRouteEntry) *residentRouteNode {
	var top [2]residentRouteNode
	return residentTreeRoot(appendResidentTreeRange(top[:0], root, rank, remove, repl))
}

// Keep each new block independent. A later path copy can replace one
// sibling while a snapshot still references the other.
func initResidentSplitBlock(block *residentRouteNode, n int) {
	const half = residentRouteBlockSize / 2
	if n == half || n == half+1 {
		image := new(struct {
			entries [half + 1]residentRouteEntry
			keys    [half + 1]uint64
		})
		block.leaves = image.entries[:n]
		block.searchKeys = image.keys[:n]
		return
	}
	block.leaves = make([]residentRouteEntry, n)
}

func appendResidentTreeRange(nodes []residentRouteNode, root *residentRouteNode, rank, remove int, repl []residentRouteEntry) []residentRouteNode {
	if len(root.children) == 0 {
		// Stream the unchanged prefix, replacements and suffix into their
		// final blocks. No concatenated image survives or needs copying.
		before, after := root.leaves[:rank], root.leaves[rank+remove:]
		total := len(before) + len(repl) + len(after)
		parts := (total + residentRouteBlockSize - 1) / residentRouteBlockSize
		for i := range parts {
			left := parts - i
			n := (total + left - 1) / left
			nodes = append(nodes, residentRouteNode{})
			block := &nodes[len(nodes)-1]
			initResidentSplitBlock(block, n)
			k := copy(block.leaves, before)
			before = before[k:]
			m := copy(block.leaves[k:], repl)
			repl = repl[m:]
			used := copy(block.leaves[k+m:], after)
			after = after[used:]
			block.initOwnedLeaf(block.leaves)
			total -= n
		}
		return nodes
	}
	// Reserve the current fanout plus one split. Wider edits grow on demand.
	kids := make([]residentRouteNode, 0, len(root.children)+1)
	remaining, cursor, inserted := remove, 0, false
	for i := range root.children {
		child := &root.children[i]
		childEnd := cursor + child.total
		if remaining == 0 || childEnd <= rank {
			kids = append(kids, *child)
			cursor = childEnd
			continue
		}
		local := max(0, rank-cursor)
		take := min(remaining, child.total-local)
		var add []residentRouteEntry
		if !inserted {
			add, inserted = repl, true
		}
		kids = appendResidentTreeRange(kids, child, local, take, add)
		remaining -= take
		cursor = childEnd
	}
	kids = coalesceResidentNodes(kids)
	reused := false
	var clearTail []residentRouteNode
	for len(kids) > 0 {
		parts := (len(kids) + residentRouteFanout - 1) / residentRouteFanout
		n := (len(kids) + parts - 1) / parts
		nodes = append(nodes, residentRouteNode{})
		if parts == 1 && !reused {
			nodes[len(nodes)-1].initOwnedBranch(kids)
			break
		}
		if !reused {
			// Give the first split branch ownership of the disjoint prefix
			// slice in place so only trailing branch(es) copy.
			clearTail = kids[n:]
			nodes[len(nodes)-1].initOwnedBranch(kids[:n:n])
			kids = kids[n:]
			reused = true
			continue
		}
		nodes[len(nodes)-1].initBranch(kids[:n])
		kids = kids[n:]
	}
	clear(clearTail)
	return nodes
}

func (r *ResidentPrimaryRouter) replacePersistentRange(rank, remove int, repl []residentRouteEntry, generation uint64) *ResidentPrimaryRouter {
	// A whole-tree replacement with one leaf has no surviving branches.
	// Pack the immutable image together. The cell remains independent because
	// a later structural edit may share it after the rest of this image dies.
	if rank == 0 && remove == r.Len() && len(repl) == 1 {
		image := new(struct {
			router ResidentPrimaryRouter
			node   residentRouteNode
			index  residentSingleIndex
			keys   [1]uint64
		})
		image.node.searchKeys = image.keys[:]
		next := &image.router
		next.storeID = r.storeID
		next.buckets = image.index.init(repl[0].cell.mustBucket(), repl[0])
		next.tree = image.node.initOwnedLeaf(image.index.one.entries[:])
		next.treeBytes = next.tree.bytes
		next.generation.Store(generation)
		next.bounds = generation
		next.refreshTreeFloor()
		return next
	}
	old := make([]residentRouteEntry, remove)
	for i := range old {
		old[i], _ = r.tree.at(rank + i)
	}
	root := r.tree.replaceRange(rank, remove, repl)
	buckets := root.denseBuckets()
	if buckets == nil && remove == 1 {
		buckets = r.buckets.replaceBucket(old[0].cell.mustBucket(), repl)
	} else if buckets == nil {
		buckets = r.buckets.replaceMany(old, repl)
	}
	next := &ResidentPrimaryRouter{storeID: r.storeID, tree: root, buckets: buckets}
	if root != nil {
		next.treeBytes = root.bytes
	}
	next.generation.Store(generation)
	next.bounds = generation
	next.refreshTreeFloor()
	return next
}

func coalesceResidentNodes(nodes []residentRouteNode) []residentRouteNode {
	for i := 0; i+1 < len(nodes); {
		a, b := &nodes[i], &nodes[i+1]
		var merged residentRouteNode
		hasMerged := false
		if len(a.children) == 0 && len(b.children) == 0 && len(a.leaves)+len(b.leaves) <= residentRouteBlockSize {
			x := append(append(make([]residentRouteEntry, 0, len(a.leaves)+len(b.leaves)), a.leaves...), b.leaves...)
			merged = ownedResidentRouteLeaf(x)
			hasMerged = true
		}
		if len(a.children) != 0 && len(b.children) != 0 && len(a.children)+len(b.children) <= residentRouteFanout {
			x := append(append(make([]residentRouteNode, 0, len(a.children)+len(b.children)), a.children...), b.children...)
			merged.initOwnedBranch(x)
			hasMerged = true
		}
		if !hasMerged {
			i++
			continue
		}
		nodes[i] = merged
		copy(nodes[i+1:], nodes[i+2:])
		nodes[len(nodes)-1] = residentRouteNode{}
		nodes = nodes[:len(nodes)-1]
	}
	return nodes
}

func residentTreeRoot(nodes []residentRouteNode) *residentRouteNode {
	for len(nodes) > 1 {
		if len(nodes) <= residentRouteFanout {
			return newResidentRouteBranch(nodes)
		}
		next := make([]residentRouteNode, 0, (len(nodes)+residentRouteFanout-1)/residentRouteFanout)
		for len(nodes) > 0 {
			n := min(len(nodes), residentRouteFanout)
			next = append(next, residentRouteNode{})
			next[len(next)-1].initBranch(nodes[:n])
			nodes = nodes[n:]
		}
		nodes = next
	}
	if len(nodes) == 0 {
		return nil
	}
	root := &nodes[0]
	for len(root.children) == 1 {
		root = &root.children[0]
	}
	out := *root
	return &out
}

func newResidentRouteEntry(fence []byte, ref PageRef, bucket BucketID) residentRouteEntry {
	c := &residentRouteCell{}
	c.offset.Store(ref.Offset)
	c.generation.Store(ref.Generation)
	c.meta.Store(uint64(ref.Length) | uint64(uint32(bucket))<<32)
	return residentRouteEntry{fence: append([]byte(nil), fence...), cell: c}
}

func (r *ResidentPrimaryRouter) replacePersistent(rank int, repl []residentRouteEntry, generation uint64) *ResidentPrimaryRouter {
	old, _ := r.tree.at(rank)
	var root *residentRouteNode
	var next *ResidentPrimaryRouter
	if n := len(r.tree.leaves) + len(repl) - 1; len(r.tree.children) == 0 && n > 0 && n <= residentRouteBlockSize {
		// A single leaf needs no temporary level or second copy.
		entries := make([]residentRouteEntry, n)
		copy(entries, r.tree.leaves[:rank])
		copy(entries[rank:], repl)
		copy(entries[rank+len(repl):], r.tree.leaves[rank+1:])
		// Single-block edits replace the entire root. Its header and packed
		// search keys are private to the resulting router and die with it.
		if n <= 32 {
			image := new(struct {
				router ResidentPrimaryRouter
				node   residentRouteNode
				keys   [32]uint64
			})
			root, next = &image.node, &image.router
			root.searchKeys = image.keys[:n]
		} else {
			image := new(struct {
				router ResidentPrimaryRouter
				node   residentRouteNode
				keys   [residentRouteBlockSize]uint64
			})
			root, next = &image.node, &image.router
			root.searchKeys = image.keys[:n]
		}
		root.initOwnedLeaf(entries)
	} else {
		next = new(ResidentPrimaryRouter)
		root = r.tree.replaceRange(rank, 1, repl)
	}
	next.buckets = root.denseBuckets()
	if next.buckets == nil {
		next.buckets = r.buckets.replaceBucket(old.cell.mustBucket(), repl)
	}
	next.storeID, next.tree, next.treeBytes = r.storeID, root, root.bytes
	next.generation.Store(generation)
	next.bounds = generation
	next.refreshTreeFloor()
	return next
}

func (c *residentRouteCell) mustBucket() BucketID {
	return BucketID(uint32(c.meta.Load() >> 32))
}
