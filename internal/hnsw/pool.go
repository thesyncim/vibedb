package hnsw

// candidate is a compact 8-byte graph traversal entry (nodeID + distance).
type candidate struct {
	id   uint32
	dist float32
}

// candidateLess orders a before b when a is closer (smaller dist, tie-break by smaller id).
func candidateLess(a, b candidate) bool {
	if a.dist != b.dist {
		return a.dist < b.dist
	}
	return a.id < b.id
}

// minHeap is a zero-alloc binary min-heap of candidates (closest at index 0).
type minHeap struct {
	items []candidate
}

func (h *minHeap) reset() {
	h.items = h.items[:0]
}

func (h *minHeap) len() int {
	return len(h.items)
}

func (h *minHeap) push(id uint32, dist float32) {
	h.items = append(h.items, candidate{id: id, dist: dist})
	i := len(h.items) - 1
	for i > 0 {
		parent := (i - 1) >> 1
		if !candidateLess(h.items[i], h.items[parent]) {
			break
		}
		h.items[i], h.items[parent] = h.items[parent], h.items[i]
		i = parent
	}
}

func (h *minHeap) pop() candidate {
	top := h.items[0]
	last := len(h.items) - 1
	h.items[0] = h.items[last]
	h.items = h.items[:last]
	n := last
	i := 0
	for {
		left := (i << 1) + 1
		if left >= n {
			break
		}
		smallest := left
		if right := left + 1; right < n && candidateLess(h.items[right], h.items[left]) {
			smallest = right
		}
		if !candidateLess(h.items[smallest], h.items[i]) {
			break
		}
		h.items[i], h.items[smallest] = h.items[smallest], h.items[i]
		i = smallest
	}
	return top
}

// maxHeap is a zero-alloc binary max-heap of candidates (farthest/worst at index 0).
type maxHeap struct {
	items []candidate
}

func (h *maxHeap) reset() {
	h.items = h.items[:0]
}

func (h *maxHeap) len() int {
	return len(h.items)
}

func (h *maxHeap) topDist() float32 {
	return h.items[0].dist
}

func (h *maxHeap) push(id uint32, dist float32) {
	h.items = append(h.items, candidate{id: id, dist: dist})
	i := len(h.items) - 1
	for i > 0 {
		parent := (i - 1) >> 1
		if !candidateLess(h.items[parent], h.items[i]) {
			break
		}
		h.items[i], h.items[parent] = h.items[parent], h.items[i]
		i = parent
	}
}

func (h *maxHeap) pop() candidate {
	top := h.items[0]
	last := len(h.items) - 1
	h.items[0] = h.items[last]
	h.items = h.items[:last]
	n := last
	i := 0
	for {
		left := (i << 1) + 1
		if left >= n {
			break
		}
		largest := left
		if right := left + 1; right < n && candidateLess(h.items[left], h.items[right]) {
			largest = right
		}
		if !candidateLess(h.items[i], h.items[largest]) {
			break
		}
		h.items[i], h.items[largest] = h.items[largest], h.items[i]
		i = largest
	}
	return top
}

// replaceTop overwrites the root (worst element) and sifts down in a single
// O(log ef) pass without changing slice length (avoids pop+push double sift).
func (h *maxHeap) replaceTop(id uint32, dist float32) {
	h.items[0] = candidate{id: id, dist: dist}
	n := len(h.items)
	i := 0
	for {
		left := (i << 1) + 1
		if left >= n {
			break
		}
		largest := left
		if right := left + 1; right < n && candidateLess(h.items[left], h.items[right]) {
			largest = right
		}
		if !candidateLess(h.items[i], h.items[largest]) {
			break
		}
		h.items[i], h.items[largest] = h.items[largest], h.items[i]
		i = largest
	}
}

// sortCandidates sorts items in ascending order of (dist, id) with 0 allocs/op.
// Uses insertion sort for small slices and guaranteed O(n log n) in-place heapsort otherwise.
func sortCandidates(items []candidate) {
	n := len(items)
	if n <= 1 {
		return
	}
	if n <= 24 {
		for i := 1; i < n; i++ {
			cur := items[i]
			j := i - 1
			for j >= 0 && candidateLess(cur, items[j]) {
				items[j+1] = items[j]
				j--
			}
			items[j+1] = cur
		}
		return
	}
	// Build max-heap in place, then extract max to end for ascending order.
	for i := n/2 - 1; i >= 0; i-- {
		siftDownMax(items, i, n)
	}
	for end := n - 1; end > 0; end-- {
		items[0], items[end] = items[end], items[0]
		siftDownMax(items, 0, end)
	}
}

func siftDownMax(items []candidate, root, n int) {
	i := root
	for {
		left := (i << 1) + 1
		if left >= n {
			break
		}
		largest := left
		if right := left + 1; right < n && candidateLess(items[left], items[right]) {
			largest = right
		}
		if !candidateLess(items[i], items[largest]) {
			break
		}
		items[i], items[largest] = items[largest], items[i]
		i = largest
	}
}

// sortResults sorts SearchResult slices in ascending order of (Distance, ID) with 0 allocs/op.
func sortResults(items []SearchResult) {
	n := len(items)
	if n <= 1 {
		return
	}
	for i := 1; i < n; i++ {
		cur := items[i]
		j := i - 1
		for j >= 0 && resultLess(cur, items[j]) {
			items[j+1] = items[j]
			j--
		}
		items[j+1] = cur
	}
}

func resultLess(a, b SearchResult) bool {
	if a.Distance != b.Distance {
		return a.Distance < b.Distance
	}
	return a.ID < b.ID
}

// searchScratch holds reusable per-query working memory pooled per Index.
// The generation-stamped visited table gives O(1) reset between searches
// without zeroing the array.
type searchScratch struct {
	visited    []uint32
	visitGen   uint32
	candidates minHeap
	results    maxHeap
	beam       maxHeap // overall top-ef navigation beam for filtered/tombstoned search
	queryF32   []float32
	querySQ8   []byte
	rerankBuf  []candidate
}

func newSearchScratch(dim int, useSQ8 bool, initNodes int) *searchScratch {
	if initNodes < 64 {
		initNodes = 64
	}
	s := &searchScratch{
		visited:    make([]uint32, initNodes),
		candidates: minHeap{items: make([]candidate, 0, 256)},
		results:    maxHeap{items: make([]candidate, 0, 128)},
		beam:       maxHeap{items: make([]candidate, 0, 128)},
		queryF32:   make([]float32, dim),
		rerankBuf:  make([]candidate, 0, 128),
	}
	if useSQ8 {
		s.querySQ8 = make([]byte, dim)
	}
	return s
}

// nextVisitGen ensures the visited slice covers numNodes and returns a fresh
// non-zero generation stamp in O(1) time (clearing only on 32-bit wraparound).
func (s *searchScratch) nextVisitGen(numNodes int) uint32 {
	if len(s.visited) < numNodes {
		nextCap := len(s.visited) * 2
		if nextCap < numNodes {
			nextCap = numNodes
		}
		s.visited = make([]uint32, nextCap)
		s.visitGen = 1
		return 1
	}
	s.visitGen++
	if s.visitGen == 0 {
		clear(s.visited)
		s.visitGen = 1
	}
	return s.visitGen
}

// insertScratch holds reusable buffers owned by Index for single-writer Insert calls.
type insertScratch struct {
	visited    []uint32
	visitGen   uint32
	candidates minHeap
	results    maxHeap
	workBuf    []candidate
	selected   []candidate
	discarded  []candidate
	linkBuf    []candidate
	normBuf    []float32
	sq8Buf     []byte
}

func newInsertScratch(dim int, useSQ8 bool, initNodes int) insertScratch {
	if initNodes < 64 {
		initNodes = 64
	}
	s := insertScratch{
		visited:    make([]uint32, initNodes),
		candidates: minHeap{items: make([]candidate, 0, 256)},
		results:    maxHeap{items: make([]candidate, 0, 256)},
		workBuf:    make([]candidate, 0, 256),
		selected:   make([]candidate, 0, 64),
		discarded:  make([]candidate, 0, 256),
		linkBuf:    make([]candidate, 0, 64),
		normBuf:    make([]float32, dim),
	}
	if useSQ8 {
		s.sq8Buf = make([]byte, dim)
	}
	return s
}

func (s *insertScratch) nextVisitGen(numNodes int) uint32 {
	if len(s.visited) < numNodes {
		nextCap := len(s.visited) * 2
		if nextCap < numNodes {
			nextCap = numNodes
		}
		s.visited = make([]uint32, nextCap)
		s.visitGen = 1
		return 1
	}
	s.visitGen++
	if s.visitGen == 0 {
		clear(s.visited)
		s.visitGen = 1
	}
	return s.visitGen
}
