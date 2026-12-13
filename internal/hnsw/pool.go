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
// Uses insertion sort for small slices and guaranteed O(n log n) in-place heapsort otherwise.
func sortResults(items []SearchResult) {
	n := len(items)
	if n <= 1 {
		return
	}
	if n <= 24 {
		for i := 1; i < n; i++ {
			cur := items[i]
			j := i - 1
			for j >= 0 && resultLess(cur, items[j]) {
				items[j+1] = items[j]
				j--
			}
			items[j+1] = cur
		}
		return
	}
	for i := n/2 - 1; i >= 0; i-- {
		siftDownResultMax(items, i, n)
	}
	for end := n - 1; end > 0; end-- {
		items[0], items[end] = items[end], items[0]
		siftDownResultMax(items, 0, end)
	}
}

func siftDownResultMax(items []SearchResult, root, n int) {
	i := root
	for {
		left := (i << 1) + 1
		if left >= n {
			break
		}
		largest := left
		if right := left + 1; right < n && resultLess(items[left], items[right]) {
			largest = right
		}
		if !resultLess(items[i], items[largest]) {
			break
		}
		items[i], items[largest] = items[largest], items[i]
		i = largest
	}
}

func resultLess(a, b SearchResult) bool {
	if a.Distance != b.Distance {
		return a.Distance < b.Distance
	}
	return a.ID < b.ID
}

// SearchScratch holds reusable per-query working memory pooled per Index or
// owned by a caller (such as DistributedScratch) for 0 B/op, 0 allocs/op search.
// The generation-stamped visited table gives O(1) reset between searches
// without zeroing the array.
// A SearchScratch must not be used concurrently by multiple goroutines.
type SearchScratch struct {
	visited      []uint32
	visitGen     uint32
	candidates   minHeap
	results      maxHeap
	beam         maxHeap // overall top-ef navigation beam for filtered/tombstoned search
	queryF32     []float32
	querySQ8     []byte
	querySQ4Even []byte
	querySQ4Odd  []byte
	rerankBuf    []candidate
	exactOrds    []uint32
	exactDists   []float32
	exactFound   []bool
}

// NewSearchScratch pre-allocates reusable per-query scratch memory for an Index
// with the given dimensionality, quantization mode, and expected node count.
func NewSearchScratch(dim int, quant Quantization, initNodes int) *SearchScratch {
	return newSearchScratch(dim, quant, initNodes)
}

func newSearchScratch(dim int, quant Quantization, initNodes int) *SearchScratch {
	if initNodes < 64 {
		initNodes = 64
	}
	if dim < 0 {
		dim = 0
	}
	s := &SearchScratch{
		visited:    make([]uint32, initNodes),
		candidates: minHeap{items: make([]candidate, 0, 256)},
		results:    maxHeap{items: make([]candidate, 0, 128)},
		beam:       maxHeap{items: make([]candidate, 0, 128)},
		queryF32:   make([]float32, dim),
		rerankBuf:  make([]candidate, 0, 128),
	}
	switch quant {
	case QuantSQ8:
		s.querySQ8 = make([]byte, dim)
	case QuantSQ4:
		stride := sq4PackedLen(dim)
		s.querySQ4Even = make([]byte, stride)
		s.querySQ4Odd = make([]byte, stride)
	}
	return s
}

// ensureQueryBuffers ensures s has sufficient query buffer capacity for dim and quant.
// Performs zero allocations on warm scratch buffers.
func (s *SearchScratch) ensureQueryBuffers(dim int, quant Quantization) {
	if len(s.queryF32) < dim {
		s.queryF32 = make([]float32, dim)
	}
	switch quant {
	case QuantSQ8:
		if len(s.querySQ8) < dim {
			s.querySQ8 = make([]byte, dim)
		}
	case QuantSQ4:
		stride := sq4PackedLen(dim)
		if len(s.querySQ4Even) < stride {
			s.querySQ4Even = make([]byte, stride)
		}
		if len(s.querySQ4Odd) < stride {
			s.querySQ4Odd = make([]byte, stride)
		}
	}
}

// ensureExactBuffers ensures s has reusable staging slices of length >= n for
// exact-scan FilterSet batches with zero allocations on warm calls.
func (s *SearchScratch) ensureExactBuffers(n int) {
	if cap(s.exactOrds) < n {
		s.exactOrds = make([]uint32, n)
	}
	if cap(s.exactDists) < n {
		s.exactDists = make([]float32, n)
	}
	if cap(s.exactFound) < n {
		s.exactFound = make([]bool, n)
	}
}

// nextVisitGen ensures the visited slice covers numNodes and returns a fresh
// non-zero generation stamp in O(1) time (clearing only on 32-bit wraparound).
func (s *SearchScratch) nextVisitGen(numNodes int) uint32 {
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
	sq4Buf     []byte
	sq4Even    []byte
	sq4Odd     []byte

	// Parallel-build only: neighbor ids copied out under a stripe lock, and
	// per-layer neighbor selections held until the node is linked bottom-up.
	nbBuf    []uint32
	levelSel [][]candidate
}

func newInsertScratch(dim int, quant Quantization, initNodes int) insertScratch {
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
	switch quant {
	case QuantSQ8:
		s.sq8Buf = make([]byte, dim)
	case QuantSQ4:
		stride := sq4PackedLen(dim)
		s.sq4Buf = make([]byte, stride)
		s.sq4Even = make([]byte, stride)
		s.sq4Odd = make([]byte, stride)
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
