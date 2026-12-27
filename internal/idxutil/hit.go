package idxutil

// Hit is one scored document. Rank by descending score, then ascending ID.
type Hit struct {
	DocID uint64
	Score float32
}

// HitOrder keeps the comparison policy separate from the heap storage.
type HitOrder bool

const (
	// FloatOrder uses ordinary floating-point comparisons. In particular,
	// neither operand wins an unordered comparison during hybrid fusion.
	FloatOrder HitOrder = false
	// NaNLast ranks all numeric scores above NaNs, breaking NaN ties by ID.
	NaNLast HitOrder = true
)

// Better handles ordered scores first so only unordered comparisons need
// the index-specific NaN policy.
func (order HitOrder) Better(a, b Hit) bool {
	if a.Score > b.Score {
		return true
	}
	if a.Score < b.Score {
		return false
	}
	if a.Score == b.Score {
		return a.DocID < b.DocID
	}
	return order == NaNLast && b.Score != b.Score && (a.Score == a.Score || a.DocID < b.DocID)
}

// Push adds an item while keeping the worst hit at the root. Only the
// parents along the insertion path move.
func (order HitOrder) Push(heap []Hit, item Hit) []Hit {
	i := len(heap)
	heap = append(heap, item)
	for i > 0 {
		p := (i - 1) >> 1
		if !order.Better(heap[p], item) {
			break
		}
		heap[i] = heap[p]
		i = p
	}
	heap[i] = item
	return heap
}

// ReplaceRoot installs item in a nonempty heap, moving the worse child up
// until item fits. Callers can check the cutoff before entering this loop.
func (order HitOrder) ReplaceRoot(heap []Hit, item Hit) {
	i := 0
	for i < len(heap)/2 {
		child := i*2 + 1
		if right := child + 1; right < len(heap) && order.Better(heap[child], heap[right]) {
			child = right
		}
		if !order.Better(item, heap[child]) {
			break
		}
		heap[i] = heap[child]
		i = child
	}
	heap[i] = item
}

// DrainInto consumes heap worst-first and writes best-first results to
// separate caller-owned storage. Both buffers are reusable after the call.
func (order HitOrder) DrainInto(dst, heap []Hit) []Hit {
	if cap(dst) < len(heap) {
		dst = make([]Hit, len(heap))
	}
	dst = dst[:len(heap)]
	for i := len(heap) - 1; i > 0; i-- {
		dst[i] = heap[0]
		order.ReplaceRoot(heap[:i], heap[i])
	}
	if len(heap) != 0 {
		dst[0] = heap[0]
	}
	return dst
}
