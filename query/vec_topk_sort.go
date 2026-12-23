package query

import (
	"math"
	"slices"
	"sync"
)

// vecTopKInt64Entry is a compact, pointer-free (noscan, 16 B) heap entry for
// ORDER BY <int64> LIMIT K selection.
type vecTopKInt64Entry struct {
	key int64
	idx uint32
}

// vecTopKFloat64Entry is a compact, pointer-free (noscan, 16 B) heap entry for
// ORDER BY <float64> LIMIT K selection.
type vecTopKFloat64Entry struct {
	key float64
	idx uint32
}

// vecTopKScratch holds caller-owned, pointer-free (noscan) reusable buffers for
// zero-allocation ORDER BY ... LIMIT K selection.
type vecTopKScratch struct {
	i64Heap []vecTopKInt64Entry
	f64Heap []vecTopKFloat64Entry
	nulls   []uint32
	idxHeap []int
}

// vecTopKInt64 selects the top k row indices of vals ordered by key (ASC or
// DESC) with deterministic tie-breaking by ascending original row index.
// Zero heap allocations warm when dst and sc are pre-sized.
func vecTopKInt64(dst []uint32, vals []int64, k int, desc bool, sc *vecTopKScratch) []uint32 {
	dst = dst[:0]
	n := len(vals)
	if k <= 0 || n == 0 {
		return dst
	}
	if k == 1 {
		bestKey := vals[0]
		bestIdx := uint32(0)
		if !desc {
			for i := 1; i < n; i++ {
				if vals[i] < bestKey {
					bestKey = vals[i]
					bestIdx = uint32(i)
				}
			}
		} else {
			for i := 1; i < n; i++ {
				if vals[i] > bestKey {
					bestKey = vals[i]
					bestIdx = uint32(i)
				}
			}
		}
		return append(dst, bestIdx)
	}
	if k >= n {
		k = n
	}
	var heap []vecTopKInt64Entry
	if sc != nil && cap(sc.i64Heap) >= k {
		heap = sc.i64Heap[:k]
	} else {
		heap = make([]vecTopKInt64Entry, k)
	}
	for i := range k {
		heap[i] = vecTopKInt64Entry{key: vals[i], idx: uint32(i)}
	}
	// Build a max-heap of the worst element at index 0.
	for i := k/2 - 1; i >= 0; i-- {
		siftDownInt64(heap, i, k, desc)
	}
	// Threshold check keeps cutoff in registers so rejected rows never touch
	// the heap or execute siftDown.
	cutKey := heap[0].key
	if !desc {
		for i := k; i < n; i++ {
			v := vals[i]
			if v >= cutKey {
				continue
			}
			heap[0] = vecTopKInt64Entry{key: v, idx: uint32(i)}
			siftDownInt64(heap, 0, k, false)
			cutKey = heap[0].key
		}
	} else {
		for i := k; i < n; i++ {
			v := vals[i]
			if v <= cutKey {
				continue
			}
			heap[0] = vecTopKInt64Entry{key: v, idx: uint32(i)}
			siftDownInt64(heap, 0, k, true)
			cutKey = heap[0].key
		}
	}
	// Heapsort in-place yields exact ascending (key, idx) order.
	for end := k - 1; end > 0; end-- {
		heap[0], heap[end] = heap[end], heap[0]
		siftDownInt64(heap, 0, end, desc)
	}
	if cap(dst) < k {
		dst = make([]uint32, k)
	} else {
		dst = dst[:k]
	}
	for i := range k {
		dst[i] = heap[i].idx
	}
	if sc != nil {
		sc.i64Heap = heap
	}
	return dst
}

// vecTopKInt64Nullable selects the top k row indices of vals where bit i of
// valid (LSB-first per uint64 word) indicates row i is non-null. Null rows are
// separated outside the inner heap loop so non-null selection runs branch-free
// on nullity. Exact NULLS FIRST / NULLS LAST and deterministic ascending index
// tie-breaking. Zero heap allocations warm when dst and sc are pre-sized.
func vecTopKInt64Nullable(
	dst []uint32,
	vals []int64,
	valid []uint64,
	k int,
	desc, nullsFirst bool,
	sc *vecTopKScratch,
) []uint32 {
	dst = dst[:0]
	n := len(vals)
	if k <= 0 || n == 0 {
		return dst
	}
	if k > n {
		k = n
	}
	var nulls []uint32
	if sc != nil && cap(sc.nulls) >= k {
		nulls = sc.nulls[:0]
	} else {
		nulls = make([]uint32, 0, k)
	}
	if nullsFirst {
		// Collect up to k null indices first; stop immediately if nulls fill k.
		for i := 0; i < n && len(nulls) < k; i++ {
			if (valid[i>>6]>>(uint(i)&63))&1 == 0 {
				nulls = append(nulls, uint32(i))
			}
		}
		if len(nulls) >= k {
			if sc != nil {
				sc.nulls = nulls
			}
			return append(dst, nulls[:k]...)
		}
	}
	need := k - len(nulls)
	var heap []vecTopKInt64Entry
	if sc != nil && cap(sc.i64Heap) >= need {
		heap = sc.i64Heap[:0]
	} else {
		heap = make([]vecTopKInt64Entry, 0, need)
	}
	if nullsFirst {
		// Fill heap with first `need` non-null entries, then threshold-scan.
		i := 0
		for ; i < n && len(heap) < need; i++ {
			if (valid[i>>6]>>(uint(i)&63))&1 != 0 {
				heap = append(heap, vecTopKInt64Entry{key: vals[i], idx: uint32(i)})
			}
		}
		heapLen := len(heap)
		if heapLen > 1 {
			for j := heapLen/2 - 1; j >= 0; j-- {
				siftDownInt64(heap, j, heapLen, desc)
			}
		}
		if heapLen == need {
			cutKey := heap[0].key
			if !desc {
				for ; i < n; i++ {
					if (valid[i>>6]>>(uint(i)&63))&1 == 0 {
						continue
					}
					v := vals[i]
					if v >= cutKey {
						continue
					}
					heap[0] = vecTopKInt64Entry{key: v, idx: uint32(i)}
					siftDownInt64(heap, 0, need, false)
					cutKey = heap[0].key
				}
			} else {
				for ; i < n; i++ {
					if (valid[i>>6]>>(uint(i)&63))&1 == 0 {
						continue
					}
					v := vals[i]
					if v <= cutKey {
						continue
					}
					heap[0] = vecTopKInt64Entry{key: v, idx: uint32(i)}
					siftDownInt64(heap, 0, need, true)
					cutKey = heap[0].key
				}
			}
		}
		for end := heapLen - 1; end > 0; end-- {
			heap[0], heap[end] = heap[end], heap[0]
			siftDownInt64(heap, 0, end, desc)
		}
		dst = append(dst, nulls...)
		for j := range heapLen {
			dst = append(dst, heap[j].idx)
		}
		if sc != nil {
			sc.i64Heap = heap
			sc.nulls = nulls
		}
		return dst
	}

	// NULLS LAST: collect up to k nulls only as fallback while selecting top k non-nulls.
	i := 0
	for ; i < n && len(heap) < k; i++ {
		if (valid[i>>6]>>(uint(i)&63))&1 == 0 {
			if len(nulls) < k {
				nulls = append(nulls, uint32(i))
			}
			continue
		}
		heap = append(heap, vecTopKInt64Entry{key: vals[i], idx: uint32(i)})
	}
	heapLen := len(heap)
	if heapLen > 1 {
		for j := heapLen/2 - 1; j >= 0; j-- {
			siftDownInt64(heap, j, heapLen, desc)
		}
	}
	if heapLen == k {
		cutKey := heap[0].key
		if !desc {
			for ; i < n; i++ {
				if (valid[i>>6]>>(uint(i)&63))&1 == 0 {
					continue
				}
				v := vals[i]
				if v >= cutKey {
					continue
				}
				heap[0] = vecTopKInt64Entry{key: v, idx: uint32(i)}
				siftDownInt64(heap, 0, k, false)
				cutKey = heap[0].key
			}
		} else {
			for ; i < n; i++ {
				if (valid[i>>6]>>(uint(i)&63))&1 == 0 {
					continue
				}
				v := vals[i]
				if v <= cutKey {
					continue
				}
				heap[0] = vecTopKInt64Entry{key: v, idx: uint32(i)}
				siftDownInt64(heap, 0, k, true)
				cutKey = heap[0].key
			}
		}
	}
	for end := heapLen - 1; end > 0; end-- {
		heap[0], heap[end] = heap[end], heap[0]
		siftDownInt64(heap, 0, end, desc)
	}
	for j := range heapLen {
		dst = append(dst, heap[j].idx)
	}
	if rem := k - heapLen; rem > 0 {
		dst = append(dst, nulls[:rem]...)
	}
	if sc != nil {
		sc.i64Heap = heap
		sc.nulls = nulls
	}
	return dst
}

// worseInt64 reports whether a should rank AFTER b (i.e. a is closer to eviction
// from the top-k set). Ties break by ascending row index, so larger idx is worse.
func worseInt64(a, b vecTopKInt64Entry, desc bool) bool {
	if a.key != b.key {
		if desc {
			return a.key < b.key
		}
		return a.key > b.key
	}
	return a.idx > b.idx
}

func siftDownInt64(heap []vecTopKInt64Entry, root, n int, desc bool) {
	for {
		child := root*2 + 1
		if child >= n {
			return
		}
		if right := child + 1; right < n && worseInt64(heap[right], heap[child], desc) {
			child = right
		}
		if !worseInt64(heap[child], heap[root], desc) {
			return
		}
		heap[root], heap[child] = heap[child], heap[root]
		root = child
	}
}

// vecTopKFloat64 selects the top k row indices of vals ordered by float64 key
// with PostgreSQL ordering semantics (-0.0 == +0.0, NaN > all finite/infinite
// numbers) and deterministic ascending index tie-breaking.
// Zero heap allocations warm when dst and sc are pre-sized.
func vecTopKFloat64(dst []uint32, vals []float64, k int, desc bool, sc *vecTopKScratch) []uint32 {
	dst = dst[:0]
	n := len(vals)
	if k <= 0 || n == 0 {
		return dst
	}
	if k > n {
		k = n
	}
	var heap []vecTopKFloat64Entry
	if sc != nil && cap(sc.f64Heap) >= k {
		heap = sc.f64Heap[:k]
	} else {
		heap = make([]vecTopKFloat64Entry, k)
	}
	for i := range k {
		heap[i] = vecTopKFloat64Entry{key: normalizeTopKFloat(vals[i]), idx: uint32(i)}
	}
	for i := k/2 - 1; i >= 0; i-- {
		siftDownFloat64(heap, i, k, desc)
	}
	for i := k; i < n; i++ {
		cand := vecTopKFloat64Entry{key: normalizeTopKFloat(vals[i]), idx: uint32(i)}
		if worseFloat64(cand, heap[0], desc) {
			continue
		}
		heap[0] = cand
		siftDownFloat64(heap, 0, k, desc)
	}
	for end := k - 1; end > 0; end-- {
		heap[0], heap[end] = heap[end], heap[0]
		siftDownFloat64(heap, 0, end, desc)
	}
	if cap(dst) < k {
		dst = make([]uint32, k)
	} else {
		dst = dst[:k]
	}
	for i := range k {
		dst[i] = heap[i].idx
	}
	if sc != nil {
		sc.f64Heap = heap
	}
	return dst
}

func normalizeTopKFloat(v float64) float64 {
	if v == 0 {
		return 0
	}
	return v
}

func worseFloat64(a, b vecTopKFloat64Entry, desc bool) bool {
	aNaN, bNaN := math.IsNaN(a.key), math.IsNaN(b.key)
	var cmp int
	switch {
	case aNaN && bNaN:
		cmp = 0
	case aNaN:
		cmp = 1
	case bNaN:
		cmp = -1
	case a.key < b.key:
		cmp = -1
	case a.key > b.key:
		cmp = 1
	}
	if desc {
		cmp = -cmp
	}
	if cmp != 0 {
		return cmp > 0
	}
	return a.idx > b.idx
}

func siftDownFloat64(heap []vecTopKFloat64Entry, root, n int, desc bool) {
	for {
		child := root*2 + 1
		if child >= n {
			return
		}
		if right := child + 1; right < n && worseFloat64(heap[right], heap[child], desc) {
			child = right
		}
		if !worseFloat64(heap[child], heap[root], desc) {
			return
		}
		heap[root], heap[child] = heap[child], heap[root]
		root = child
	}
}

// vecTopKSpool selects the top k row ordinals of input ordered by keys (multi-
// column ASC/DESC, NULLS FIRST/LAST) with deterministic ascending row-ordinal
// tie-breaking. Reuses compareWindowOrderCells and caller-owned scratch for
// 0 heap allocations warm.
func vecTopKSpool(
	dst []int,
	input *relationSpool,
	keys []windowOrderKey,
	k int,
	sc *vecTopKScratch,
) []int {
	dst = dst[:0]
	n := input.rows
	if k <= 0 || n <= 0 {
		return dst
	}
	if k > n {
		k = n
	}
	var heap []int
	if sc != nil && cap(sc.idxHeap) >= k {
		heap = sc.idxHeap[:k]
	} else {
		heap = make([]int, k)
	}
	for i := range k {
		heap[i] = i
	}
	for i := k/2 - 1; i >= 0; i-- {
		siftDownSpool(input, keys, heap, i, k)
	}
	for i := k; i < n; i++ {
		if compareSpoolTopK(input, keys, i, heap[0]) >= 0 {
			continue
		}
		heap[0] = i
		siftDownSpool(input, keys, heap, 0, k)
	}
	for end := k - 1; end > 0; end-- {
		heap[0], heap[end] = heap[end], heap[0]
		siftDownSpool(input, keys, heap, 0, end)
	}
	dst = append(dst, heap...)
	if sc != nil {
		sc.idxHeap = heap
	}
	return dst
}

func compareSpoolTopK(input *relationSpool, keys []windowOrderKey, left, right int) int {
	for _, key := range keys {
		col := input.columns[key.column].cells
		owner := input.colOwner(key.column)
		if cmp := compareWindowOrderCells(owner, col[left], col[right], key); cmp != 0 {
			return cmp
		}
	}
	if left < right {
		return -1
	}
	if left > right {
		return 1
	}
	return 0
}

func siftDownSpool(input *relationSpool, keys []windowOrderKey, heap []int, root, n int) {
	for {
		child := root*2 + 1
		if child >= n {
			return
		}
		if right := child + 1; right < n && compareSpoolTopK(input, keys, heap[right], heap[child]) > 0 {
			child = right
		}
		if compareSpoolTopK(input, keys, heap[child], heap[root]) <= 0 {
			return
		}
		heap[root], heap[child] = heap[child], heap[root]
		root = child
	}
}

// vecTopKInt64Parallel partitions vals across up to workers goroutines, runs
// lock-free local Top-K selection on pointer-free slabs, and merges the local
// winners deterministically in ascending (key, idx) order.
func vecTopKInt64Parallel(dst []uint32, vals []int64, k int, desc bool, workers int) []uint32 {
	n := len(vals)
	if workers <= 1 || k <= 0 || n < 32768 || k >= n/4 {
		return vecTopKInt64(dst, vals, k, desc, nil)
	}
	if workers > n/8192 {
		workers = n / 8192
	}
	if workers <= 1 {
		return vecTopKInt64(dst, vals, k, desc, nil)
	}
	locals := make([][]uint32, workers)
	var wg sync.WaitGroup
	runOne := func(w int) {
		lo := (w * n) / workers
		hi := ((w + 1) * n) / workers
		var sc vecTopKScratch
		local := vecTopKInt64(nil, vals[lo:hi], k, desc, &sc)
		base := uint32(lo)
		for i := range local {
			local[i] += base
		}
		locals[w] = local
	}
	wg.Add(workers - 1)
	for w := 1; w < workers; w++ {
		go func(id int) {
			defer wg.Done()
			runOne(id)
		}(w)
	}
	runOne(0)
	wg.Wait()
	merged := make([]uint32, 0, workers*k)
	for _, local := range locals {
		merged = append(merged, local...)
	}
	slices.SortFunc(merged, func(a, b uint32) int {
		if vals[a] != vals[b] {
			if desc {
				if vals[a] > vals[b] {
					return -1
				}
				return 1
			}
			if vals[a] < vals[b] {
				return -1
			}
			return 1
		}
		if a < b {
			return -1
		}
		if a > b {
			return 1
		}
		return 0
	})
	if len(merged) > k {
		merged = merged[:k]
	}
	return append(dst[:0], merged...)
}
