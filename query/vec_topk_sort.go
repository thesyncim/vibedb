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
	// the heap or execute siftDown. 4-way unroll hides branch latency on wide OoO cores.
	cutKey := heap[0].key
	if !desc {
		i := k
		for ; i+4 <= n; i += 4 {
			s := vals[i : i+4]
			v0, v1, v2, v3 := s[0], s[1], s[2], s[3]
			if v0 < cutKey {
				heap[0] = vecTopKInt64Entry{key: v0, idx: uint32(i)}
				siftDownInt64(heap, 0, k, false)
				cutKey = heap[0].key
			}
			if v1 < cutKey {
				heap[0] = vecTopKInt64Entry{key: v1, idx: uint32(i + 1)}
				siftDownInt64(heap, 0, k, false)
				cutKey = heap[0].key
			}
			if v2 < cutKey {
				heap[0] = vecTopKInt64Entry{key: v2, idx: uint32(i + 2)}
				siftDownInt64(heap, 0, k, false)
				cutKey = heap[0].key
			}
			if v3 < cutKey {
				heap[0] = vecTopKInt64Entry{key: v3, idx: uint32(i + 3)}
				siftDownInt64(heap, 0, k, false)
				cutKey = heap[0].key
			}
		}
		for ; i < n; i++ {
			v := vals[i]
			if v < cutKey {
				heap[0] = vecTopKInt64Entry{key: v, idx: uint32(i)}
				siftDownInt64(heap, 0, k, false)
				cutKey = heap[0].key
			}
		}
	} else {
		i := k
		for ; i+4 <= n; i += 4 {
			s := vals[i : i+4]
			v0, v1, v2, v3 := s[0], s[1], s[2], s[3]
			if v0 > cutKey {
				heap[0] = vecTopKInt64Entry{key: v0, idx: uint32(i)}
				siftDownInt64(heap, 0, k, true)
				cutKey = heap[0].key
			}
			if v1 > cutKey {
				heap[0] = vecTopKInt64Entry{key: v1, idx: uint32(i + 1)}
				siftDownInt64(heap, 0, k, true)
				cutKey = heap[0].key
			}
			if v2 > cutKey {
				heap[0] = vecTopKInt64Entry{key: v2, idx: uint32(i + 2)}
				siftDownInt64(heap, 0, k, true)
				cutKey = heap[0].key
			}
			if v3 > cutKey {
				heap[0] = vecTopKInt64Entry{key: v3, idx: uint32(i + 3)}
				siftDownInt64(heap, 0, k, true)
				cutKey = heap[0].key
			}
		}
		for ; i < n; i++ {
			v := vals[i]
			if v > cutKey {
				heap[0] = vecTopKInt64Entry{key: v, idx: uint32(i)}
				siftDownInt64(heap, 0, k, true)
				cutKey = heap[0].key
			}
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
	item := heap[root]
	if !desc {
		for {
			child := root*2 + 1
			if child >= n {
				break
			}
			c := heap[child]
			if right := child + 1; right < n {
				r := heap[right]
				if r.key > c.key || (r.key == c.key && r.idx > c.idx) {
					child = right
					c = r
				}
			}
			if c.key < item.key || (c.key == item.key && c.idx <= item.idx) {
				break
			}
			heap[root] = c
			root = child
		}
	} else {
		for {
			child := root*2 + 1
			if child >= n {
				break
			}
			c := heap[child]
			if right := child + 1; right < n {
				r := heap[right]
				if r.key < c.key || (r.key == c.key && r.idx > c.idx) {
					child = right
					c = r
				}
			}
			if c.key > item.key || (c.key == item.key && c.idx <= item.idx) {
				break
			}
			heap[root] = c
			root = child
		}
	}
	heap[root] = item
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
	cutKey := heap[0].key
	cutNaN := math.IsNaN(cutKey)
	if !desc {
		for i := k; i < n; i++ {
			v := normalizeTopKFloat(vals[i])
			if !cutNaN && v >= cutKey {
				continue
			}
			cand := vecTopKFloat64Entry{key: v, idx: uint32(i)}
			if worseFloat64(cand, heap[0], false) {
				continue
			}
			heap[0] = cand
			siftDownFloat64(heap, 0, k, false)
			cutKey = heap[0].key
			cutNaN = math.IsNaN(cutKey)
		}
	} else {
		for i := k; i < n; i++ {
			v := normalizeTopKFloat(vals[i])
			if !cutNaN && v <= cutKey {
				continue
			}
			cand := vecTopKFloat64Entry{key: v, idx: uint32(i)}
			if worseFloat64(cand, heap[0], true) {
				continue
			}
			heap[0] = cand
			siftDownFloat64(heap, 0, k, true)
			cutKey = heap[0].key
			cutNaN = math.IsNaN(cutKey)
		}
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
	item := heap[root]
	for {
		child := root*2 + 1
		if child >= n {
			break
		}
		c := heap[child]
		if right := child + 1; right < n && worseFloat64(heap[right], c, desc) {
			child = right
			c = heap[right]
		}
		if !worseFloat64(c, item, desc) {
			break
		}
		heap[root] = c
		root = child
	}
	heap[root] = item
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

// vecTopKSelectScalars selects and orders the top k row indices of selected
// when every visited value in col is an exact int64 or SQL NULL. It uses a
// register-cached cutoff worst-first heap over scratch buffers with zero
// indirect closure calls and zero heap allocations once warm.
//
// Tie-breaking matches execute.go's compareRows: ascending row ordinal (a < b).
// On any non-int64/non-null scalar, it returns (selected, false, nil) without
// mutating selected so callers fall back seamlessly to generic comparison.
func vecTopKSelectScalars(
	selected []int,
	col []scalar,
	dir Direction,
	k int,
	cancel *CancelFlag,
	sc *vecTopKScratch,
) ([]int, bool, error) {
	n := len(selected)
	if k <= 0 || n == 0 {
		return selected[:0], true, nil
	}
	if uint64(len(col)) > uint64(math.MaxUint32) {
		return selected, false, nil
	}
	if cancel != nil {
		if err := cancellationError(cancel); err != nil {
			return nil, true, err
		}
	}
	desc := dir.descending()
	nullsFirst := dir.nullsFirst()

	var nulls []uint32
	if sc != nil && cap(sc.nulls) >= k {
		nulls = sc.nulls[:0]
	} else {
		nulls = make([]uint32, 0, k)
	}
	var heap []vecTopKInt64Entry
	if sc != nil && cap(sc.i64Heap) >= k {
		heap = sc.i64Heap[:0]
	} else {
		heap = make([]vecTopKInt64Entry, 0, k)
	}

	if nullsFirst {
		// Pass 1: fast check for nulls while verifying int64/null domain.
		// Stop early if k nulls already fill the output.
		for i := range n {
			if cancel != nil && i&4095 == 0 {
				if err := cancellationCheckpoint(cancel, i); err != nil {
					return nil, true, err
				}
			}
			row := selected[i]
			v := col[row]
			if v.kind == kindNull {
				nulls = append(nulls, uint32(row))
				if len(nulls) == k {
					for j := range k {
						selected[j] = int(nulls[j])
					}
					if sc != nil {
						sc.nulls = nulls
						sc.i64Heap = heap
					}
					return selected[:k], true, nil
				}
				continue
			}
			if v.kind != kindNumber || !v.isInt {
				if sc != nil {
					sc.nulls = nulls
					sc.i64Heap = heap
				}
				return selected, false, nil
			}
			// Keep nullsFirst ordering exact by sorting only the remaining need
			// after scanning all nulls (handled cleanly below on first null).
			if len(nulls) > 0 {
				// Defer non-null heap scan until we have counted all nulls.
				continue
			}
			if len(heap) < k {
				heap = append(heap, vecTopKInt64Entry{key: v.ival, idx: uint32(row)})
				if len(heap) == k {
					for j := k/2 - 1; j >= 0; j-- {
						siftDownInt64(heap, j, k, desc)
					}
				}
				continue
			}
			// Fast register cutoff when no nulls have been seen yet.
			cut := heap[0]
			if !desc {
				if v.ival > cut.key || (v.ival == cut.key && uint32(row) >= cut.idx) {
					continue
				}
			} else {
				if v.ival < cut.key || (v.ival == cut.key && uint32(row) >= cut.idx) {
					continue
				}
			}
			heap[0] = vecTopKInt64Entry{key: v.ival, idx: uint32(row)}
			siftDownInt64(heap, 0, k, desc)
		}
		if len(nulls) == 0 {
			// Common zero-NULL fast path: heap already holds top-k non-nulls!
			heapLen := len(heap)
			for end := heapLen - 1; end > 0; end-- {
				heap[0], heap[end] = heap[end], heap[0]
				siftDownInt64(heap, 0, end, desc)
			}
			for j := range heapLen {
				selected[j] = int(heap[j].idx)
			}
			if sc != nil {
				sc.nulls = nulls
				sc.i64Heap = heap
			}
			return selected[:heapLen], true, nil
		}
		// Nulls were present (< k); keep nulls sorted by ascending row ordinal
		// (selected may be unsorted on non-scan callers) and select remaining
		// `need := k - len(nulls)` non-nulls.
		slices.Sort(nulls)
		need := k - len(nulls)
		heap = heap[:0]
		for i := range n {
			if cancel != nil && i&4095 == 0 {
				if err := cancellationCheckpoint(cancel, i); err != nil {
					return nil, true, err
				}
			}
			row := selected[i]
			v := col[row]
			if v.kind == kindNull {
				continue
			}
			if len(heap) < need {
				heap = append(heap, vecTopKInt64Entry{key: v.ival, idx: uint32(row)})
				if len(heap) == need {
					for j := need/2 - 1; j >= 0; j-- {
						siftDownInt64(heap, j, need, desc)
					}
				}
				continue
			}
			cut := heap[0]
			if !desc {
				if v.ival > cut.key || (v.ival == cut.key && uint32(row) >= cut.idx) {
					continue
				}
			} else {
				if v.ival < cut.key || (v.ival == cut.key && uint32(row) >= cut.idx) {
					continue
				}
			}
			heap[0] = vecTopKInt64Entry{key: v.ival, idx: uint32(row)}
			siftDownInt64(heap, 0, need, desc)
		}
		heapLen := len(heap)
		for end := heapLen - 1; end > 0; end-- {
			heap[0], heap[end] = heap[end], heap[0]
			siftDownInt64(heap, 0, end, desc)
		}
		out := 0
		for _, nr := range nulls {
			selected[out] = int(nr)
			out++
		}
		for j := range heapLen {
			selected[out] = int(heap[j].idx)
			out++
		}
		if sc != nil {
			sc.nulls = nulls
			sc.i64Heap = heap
		}
		return selected[:out], true, nil
	}

	// NULLS LAST: build pure int64 max-heap for k slots and record up to k nulls
	// as fallback (maintaining ascending null row order via a max-heap if needed
	// or sorting the <= k nulls at the end).
	hasFullNulls := false
	for i := range n {
		if cancel != nil && i&4095 == 0 {
			if err := cancellationCheckpoint(cancel, i); err != nil {
				return nil, true, err
			}
		}
		row := selected[i]
		v := col[row]
		if v.kind == kindNull {
			if len(nulls) < k {
				nulls = append(nulls, uint32(row))
			} else {
				hasFullNulls = true
			}
			continue
		}
		if v.kind != kindNumber || !v.isInt {
			if sc != nil {
				sc.nulls = nulls
				sc.i64Heap = heap
			}
			return selected, false, nil
		}
		if len(heap) < k {
			heap = append(heap, vecTopKInt64Entry{key: v.ival, idx: uint32(row)})
			if len(heap) == k {
				for j := k/2 - 1; j >= 0; j-- {
					siftDownInt64(heap, j, k, desc)
				}
			}
			continue
		}
		cut := heap[0]
		if !desc {
			if v.ival > cut.key || (v.ival == cut.key && uint32(row) >= cut.idx) {
				continue
			}
		} else {
			if v.ival < cut.key || (v.ival == cut.key && uint32(row) >= cut.idx) {
				continue
			}
		}
		heap[0] = vecTopKInt64Entry{key: v.ival, idx: uint32(row)}
		siftDownInt64(heap, 0, k, desc)
	}
	heapLen := len(heap)
	if heapLen > 1 && heapLen < k {
		for j := heapLen/2 - 1; j >= 0; j-- {
			siftDownInt64(heap, j, heapLen, desc)
		}
	}
	for end := heapLen - 1; end > 0; end-- {
		heap[0], heap[end] = heap[end], heap[0]
		siftDownInt64(heap, 0, end, desc)
	}
	if rem := k - heapLen; rem > 0 {
		if hasFullNulls {
			// Rare case where >k nulls existed and <k non-nulls: collect exact
			// smallest row ordinals BEFORE writing winners into selected.
			nulls = nulls[:0]
			for i := range n {
				row := selected[i]
				if col[row].kind == kindNull {
					nulls = append(nulls, uint32(row))
				}
			}
		}
		slices.Sort(nulls)
	}
	out := 0
	for j := range heapLen {
		selected[out] = int(heap[j].idx)
		out++
	}
	if rem := k - heapLen; rem > 0 {
		for j := range min(rem, len(nulls)) {
			selected[out] = int(nulls[j])
			out++
		}
	}
	if sc != nil {
		sc.nulls = nulls
		sc.i64Heap = heap
	}
	return selected[:out], true, nil
}
