package query

import (
	"math"
	"slices"
)

// vecTopKEntry is a compact, pointer-free (noscan, 16 B) heap entry for
// ORDER BY <key> LIMIT K selection.
type vecTopKEntry[K int64 | float64] struct {
	key K
	idx uint32
}

// vecTopKScratch holds caller-owned, pointer-free (noscan) reusable buffers for
// zero-allocation ORDER BY ... LIMIT K selection.
type vecTopKScratch struct {
	i64Heap []vecTopKEntry[int64]
	f64Heap []vecTopKEntry[float64]
	nulls   []uint32
	idxHeap []int
}

func vecTopKReuse[T any](buf []T, need int) []T {
	if cap(buf) >= need {
		return buf[:0]
	}
	return make([]T, 0, need)
}

func vecSiftDown[E any](heap []E, root, n int, worse func(a, b E) bool) {
	item := heap[root]
	for {
		child := root*2 + 1
		if child >= n {
			break
		}
		c := heap[child]
		if right := child + 1; right < n && worse(heap[right], c) {
			child, c = right, heap[right]
		}
		if !worse(c, item) {
			break
		}
		heap[root] = c
		root = child
	}
	heap[root] = item
}

func vecTopKDrain[E any](heap []E, build bool, worse func(a, b E) bool) {
	if build {
		for j := len(heap)/2 - 1; j >= 0; j-- {
			vecSiftDown(heap, j, len(heap), worse)
		}
	}
	for end := len(heap) - 1; end > 0; end-- {
		heap[0], heap[end] = heap[end], heap[0]
		vecSiftDown(heap, 0, end, worse)
	}
}

func worseInt64Entry(desc bool) func(a, b vecTopKEntry[int64]) bool {
	return func(a, b vecTopKEntry[int64]) bool {
		if a.key != b.key {
			if desc {
				return a.key < b.key
			}
			return a.key > b.key
		}
		return a.idx > b.idx
	}
}

func vecTopKPushInt64(heap []vecTopKEntry[int64], key int64, idx uint32, k int, desc bool, worse func(a, b vecTopKEntry[int64]) bool) []vecTopKEntry[int64] {
	if len(heap) < k {
		heap = append(heap, vecTopKEntry[int64]{key: key, idx: idx})
		if len(heap) == k {
			for j := k/2 - 1; j >= 0; j-- {
				vecSiftDown(heap, j, k, worse)
			}
		}
		return heap
	}
	if cut := heap[0]; (!desc && (key > cut.key || (key == cut.key && idx >= cut.idx))) ||
		(desc && (key < cut.key || (key == cut.key && idx >= cut.idx))) {
		return heap
	}
	heap[0] = vecTopKEntry[int64]{key: key, idx: idx}
	vecSiftDown(heap, 0, k, worse)
	return heap
}

func vecTopKExtractIdx[K int64 | float64](dst []uint32, heap []vecTopKEntry[K]) []uint32 {
	k := len(heap)
	if cap(dst) < k {
		dst = make([]uint32, k)
	} else {
		dst = dst[:k]
	}
	for i := range k {
		dst[i] = heap[i].idx
	}
	return dst
}

func vecTopKInt64(dst []uint32, vals []int64, k int, desc bool, sc *vecTopKScratch) []uint32 {
	dst = dst[:0]
	n := len(vals)
	if k <= 0 || n == 0 {
		return dst
	}
	if k == 1 {
		bestKey, bestIdx := vals[0], uint32(0)
		for i := 1; i < n; i++ {
			if (!desc && vals[i] < bestKey) || (desc && vals[i] > bestKey) {
				bestKey, bestIdx = vals[i], uint32(i)
			}
		}
		return append(dst, bestIdx)
	}
	k = min(k, n)
	var heap []vecTopKEntry[int64]
	if sc != nil {
		heap = vecTopKReuse(sc.i64Heap, k)[:k]
	} else {
		heap = make([]vecTopKEntry[int64], k)
	}
	for i := range k {
		heap[i] = vecTopKEntry[int64]{key: vals[i], idx: uint32(i)}
	}
	worse := worseInt64Entry(desc)
	for i := k/2 - 1; i >= 0; i-- {
		vecSiftDown(heap, i, k, worse)
	}
	cutKey := heap[0].key
	for i := k; i < n; i++ {
		if v := vals[i]; (!desc && v < cutKey) || (desc && v > cutKey) {
			heap[0] = vecTopKEntry[int64]{key: v, idx: uint32(i)}
			vecSiftDown(heap, 0, k, worse)
			cutKey = heap[0].key
		}
	}
	vecTopKDrain(heap, false, worse)
	dst = vecTopKExtractIdx(dst, heap)
	if sc != nil {
		sc.i64Heap = heap
	}
	return dst
}

func vecTopKSelectScalars(selected []int, col []scalar, dir Direction, k int, cancel *CancelFlag, sc *vecTopKScratch) ([]int, bool, error) {
	n := len(selected)
	if k <= 0 || n == 0 {
		return selected[:0], true, nil
	}
	if uint64(len(col)) > uint64(math.MaxUint32) {
		return selected, false, nil
	}
	if err := cancel.err(); err != nil {
		return nil, true, err
	}
	desc, nullsFirst := dir.descending(), dir.nullsFirst()
	worse := worseInt64Entry(desc)
	var nulls []uint32
	var heap []vecTopKEntry[int64]
	if sc != nil {
		nulls, heap = vecTopKReuse(sc.nulls, k), vecTopKReuse(sc.i64Heap, k)
	} else {
		nulls, heap = make([]uint32, 0, k), make([]vecTopKEntry[int64], 0, k)
	}
	save := func() {
		if sc != nil {
			sc.nulls, sc.i64Heap = nulls, heap
		}
	}
	hasFullNulls := false
	for i, row := range selected {
		if cancel != nil && i&4095 == 0 {
			if err := cancel.checkpoint(i); err != nil {
				return nil, true, err
			}
		}
		v := col[row]
		if v.kind == kindNull {
			if len(nulls) < k {
				nulls = append(nulls, uint32(row))
				if nullsFirst && len(nulls) == k {
					for j := range k {
						selected[j] = int(nulls[j])
					}
					save()
					return selected[:k], true, nil
				}
			} else {
				hasFullNulls = true
			}
			continue
		}
		if v.kind != kindNumber || !v.isInt {
			save()
			return selected, false, nil
		}
		if !nullsFirst || len(nulls) == 0 {
			heap = vecTopKPushInt64(heap, v.ival, uint32(row), k, desc, worse)
		}
	}
	if nullsFirst && len(nulls) > 0 {
		slices.Sort(nulls)
		need := k - len(nulls)
		heap = heap[:0]
		for i, row := range selected {
			if cancel != nil && i&4095 == 0 {
				if err := cancel.checkpoint(i); err != nil {
					return nil, true, err
				}
			}
			if v := col[row]; v.kind != kindNull {
				heap = vecTopKPushInt64(heap, v.ival, uint32(row), need, desc, worse)
			}
		}
	}
	target := k
	if nullsFirst {
		target -= len(nulls)
	}
	vecTopKDrain(heap, len(heap) > 1 && len(heap) < target, worse)
	rem := k - len(heap)
	if !nullsFirst && rem > 0 {
		if hasFullNulls {
			nulls = nulls[:0]
			for _, row := range selected {
				if col[row].kind == kindNull {
					nulls = append(nulls, uint32(row))
				}
			}
		}
		slices.Sort(nulls)
	}
	out := 0
	if nullsFirst {
		for _, nr := range nulls {
			selected[out], out = int(nr), out+1
		}
	}
	for j := range heap {
		selected[out], out = int(heap[j].idx), out+1
	}
	if !nullsFirst && rem > 0 {
		for j := range min(rem, len(nulls)) {
			selected[out], out = int(nulls[j]), out+1
		}
	}
	save()
	return selected[:out], true, nil
}
