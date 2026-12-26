package query

import "slices"

// topNFunc selects and sorts the k smallest elements of items in-place
// according to the strict total order cmp, returning items[:min(k, len(items))].
//
// When k is much smaller than len(items), it builds an O(k) worst-first
// max-heap in items[:k], scans items[k:] in O(N + R log k) comparisons (one
// root comparison per rejected row), and heapsorts items[:k] in-place with
// zero allocations and zero auxiliary memory. Elements are swapped rather than
// overwritten so items remains a permutation of its original contents.
//
// Callers requiring stable ordering must break equal sort keys deterministically
// inside cmp (for example by original row ordinal or ascending index).
func topNFunc[T any](items []T, k int, cmp func(a, b T) int) []T {
	n := len(items)
	if k <= 0 || n == 0 {
		return items[:0]
	}
	if n <= 1 {
		return items
	}
	if k >= n || n <= 32 || k > n/4 {
		slices.SortFunc(items, cmp)
		if k < n {
			return items[:k]
		}
		return items
	}

	heap := items[:k]
	for i := k/2 - 1; i >= 0; i-- {
		topNSiftDown(heap, i, cmp)
	}
	rootVal := heap[0]
	for i := k; i < n; i++ {
		if cmp(items[i], rootVal) < 0 {
			heap[0], items[i] = items[i], heap[0]
			topNSiftDown(heap, 0, cmp)
			rootVal = heap[0]
		}
	}
	for end := k - 1; end > 0; end-- {
		heap[0], heap[end] = heap[end], heap[0]
		topNSiftDown(heap[:end], 0, cmp)
	}
	return heap
}

// topNFuncCancelable is topNFunc with cooperative cancellation checkpoints
// when cancel is non-nil. A nil cancel flag runs the zero-overhead fast path.
func topNFuncCancelable[T any](
	items []T,
	k int,
	cancel *CancelFlag,
	cmp func(a, b T) int,
) ([]T, error) {
	if cancel == nil {
		return topNFunc(items, k, cmp), nil
	}
	if err := cancellationError(cancel); err != nil {
		return nil, err
	}
	n := len(items)
	if k <= 0 || n == 0 {
		return items[:0], nil
	}
	if n <= 1 {
		return items, nil
	}
	if k >= n || n <= 32 || k > n/4 {
		slices.SortFunc(items, cmp)
		if err := cancellationError(cancel); err != nil {
			return nil, err
		}
		if k < n {
			return items[:k], nil
		}
		return items, nil
	}

	heap := items[:k]
	for i := k/2 - 1; i >= 0; i-- {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			return nil, err
		}
		topNSiftDown(heap, i, cmp)
	}
	for i := k; i < n; i++ {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			return nil, err
		}
		if cmp(items[i], heap[0]) < 0 {
			heap[0], items[i] = items[i], heap[0]
			topNSiftDown(heap, 0, cmp)
		}
	}
	for end := k - 1; end > 0; end-- {
		if err := cancellationCheckpoint(cancel, end); err != nil {
			return nil, err
		}
		heap[0], heap[end] = heap[end], heap[0]
		topNSiftDown(heap[:end], 0, cmp)
	}
	if err := cancellationError(cancel); err != nil {
		return nil, err
	}
	return heap, nil
}

func topNSiftDown[T any](heap []T, root int, cmp func(a, b T) int) {
	n := len(heap)
	item := heap[root]
	for {
		left := 2*root + 1
		if left >= n {
			break
		}
		worst := left
		worstVal := heap[left]
		if right := left + 1; right < n {
			if rVal := heap[right]; cmp(worstVal, rVal) < 0 {
				worst = right
				worstVal = rVal
			}
		}
		if cmp(item, worstVal) >= 0 {
			break
		}
		heap[root] = worstVal
		root = worst
	}
	heap[root] = item
}
