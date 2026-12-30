package query

import (

	"github.com/thesyncim/vibekit/topk"
)

type (
	OrderSpec = topk.OrderSpec
	EpochSeen = topk.EpochSeen
)

func DefaultRecencyOrder() OrderSpec { return topk.DefaultRecencyOrder() }

func GreatestTS(a int64, aValid bool, b int64, bValid bool) (key int64, valid bool) {
	return topk.GreatestTS(a, aValid, b, bValid)
}

func SetBit(bm []uint64, row int) { topk.SetBit(bm, row) }

func TopKSiftUp[T any](heap []T, i int, better func(a, b T) bool) {
	topk.TopKSiftUp(heap, i, better)
}

func TopKSiftDown[T any](heap []T, i int, better func(a, b T) bool) {
	topk.TopKSiftDown(heap, i, better)
}

func TopKPush[T any](heap []T, limit int, cand T, better func(a, b T) bool) ([]T, bool) {
	return topk.TopKPush(heap, limit, cand, better)
}

func TopKDrainAppend[T any](dst, heap []T, better func(a, b T) bool) []T {
	return topk.TopKDrainAppend(dst, heap, better)
}

func TopKDrainInto[T any](dst, heap []T, better func(a, b T) bool) []T {
	return topk.TopKDrainInto(dst, heap, better)
}
