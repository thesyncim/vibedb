package query

import (
	"github.com/thesyncim/vibekit/qutil"
	"github.com/thesyncim/vibekit/topk"
)

func topNFunc[T any](items []T, k int, cmp func(a, b T) int) []T {
	return topk.TopNFunc(items, k, cmp)
}

func topNFuncCancelable[T any](
	items []T,
	k int,
	cancel *CancelFlag,
	cmp func(a, b T) int,
) ([]T, error) {
	var flag *qutil.CancelFlag
	if cancel != nil {
		flag = &cancel.CancelFlag
	}
	return topk.TopNFuncCancelable(items, k, flag, cmp)
}
