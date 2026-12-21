package distributedtxn

import (
	"bytes"
	"context"
	"slices"
)

type keyValue struct {
	Key   []byte
	Value []byte
}

// scanAll collects every live row under prefix in groupID, sorted by key,
// through the paged scan the gateway uses.
func scanAll(ctx context.Context, t *InteractiveTxn, groupID uint64, prefix []byte) ([]keyValue, error) {
	var (
		c       ScanCursor
		scratch ScanScratch
		out     []keyValue
	)
	for {
		keys, done, err := t.ScanPrefixPage(ctx, groupID, prefix, &c, 1024, &scratch)
		if err != nil {
			return nil, err
		}
		vals, found, err := t.ReadBatchInto(ctx, groupID, keys, &scratch)
		if err != nil {
			return nil, err
		}
		for i, k := range keys {
			if found[i] {
				out = append(out, keyValue{Key: bytes.Clone(k), Value: bytes.Clone(vals[i])})
			}
		}
		if done {
			slices.SortFunc(out, func(a, b keyValue) int { return bytes.Compare(a.Key, b.Key) })
			return out, nil
		}
	}
}
