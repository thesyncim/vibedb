package storeio

import (
	"github.com/thesyncim/vibecodec/compactprimary"
)

func unifiedCanonicalInt64Value(src []byte) (int64, bool) {
	return compactprimary.CanonicalInt64Value(src)
}

func unifiedCheckedIntegerAdd(a, b int64) (int64, bool) {
	return compactprimary.CheckedIntegerAdd(a, b)
}

func unifiedCompactIntegerValue(v compactStreamView, row int) (int64, bool) {
	return compactprimary.IntegerStreamValue(v.toCodec(), row)
}
