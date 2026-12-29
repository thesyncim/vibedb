package storeio

import "github.com/thesyncim/vibecodec/compactprimary"

type integerStreamFastDecoder struct {
	inner compactprimary.IntegerStreamFastDecoder
}

func prepareIntegerStreamFast(v compactStreamView, dec *integerStreamFastDecoder) bool {
	return dec.inner.Prepare(v.toCodec())
}

func (d *integerStreamFastDecoder) decodeBatch(row, n int, dst *[32]int64) bool {
	return d.inner.DecodeBatch(row, n, dst)
}
