package storeio

import "github.com/thesyncim/vibecodec/structural"

// TimestampNanos delegates to github.com/thesyncim/vibecodec/structural.
func (c *StructuralColumn) TimestampNanos(row int) (int64, error) {
	n, err := c.inner.TimestampNanos(row)
	return n, mapStructuralErr(err)
}

// CountTimestampEqual delegates to github.com/thesyncim/vibecodec/structural.
func (c *StructuralColumn) CountTimestampEqual(target int64) (int, error) {
	n, err := c.inner.CountTimestampEqual(target)
	return n, mapStructuralErr(err)
}

// CountTimestampRange delegates to github.com/thesyncim/vibecodec/structural.
func (c *StructuralColumn) CountTimestampRange(lo, hi int64, loIncl, hiIncl bool) (int, error) {
	n, err := c.inner.CountTimestampRange(lo, hi, loIncl, hiIncl)
	return n, mapStructuralErr(err)
}

func (c *StructuralColumn) clampTimestampUnitBounds(lo, hi int64, loIncl, hiIncl bool) (uint64, uint64, bool) {
	return c.inner.ClampTimestampUnitBounds(lo, hi, loIncl, hiIncl)
}

func parseTimestampStrict(b []byte) (nanos int64, sep byte, frac uint8, suffix []byte, ok bool) {
	return structural.ParseTimestampStrict(b)
}

func unpackBitsAt(data []byte, row int, width uint8) uint64 {
	return structural.UnpackBitsAt(data, row, width)
}

func countStructuralRangeU32Scalar(data []byte, rows int, lo, hi uint32) int {
	return structural.CountRangeU32Scalar(data, rows, lo, hi)
}
