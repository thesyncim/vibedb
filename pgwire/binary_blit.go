package pgwire

import "github.com/thesyncim/vibekit/binaryblit"

// BlitKind selects the columnar binary encoding emitted into PostgreSQL
// binary DataRow messages (formatCode=1).
type BlitKind = binaryblit.Kind

const (
	BlitInt32   = binaryblit.Int32
	BlitInt64   = binaryblit.Int64
	BlitFloat64 = binaryblit.Float64
	BlitUUID    = binaryblit.UUID
	BlitText    = binaryblit.Text
)

// BlitColumn describes one contiguous column stripe to serialize directly into
// PostgreSQL binary DataRow messages.
type BlitColumn = binaryblit.Column

var (
	errBlitInvalidKind    = binaryblit.ErrInvalidKind
	errBlitShortColumn    = binaryblit.ErrShortColumn
	errBlitShortNulls     = binaryblit.ErrShortNulls
	errBlitInvalidOffsets = binaryblit.ErrInvalidOffsets
)

func isNullAt(nulls []byte, row int) bool {
	return len(nulls) != 0 && (nulls[row>>3]>>(uint(row)&7))&1 != 0
}

// BlitBinaryDataRowsInto appends nRows binary DataRow frames directly into dst.
func BlitBinaryDataRowsInto(dst []byte, cols []BlitColumn, nRows int) ([]byte, error) {
	return binaryblit.DataRowsInto(dst, cols, nRows)
}

// BlitSwapInt32LEToBEInto byte-swaps count little-endian int32 values into dst.
func BlitSwapInt32LEToBEInto(dst, src []byte, count int) ([]byte, error) {
	return binaryblit.SwapInt32LEToBEInto(dst, src, count)
}

// BlitSwapInt64LEToBEInto byte-swaps count little-endian int64 values into dst.
func BlitSwapInt64LEToBEInto(dst, src []byte, count int) ([]byte, error) {
	return binaryblit.SwapInt64LEToBEInto(dst, src, count)
}

// BlitFrameInt32LEInto emits count 4-byte length-prefixed big-endian int32 fields.
func BlitFrameInt32LEInto(dst, src []byte, count int) ([]byte, error) {
	return binaryblit.FrameInt32LEInto(dst, src, count)
}

// BlitFrameInt64LEInto emits count 8-byte length-prefixed big-endian int64 fields.
func BlitFrameInt64LEInto(dst, src []byte, count int) ([]byte, error) {
	return binaryblit.FrameInt64LEInto(dst, src, count)
}
