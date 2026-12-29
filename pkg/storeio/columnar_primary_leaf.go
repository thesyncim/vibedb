package storeio

import (
	"errors"

	"github.com/thesyncim/vibecodec/columnarleaf"
	"github.com/thesyncim/vibecodec/columnbatch"
)

const (
	columnarPrimaryMagic = "VCSB"

	ColumnarPrimaryLeafVersion               = columnarleaf.ColumnarPrimaryLeafVersion
	ColumnarPrimaryLeafMaxRows               = columnarleaf.ColumnarPrimaryLeafMaxRows
	ColumnarPrimaryLeafMaxPayload            = columnarleaf.ColumnarPrimaryLeafMaxPayload
	ColumnarWideLeafMaxRows                  = columnarleaf.ColumnarWideLeafMaxRows
	ColumnarWideMaxStripeBytes               = columnarleaf.ColumnarWideMaxStripeBytes
	ColumnarWideSkipMagic                    = columnarleaf.ColumnarWideSkipMagic
	ColumnarWideSkipVersion                  = columnarleaf.ColumnarWideSkipVersion
	ColumnarWideSkipMaxBoundBytes            = columnarleaf.ColumnarWideSkipMaxBoundBytes
	ColumnarWideSkipMaxInlineVTT1BytesPerCol = columnarleaf.ColumnarWideSkipMaxInlineVTT1BytesPerCol
	ColumnarWideSkipMaxTotalBytes            = columnarleaf.ColumnarWideSkipMaxTotalBytes
)

// Type aliases and zero-cost view wrappers backed by
// github.com/thesyncim/vibecodec/columnarleaf.
type (
	ColumnarPrimaryLeafBuilder = columnarleaf.ColumnarPrimaryLeafBuilder
	ColumnarWideLeafBuilder    = columnarleaf.ColumnarWideLeafBuilder
	WideBlockSkipView          = columnarleaf.WideBlockSkipView
)

// ColumnarPrimaryLeafView wraps columnarleaf.ColumnarPrimaryLeafView, converting
// Header, StripeOverflowHead, and KeyOverflowHead to storeio types.
type ColumnarPrimaryLeafView struct {
	columnarleaf.ColumnarPrimaryLeafView
}

func (v ColumnarPrimaryLeafView) Header() CommonPrimaryLeafHeader {
	return fromColumnarLeafHeader(v.ColumnarPrimaryLeafView.Header())
}

func (v ColumnarPrimaryLeafView) StripeOverflowHead() PageRef {
	return fromColumnarPageRef(v.ColumnarPrimaryLeafView.StripeOverflowHead())
}

func (v ColumnarPrimaryLeafView) KeyOverflowHead() PageRef {
	return fromColumnarPageRef(v.ColumnarPrimaryLeafView.KeyOverflowHead())
}

func (v *ColumnarPrimaryLeafView) EncodeAppended(dst []byte, h CommonPrimaryLeafHeader, key []byte, batch *columnbatch.Batch, b *ColumnarPrimaryLeafBuilder) ([]byte, error) {
	p, err := v.ColumnarPrimaryLeafView.EncodeAppended(dst, toColumnarLeafHeader(h), key, batch, b)
	return p, mapColumnarLeafErr(err)
}

// ColumnarWideLeafView wraps columnarleaf.ColumnarWideLeafView, exposing
// storeio-typed Leaf, Header, and overflow PageRef accessors.
type ColumnarWideLeafView struct {
	ColumnarPrimaryLeafView
	skip WideBlockSkipView
}

func wrapWideLeafView(w columnarleaf.ColumnarWideLeafView) ColumnarWideLeafView {
	return ColumnarWideLeafView{
		ColumnarPrimaryLeafView: ColumnarPrimaryLeafView{w.Leaf()},
		skip:                    w.SkipMeta(),
	}
}

func (w ColumnarWideLeafView) Leaf() ColumnarPrimaryLeafView { return w.ColumnarPrimaryLeafView }
func (w ColumnarWideLeafView) Rows() int                     { return w.Len() }
func (w ColumnarWideLeafView) Cols() int                     { return w.NumCols() }
func (w ColumnarWideLeafView) SkipMeta() WideBlockSkipView   { return w.skip }
func (w ColumnarWideLeafView) LastKey(dst []byte) ([]byte, bool) {
	if w.HasKeysOverflow() {
		ek, ok := w.ExtLastKey()
		return append(dst, ek...), ok
	}
	if w.Len() == 0 {
		return dst, false
	}
	return w.AppendKey(dst, w.Len()-1)
}

func toColumnarLeafHeader(h CommonPrimaryLeafHeader) columnarleaf.CommonPrimaryLeafHeader {
	return columnarleaf.CommonPrimaryLeafHeader{
		StoreID:    h.StoreID,
		Generation: h.Generation,
		Bucket:     columnarleaf.BucketID(h.Bucket),
		PageSize:   h.PageSize,
	}
}

func fromColumnarLeafHeader(h columnarleaf.CommonPrimaryLeafHeader) CommonPrimaryLeafHeader {
	return CommonPrimaryLeafHeader{
		StoreID:    h.StoreID,
		Generation: h.Generation,
		Bucket:     BucketID(h.Bucket),
		PageSize:   h.PageSize,
	}
}

func toColumnarLeafBounds(b CommonPrimaryLeafBounds) columnarleaf.CommonPrimaryLeafBounds {
	return columnarleaf.CommonPrimaryLeafBounds{
		FileEnd:           b.FileEnd,
		NextLogicalID:     b.NextLogicalID,
		AllocationQuantum: b.AllocationQuantum,
	}
}

func toColumnarPageHeader(h PageHeader) columnarleaf.PageHeader {
	return columnarleaf.PageHeader{
		StoreID:       h.StoreID,
		Generation:    h.Generation,
		LogicalID:     h.LogicalID,
		PageSize:      h.PageSize,
		PayloadLength: h.PayloadLength,
		Kind:          columnarleaf.PageKind(h.Kind),
	}
}

func toColumnarPageRef(r PageRef) columnarleaf.PageRef {
	return columnarleaf.PageRef{
		Offset:     r.Offset,
		LogicalID:  r.LogicalID,
		Generation: r.Generation,
		Length:     r.Length,
		Kind:       columnarleaf.PageKind(r.Kind),
	}
}

func fromColumnarPageRef(r columnarleaf.PageRef) PageRef {
	return PageRef{
		Offset:     r.Offset,
		LogicalID:  r.LogicalID,
		Generation: r.Generation,
		Length:     r.Length,
		Kind:       PageKind(r.Kind),
	}
}

func mapColumnarLeafErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, columnarleaf.ErrCommonPrimaryLeafFull) {
		return ErrCommonPrimaryLeafFull
	}
	if errors.Is(err, columnarleaf.ErrCommonPrimaryLeafCorrupt) {
		return errors.Join(ErrCommonPrimaryLeafCorrupt, err)
	}
	if errors.Is(err, columnarleaf.ErrInvalidWrite) && !errors.Is(err, ErrInvalidWrite) {
		return errors.Join(ErrInvalidWrite, err)
	}
	return err
}

func ColumnarPrimaryLeafExtentClass(payloadLen int) int {
	return columnarleaf.ColumnarPrimaryLeafExtentClass(payloadLen)
}

func BuildColumnarPrimaryLeafPayload(keys [][]byte, batch *columnbatch.Batch, builder *ColumnarPrimaryLeafBuilder) ([]byte, error) {
	p, err := columnarleaf.BuildColumnarPrimaryLeafPayload(keys, batch, builder)
	return p, mapColumnarLeafErr(err)
}

func EncodeBestColumnarPrimaryLeaf(
	dst []byte,
	header CommonPrimaryLeafHeader,
	keys [][]byte,
	batch *columnbatch.Batch,
	builder *ColumnarPrimaryLeafBuilder,
) ([]byte, error) {
	p, err := columnarleaf.EncodeBestColumnarPrimaryLeaf(dst, toColumnarLeafHeader(header), keys, batch, builder)
	return p, mapColumnarLeafErr(err)
}

func OpenColumnarPrimaryLeaf(
	src []byte,
	storeID [16]byte,
	bucket BucketID,
	expected PageRef,
	selectingGeneration uint64,
	bounds CommonPrimaryLeafBounds,
) (ColumnarPrimaryLeafView, error) {
	v, err := columnarleaf.OpenColumnarPrimaryLeaf(src, storeID, columnarleaf.BucketID(bucket), toColumnarPageRef(expected), selectingGeneration, toColumnarLeafBounds(bounds))
	return ColumnarPrimaryLeafView{v}, mapColumnarLeafErr(err)
}

func ValidateColumnarPrimaryLeafLoaded(
	pageHeader PageHeader,
	payload []byte,
	storeID [16]byte,
	bucket BucketID,
	expected PageRef,
	selectingGeneration uint64,
	bounds CommonPrimaryLeafBounds,
) error {
	return mapColumnarLeafErr(columnarleaf.ValidateColumnarPrimaryLeafLoaded(
		toColumnarPageHeader(pageHeader), payload, storeID, columnarleaf.BucketID(bucket),
		toColumnarPageRef(expected), selectingGeneration, toColumnarLeafBounds(bounds),
	))
}

func AdmittedCachedColumnarPrimaryLeaf(
	pageHeader PageHeader,
	payload []byte,
	storeID [16]byte,
	bucket BucketID,
) (ColumnarPrimaryLeafView, bool) {
	v, ok := columnarleaf.AdmittedCachedColumnarPrimaryLeaf(
		toColumnarPageHeader(pageHeader), payload, storeID, columnarleaf.BucketID(bucket),
	)
	return ColumnarPrimaryLeafView{v}, ok
}

func DecodeKeyBlockInto(data []byte, rows int, dst [][]byte, arena []byte) ([][]byte, []byte, bool) {
	return columnarleaf.DecodeKeyBlockInto(data, rows, dst, arena)
}

func RestampColumnarPrimaryLeafPage(dst, src []byte, generation uint64, bucket BucketID) error {
	return mapColumnarLeafErr(columnarleaf.RestampColumnarPrimaryLeafPage(dst, src, generation, columnarleaf.BucketID(bucket)))
}

func EncodeColumnarKeyBlockInto(dst []byte, keys [][]byte) ([]byte, error) {
	out, err := columnarleaf.EncodeColumnarKeyBlockInto(dst, keys)
	return out, mapColumnarLeafErr(err)
}

func BuildColumnarWideLeafInline(
	dst []byte,
	header CommonPrimaryLeafHeader,
	keyBlock []byte,
	stripeData []byte,
	skipMeta []byte,
	rowCount, colCount int,
	builder *ColumnarWideLeafBuilder,
) ([]byte, bool, error) {
	p, fitted, err := columnarleaf.BuildColumnarWideLeafInline(dst, toColumnarLeafHeader(header), keyBlock, stripeData, skipMeta, rowCount, colCount, builder)
	return p, fitted, mapColumnarLeafErr(err)
}

func BuildColumnarWideLeafExternal(
	dst []byte,
	header CommonPrimaryLeafHeader,
	rowCount, colCount int,
	inlineKeyBlock []byte,
	keysOverflow bool,
	firstKey, lastKey []byte,
	keyOverflowHead PageRef,
	keyBlockTotal uint32,
	inlineStripe []byte,
	stripeOverflow bool,
	stripeOverflowHead PageRef,
	stripeTotal uint32,
	skipMeta []byte,
	builder *ColumnarWideLeafBuilder,
) ([]byte, error) {
	p, err := columnarleaf.BuildColumnarWideLeafExternal(
		dst, toColumnarLeafHeader(header), rowCount, colCount,
		inlineKeyBlock, keysOverflow, firstKey, lastKey, toColumnarPageRef(keyOverflowHead), keyBlockTotal,
		inlineStripe, stripeOverflow, toColumnarPageRef(stripeOverflowHead), stripeTotal,
		skipMeta, builder,
	)
	return p, mapColumnarLeafErr(err)
}

func OpenColumnarWideLeafView(
	src []byte,
	storeID [16]byte,
	bucket BucketID,
	expected PageRef,
	selectingGeneration uint64,
	bounds CommonPrimaryLeafBounds,
) (ColumnarWideLeafView, error) {
	v, err := columnarleaf.OpenColumnarWideLeafView(src, storeID, columnarleaf.BucketID(bucket), toColumnarPageRef(expected), selectingGeneration, toColumnarLeafBounds(bounds))
	return wrapWideLeafView(v), mapColumnarLeafErr(err)
}

func AdmittedCachedColumnarWideLeaf(
	pageHeader PageHeader,
	payload []byte,
	storeID [16]byte,
	bucket BucketID,
) (ColumnarWideLeafView, bool) {
	v, ok := columnarleaf.AdmittedCachedColumnarWideLeaf(
		toColumnarPageHeader(pageHeader), payload, storeID, columnarleaf.BucketID(bucket),
	)
	return wrapWideLeafView(v), ok
}

func BuildColumnarWideSkipMetaInto(
	dst []byte,
	wb *columnbatch.WideBatch,
	skipTextCols []int,
	builder *ColumnarWideLeafBuilder,
) ([]byte, error) {
	out, err := columnarleaf.BuildColumnarWideSkipMetaInto(dst, wb, skipTextCols, builder)
	return out, mapColumnarLeafErr(err)
}

func StripColumnarWideSkipVTT1Into(dst, src []byte, expectCols int) ([]byte, error) {
	out, err := columnarleaf.StripColumnarWideSkipVTT1Into(dst, src, expectCols)
	return out, mapColumnarLeafErr(err)
}

func OpenWideBlockSkipView(src []byte, expectCols int) (WideBlockSkipView, error) {
	v, err := columnarleaf.OpenWideBlockSkipView(src, expectCols)
	return v, mapColumnarLeafErr(err)
}
