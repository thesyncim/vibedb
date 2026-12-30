package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibecodec/columnarleaf"
	"github.com/thesyncim/vibecodec/columnbatch"
)

const (
	columnarPrimaryMagic       = "VCSB"
	columnarKeyRestartInterval = 16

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

func readColumnarRestartHead(data []byte, block, tableBytes int) (head []byte, off, nextCursor int, ok bool) {
	pos := block * 4
	offU := binary.LittleEndian.Uint32(data[pos : pos+4])
	if offU < uint32(tableBytes) || uint64(offU) >= uint64(len(data)) {
		return nil, 0, 0, false
	}
	off = int(offU)
	if block == 0 && off != tableBytes {
		return nil, 0, 0, false
	}
	klen, n := binary.Uvarint(data[off:])
	if n <= 0 || klen == 0 || klen > CommonPrimaryLeafMaxKeyBytes || uint64(len(data)-off-n) < klen {
		return nil, 0, 0, false
	}
	start := off + n
	end := start + int(klen)
	return data[start:end], off, end, true
}

// FindKeyInKeyBlock searches a standalone front-coded VCSB keyBlock (such as
// one gathered from a wide leaf's key overflow chain) directly using its 16-row
// restart anchors with 0 heap allocations. Returns (rowIdx, found, ok) where
// ok == false indicates a corrupt/malformed keyBlock.
func FindKeyInKeyBlock(data []byte, rows int, key []byte) (rowIdx int, found bool, ok bool) {
	if rows == 0 {
		return 0, false, len(data) == 0
	}
	if rows < 0 || rows > ColumnarWideLeafMaxRows {
		return 0, false, false
	}
	numBlocks := (rows + columnarKeyRestartInterval - 1) / columnarKeyRestartInterval
	tableBytes := numBlocks * 4
	if tableBytes > len(data) {
		return 0, false, false
	}
	if _, _, _, headOK := readColumnarRestartHead(data, 0, tableBytes); !headOK {
		return 0, false, false
	}
	if len(key) == 0 {
		return 0, false, true
	}
	lo, hi := 0, numBlocks
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		head, _, _, headOK := readColumnarRestartHead(data, mid, tableBytes)
		if !headOK {
			return 0, false, false
		}
		c := bytes.Compare(head, key)
		if c == 0 {
			return mid * columnarKeyRestartInterval, true, true
		}
		if c < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return 0, false, true
	}
	block := lo - 1
	rowStart := block * columnarKeyRestartInterval
	rowEnd := min(rowStart+columnarKeyRestartInterval, rows)
	head, blockOff, cursor, headOK := readColumnarRestartHead(data, block, tableBytes)
	if !headOK {
		return 0, false, false
	}
	blockEnd := len(data)
	if block+1 < numBlocks {
		nextOffU := binary.LittleEndian.Uint32(data[(block+1)*4 : (block+1)*4+4])
		if uint64(nextOffU) <= uint64(blockOff) || uint64(nextOffU) > uint64(len(data)) {
			return 0, false, false
		}
		blockEnd = int(nextOffU)
	}
	if cursor > blockEnd {
		return 0, false, false
	}
	if rowStart+1 >= rowEnd {
		return 0, false, cursor == blockEnd
	}
	blockData := data[:blockEnd]
	var scratch [CommonPrimaryLeafMaxKeyBytes]byte
	candidate := append(scratch[:0], head...)
	for row := rowStart + 1; row < rowEnd; row++ {
		if cursor >= blockEnd {
			return 0, false, false
		}
		tag := blockData[cursor]
		cursor++
		var shared, suffixLen int
		if tag != 0xff {
			shared = int(tag >> 4)
			suffixLen = int(tag & 0x0f)
		} else {
			s, sn := binary.Uvarint(blockData[cursor:])
			if sn <= 0 || s > CommonPrimaryLeafMaxKeyBytes {
				return 0, false, false
			}
			cursor += sn
			l, ln := binary.Uvarint(blockData[cursor:])
			if ln <= 0 || l > CommonPrimaryLeafMaxKeyBytes {
				return 0, false, false
			}
			cursor += ln
			shared, suffixLen = int(s), int(l)
		}
		if shared > len(candidate) || suffixLen > blockEnd-cursor || shared+suffixLen == 0 || shared+suffixLen > CommonPrimaryLeafMaxKeyBytes {
			return 0, false, false
		}
		candidate = append(candidate[:shared], blockData[cursor:cursor+suffixLen]...)
		cursor += suffixLen
		c := bytes.Compare(candidate, key)
		if c == 0 {
			return row, true, true
		}
		if c > 0 {
			return 0, false, true
		}
	}
	return 0, false, cursor == blockEnd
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
