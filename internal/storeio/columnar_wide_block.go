package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

const (
	// Additive flag bits on "VCSB" payload byte 5. Legacy v1 leaves have flags == 0.
	columnarFlagWideSkip       uint8 = 1 << 0 // inline WSK1 skip metadata + optional VTT1 filters
	columnarFlagStripeOverflow uint8 = 1 << 1 // raw VCSB wide stripe stored in chained PageOverflow extents
	columnarFlagKeysOverflow   uint8 = 1 << 2 // front-coded keyBlock stored in chained PageOverflow extents
	columnarFlagKnown                = columnarFlagWideSkip | columnarFlagStripeOverflow | columnarFlagKeysOverflow

	// ColumnarWideLeafMaxRows is the maximum number of rows stored in one wide
	// cold "VCSB" block (matching columnbatch.MaxWideStripeRows).
	ColumnarWideLeafMaxRows = columnbatch.MaxWideStripeRows

	// ColumnarWideMaxStripeBytes bounds the uncompressed VCSB wide stripe payload
	// stored inline or in chained <= 64 KiB PageOverflow extents.
	ColumnarWideMaxStripeBytes = 4 << 20

	// ColumnarWideSkipMagic identifies the CRC32C-protected inline skip trailer.
	ColumnarWideSkipMagic = "WSK1"
	// ColumnarWideSkipVersion is the wire version of the WSK1 skip trailer.
	ColumnarWideSkipVersion = uint8(1)
	// ColumnarWideSkipMaxBoundBytes caps truncated min/max byte prefixes stored
	// in WSK1 so wide leaves stay compact inside <= 64 KiB PagePrimaryLeaf extents.
	ColumnarWideSkipMaxBoundBytes = 64

	// ColumnarWideSkipMaxInlineVTT1BytesPerCol caps each column's inline VTT1
	// token+trigram filter inside a wide <= 64 KiB leaf. High-cardinality unique
	// columns (such as UUIDs or trace_id values) exceed this budget and have low
	// filter skip selectivity, so their VTT1 filter is omitted while preserving
	// their min/max bounds.
	ColumnarWideSkipMaxInlineVTT1BytesPerCol = 8 << 10

	// ColumnarWideSkipMaxTotalBytes bounds the total WSK1 skip trailer size so
	// header + worst-case overflow refs + first/last keys + WSK1 always fit
	// cleanly inside a <= 64 KiB PagePrimaryLeaf extent.
	ColumnarWideSkipMaxTotalBytes = 56 << 10

	columnarWideSkipHeaderBytes  = 12 // magic(4) + ver(1) + flags(1) + colCount(2) + crc32c(4)
	columnarWideOverflowRefBytes = PageRefSize + 4

	// Per-column skip descriptor flags inside WSK1.
	wideSkipAllNull      uint8 = 1 << 0
	wideSkipHasNull      uint8 = 1 << 1
	wideSkipHasMinMax    uint8 = 1 << 2
	wideSkipHasVTT1      uint8 = 1 << 3
	wideSkipMaxTruncated uint8 = 1 << 4
	wideSkipAllColFlags        = wideSkipAllNull | wideSkipHasNull | wideSkipHasMinMax | wideSkipHasVTT1 | wideSkipMaxTruncated
)

// ColumnarWideLeafBuilder owns reusable scratch buffers for encoding wide
// "VCSB" primary leaves and their inline WSK1/VTT1 skip metadata.
type ColumnarWideLeafBuilder struct {
	payload    []byte
	keyBlock   []byte
	skipMeta   []byte
	vttScratch VSK1TokenScratch
	tokSet     vsk1HashSet
	triSet     vsk1HashSet
	rawHashes  []uint64
	valSeen    []uint32
}

// Reset clears scratch lengths while retaining capacities for warm reuse.
func (b *ColumnarWideLeafBuilder) Reset() {
	if b == nil {
		return
	}
	b.payload = b.payload[:0]
	b.keyBlock = b.keyBlock[:0]
	b.skipMeta = b.skipMeta[:0]
	b.vttScratch.Reset()
	b.tokSet.uniq = b.tokSet.uniq[:0]
	b.triSet.uniq = b.triSet.uniq[:0]
	b.rawHashes = b.rawHashes[:0]
}

// EncodeColumnarKeyBlockInto encodes strictly sorted primary keys into the
// canonical restart-anchor front-coded keyBlock format.
func EncodeColumnarKeyBlockInto(dst []byte, keys [][]byte) ([]byte, error) {
	if len(keys) > ColumnarWideLeafMaxRows {
		return dst, fmt.Errorf("%w: wide key count %d exceeds %d", ErrInvalidWrite, len(keys), ColumnarWideLeafMaxRows)
	}
	for i := range keys {
		if len(keys[i]) == 0 || len(keys[i]) > CommonPrimaryLeafMaxKeyBytes {
			return dst, fmt.Errorf("%w: wide key length", ErrInvalidWrite)
		}
		if i > 0 && bytes.Compare(keys[i-1], keys[i]) >= 0 {
			return dst, fmt.Errorf("%w: wide keys not strictly sorted", ErrInvalidWrite)
		}
	}
	return encodeColumnarKeyBlock(dst, keys), nil
}

// BuildColumnarWideLeafInline seals a wide "VCSB" leaf 100% inline (zero
// overflow pages) if header + keyBlock + stripeData + skipMeta fits in
// CommonPrimaryLeafMaxExtentBytes (64 KiB). Returns (nil, false, nil) if it
// exceeds 64 KiB so the caller can spill via BuildColumnarWideLeafExternal.
func BuildColumnarWideLeafInline(
	dst []byte,
	header CommonPrimaryLeafHeader,
	keyBlock []byte,
	stripeData []byte,
	skipMeta []byte,
	rowCount, colCount int,
	builder *ColumnarWideLeafBuilder,
) ([]byte, bool, error) {
	if rowCount < 0 || rowCount > ColumnarWideLeafMaxRows || colCount <= 0 || colCount > columnbatch.MaxBatchCols {
		return nil, false, fmt.Errorf("%w: wide inline counts", ErrInvalidWrite)
	}
	if len(stripeData) > ColumnarWideMaxStripeBytes {
		return nil, false, fmt.Errorf("%w: wide stripe exceeds 4 MiB", ErrInvalidWrite)
	}
	totalPayload := uint64(columnarPrimaryHeaderBytes) + uint64(len(keyBlock)) + uint64(len(stripeData)) + uint64(len(skipMeta))
	if totalPayload > uint64(CommonPrimaryLeafMaxExtentBytes-PageHeaderSize-PageTrailerSize) {
		return nil, false, nil
	}
	n := int(totalPayload)
	var p []byte
	if builder != nil {
		if cap(builder.payload) < n {
			builder.payload = make([]byte, n)
		}
		p = builder.payload[:n]
	} else {
		p = make([]byte, n)
	}
	copy(p[0:4], columnarPrimaryMagic)
	p[4] = ColumnarPrimaryLeafVersion
	p[5] = columnarFlagWideSkip
	binary.LittleEndian.PutUint16(p[6:8], uint16(colCount))
	binary.LittleEndian.PutUint32(p[8:12], uint32(rowCount))
	binary.LittleEndian.PutUint32(p[12:16], uint32(len(keyBlock)))
	binary.LittleEndian.PutUint32(p[16:20], uint32(len(stripeData)))
	binary.LittleEndian.PutUint32(p[20:24], uint32(len(skipMeta)))
	off := columnarPrimaryHeaderBytes
	copy(p[off:], keyBlock)
	off += len(keyBlock)
	copy(p[off:], stripeData)
	off += len(stripeData)
	copy(p[off:], skipMeta)
	page, err := sealColumnarPayload(dst, header, p)
	if err != nil {
		return nil, false, err
	}
	return page, true, nil
}

// BuildColumnarWideLeafExternal seals a <= 64 KiB wide "VCSB" PagePrimaryLeaf
// whose stripe payload (and optionally keyBlock) resides in chained <= 64 KiB
// PageOverflow extents inside the same durable table file.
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
	if rowCount < 0 || rowCount > ColumnarWideLeafMaxRows || colCount <= 0 || colCount > columnbatch.MaxBatchCols {
		return nil, fmt.Errorf("%w: wide external counts", ErrInvalidWrite)
	}
	flags := columnarFlagWideSkip
	var keySectionLen int
	if keysOverflow {
		if keyOverflowHead == (PageRef{}) || keyOverflowHead.Kind != PageOverflow ||
			len(firstKey) == 0 || len(firstKey) > CommonPrimaryLeafMaxKeyBytes ||
			len(lastKey) == 0 || len(lastKey) > CommonPrimaryLeafMaxKeyBytes ||
			bytes.Compare(firstKey, lastKey) > 0 || keyBlockTotal == 0 {
			return nil, fmt.Errorf("%w: wide external key overflow metadata", ErrInvalidWrite)
		}
		flags |= columnarFlagKeysOverflow
		keySectionLen = columnarWideOverflowRefBytes + 2 + len(firstKey) + 2 + len(lastKey)
	} else {
		keySectionLen = len(inlineKeyBlock)
	}
	var stripeSectionLen int
	if stripeOverflow {
		if stripeOverflowHead == (PageRef{}) || stripeOverflowHead.Kind != PageOverflow ||
			stripeTotal == 0 || stripeTotal > ColumnarWideMaxStripeBytes {
			return nil, fmt.Errorf("%w: wide external stripe overflow metadata", ErrInvalidWrite)
		}
		flags |= columnarFlagStripeOverflow
		stripeSectionLen = columnarWideOverflowRefBytes
	} else {
		if len(inlineStripe) > ColumnarWideMaxStripeBytes {
			return nil, fmt.Errorf("%w: wide stripe exceeds 4 MiB", ErrInvalidWrite)
		}
		stripeSectionLen = len(inlineStripe)
	}

	totalPayload := uint64(columnarPrimaryHeaderBytes) + uint64(keySectionLen) + uint64(stripeSectionLen) + uint64(len(skipMeta))
	if totalPayload > uint64(CommonPrimaryLeafMaxExtentBytes-PageHeaderSize-PageTrailerSize) {
		return nil, ErrCommonPrimaryLeafFull
	}
	n := int(totalPayload)
	var p []byte
	if builder != nil {
		if cap(builder.payload) < n {
			builder.payload = make([]byte, n)
		}
		p = builder.payload[:n]
	} else {
		p = make([]byte, n)
	}
	copy(p[0:4], columnarPrimaryMagic)
	p[4] = ColumnarPrimaryLeafVersion
	p[5] = flags
	binary.LittleEndian.PutUint16(p[6:8], uint16(colCount))
	binary.LittleEndian.PutUint32(p[8:12], uint32(rowCount))
	binary.LittleEndian.PutUint32(p[12:16], uint32(keySectionLen))
	binary.LittleEndian.PutUint32(p[16:20], uint32(stripeSectionLen))
	binary.LittleEndian.PutUint32(p[20:24], uint32(len(skipMeta)))
	off := columnarPrimaryHeaderBytes
	if keysOverflow {
		encodePageRef(p[off:off+PageRefSize], keyOverflowHead)
		off += PageRefSize
		binary.LittleEndian.PutUint32(p[off:off+4], keyBlockTotal)
		off += 4
		binary.LittleEndian.PutUint16(p[off:off+2], uint16(len(firstKey)))
		off += 2
		copy(p[off:], firstKey)
		off += len(firstKey)
		binary.LittleEndian.PutUint16(p[off:off+2], uint16(len(lastKey)))
		off += 2
		copy(p[off:], lastKey)
		off += len(lastKey)
	} else {
		copy(p[off:], inlineKeyBlock)
		off += len(inlineKeyBlock)
	}
	if stripeOverflow {
		encodePageRef(p[off:off+PageRefSize], stripeOverflowHead)
		off += PageRefSize
		binary.LittleEndian.PutUint32(p[off:off+4], stripeTotal)
		off += 4
	} else {
		copy(p[off:], inlineStripe)
		off += len(inlineStripe)
	}
	copy(p[off:], skipMeta)
	return sealColumnarPayload(dst, header, p)
}

func openColumnarWideLeafPayload(
	payload []byte,
	pageHeader PageHeader,
	bucket BucketID,
	fullValidate bool,
) (ColumnarPrimaryLeafView, error) {
	corrupt := func(what string) (ColumnarPrimaryLeafView, error) {
		return ColumnarPrimaryLeafView{}, fmt.Errorf("%w: wide columnar leaf %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	flags := payload[5]
	if flags&^columnarFlagKnown != 0 || flags&columnarFlagWideSkip == 0 {
		return corrupt("flags")
	}
	colCount := int(binary.LittleEndian.Uint16(payload[6:8]))
	rowCountU32 := binary.LittleEndian.Uint32(payload[8:12])
	keySecLenU32 := binary.LittleEndian.Uint32(payload[12:16])
	stripeSecLenU32 := binary.LittleEndian.Uint32(payload[16:20])
	skipLenU32 := binary.LittleEndian.Uint32(payload[20:24])
	if colCount <= 0 || colCount > columnbatch.MaxBatchCols || rowCountU32 > ColumnarWideLeafMaxRows {
		return corrupt("counts")
	}
	if uint64(columnarPrimaryHeaderBytes)+uint64(keySecLenU32)+uint64(stripeSecLenU32)+uint64(skipLenU32) != uint64(len(payload)) {
		return corrupt("section bounds")
	}
	rows := int(rowCountU32)
	off := columnarPrimaryHeaderBytes
	keySec := payload[off : off+int(keySecLenU32)]
	off += int(keySecLenU32)
	stripeSec := payload[off : off+int(stripeSecLenU32)]
	off += int(stripeSecLenU32)
	skipSec := payload[off : off+int(skipLenU32)]

	view := ColumnarPrimaryLeafView{
		header: CommonPrimaryLeafHeader{
			StoreID:    pageHeader.StoreID,
			Generation: pageHeader.Generation,
			Bucket:     bucket,
			PageSize:   pageHeader.PageSize,
		},
		flags:       flags,
		rows:        rows,
		cols:        colCount,
		skipSection: skipSec,
	}

	if flags&columnarFlagKeysOverflow != 0 {
		if len(keySec) < columnarWideOverflowRefBytes+4 {
			return corrupt("key overflow header truncated")
		}
		if !pageRefReservedZero(keySec[:PageRefSize]) {
			return corrupt("key overflow ref reserved bytes")
		}
		kRef := decodePageRef(keySec[:PageRefSize])
		kTotal := binary.LittleEndian.Uint32(keySec[PageRefSize : PageRefSize+4])
		if kRef == (PageRef{}) || kRef.Kind != PageOverflow || kTotal == 0 {
			return corrupt("key overflow ref invalid")
		}
		kpos := columnarWideOverflowRefBytes
		fkLen := int(binary.LittleEndian.Uint16(keySec[kpos : kpos+2]))
		kpos += 2
		if fkLen == 0 || fkLen > CommonPrimaryLeafMaxKeyBytes || kpos+fkLen+2 > len(keySec) {
			return corrupt("key overflow firstKey bounds")
		}
		fk := keySec[kpos : kpos+fkLen]
		kpos += fkLen
		lkLen := int(binary.LittleEndian.Uint16(keySec[kpos : kpos+2]))
		kpos += 2
		if lkLen == 0 || lkLen > CommonPrimaryLeafMaxKeyBytes || kpos+lkLen != len(keySec) {
			return corrupt("key overflow lastKey bounds")
		}
		lk := keySec[kpos : kpos+lkLen]
		if bytes.Compare(fk, lk) > 0 {
			return corrupt("key overflow firstKey > lastKey")
		}
		view.keyOverflowHead = kRef
		view.keyBlockTotal = kTotal
		view.extFirstKey = fk
		view.extLastKey = lk
	} else {
		view.keyBlock = keySec
		if rows == 0 && len(keySec) != 0 {
			return corrupt("non-empty key block for zero rows")
		}
		if rows > 0 {
			numRestarts := (rows + columnarKeyRestartInterval - 1) / columnarKeyRestartInterval
			if uint64(numRestarts)*4 > uint64(len(keySec)) {
				return corrupt("restart table bounds")
			}
		}
		if fullValidate {
			if err := validateColumnarKeyBlock(keySec, rows); err != nil {
				return corrupt(err.Error())
			}
		}
	}

	if flags&columnarFlagStripeOverflow != 0 {
		if len(stripeSec) != columnarWideOverflowRefBytes {
			return corrupt("stripe overflow header length")
		}
		if !pageRefReservedZero(stripeSec[:PageRefSize]) {
			return corrupt("stripe overflow ref reserved bytes")
		}
		sRef := decodePageRef(stripeSec[:PageRefSize])
		sTotal := binary.LittleEndian.Uint32(stripeSec[PageRefSize : PageRefSize+4])
		if sRef == (PageRef{}) || sRef.Kind != PageOverflow || sTotal == 0 || sTotal > ColumnarWideMaxStripeBytes {
			return corrupt("stripe overflow ref invalid")
		}
		view.stripeOverflowHead = sRef
		view.stripeTotal = sTotal
	} else {
		view.stripeData = stripeSec
		if fullValidate {
			sCols, sRows, err := columnbatch.ValidateWideStripe(stripeSec)
			if err != nil {
				return ColumnarPrimaryLeafView{}, fmt.Errorf("%w: wide stripe: %w", ErrCommonPrimaryLeafCorrupt, err)
			}
			if sCols != colCount || sRows != rows {
				return corrupt("stripe header count mismatch")
			}
		}
	}

	if fullValidate {
		if _, err := OpenWideBlockSkipView(skipSec, colCount); err != nil {
			return ColumnarPrimaryLeafView{}, err
		}
	} else if len(skipSec) < columnarWideSkipHeaderBytes || string(skipSec[0:4]) != ColumnarWideSkipMagic {
		return corrupt("skip magic")
	}
	return view, nil
}

// ColumnarWideLeafView is a zero-copy immutable view over a validated wide
// "VCSB" leaf (either inline or backed by chained <= 64 KiB PageOverflow extents).
type ColumnarWideLeafView struct {
	leaf ColumnarPrimaryLeafView
	skip WideBlockSkipView
}

// OpenColumnarWideLeafView validates and opens a wide (or legacy v1) "VCSB"
// primary leaf from raw page bytes with zero heap allocations.
func OpenColumnarWideLeafView(
	src []byte,
	storeID [16]byte,
	bucket BucketID,
	expected PageRef,
	selectingGeneration uint64,
	bounds CommonPrimaryLeafBounds,
) (ColumnarWideLeafView, error) {
	v, err := OpenColumnarPrimaryLeaf(src, storeID, bucket, expected, selectingGeneration, bounds)
	if err != nil {
		return ColumnarWideLeafView{}, err
	}
	return wideViewFromLeaf(v)
}

// AdmittedCachedColumnarWideLeaf opens an already PageCache-admitted wide
// (or legacy v1) "VCSB" leaf with zero heap allocations.
func AdmittedCachedColumnarWideLeaf(
	pageHeader PageHeader,
	payload []byte,
	storeID [16]byte,
	bucket BucketID,
) (ColumnarWideLeafView, bool) {
	v, ok := AdmittedCachedColumnarPrimaryLeaf(pageHeader, payload, storeID, bucket)
	if !ok {
		return ColumnarWideLeafView{}, false
	}
	wv, err := wideViewFromLeaf(v)
	if err != nil {
		return ColumnarWideLeafView{}, false
	}
	return wv, true
}

func wideViewFromLeaf(v ColumnarPrimaryLeafView) (ColumnarWideLeafView, error) {
	wv := ColumnarWideLeafView{leaf: v}
	if v.flags&columnarFlagWideSkip != 0 {
		// Reconstruct zero-copy view without re-hashing CRC when trusted.
		if len(v.skipSection) < columnarWideSkipHeaderBytes || string(v.skipSection[0:4]) != ColumnarWideSkipMagic {
			return ColumnarWideLeafView{}, ErrCommonPrimaryLeafCorrupt
		}
		colCount := int(binary.LittleEndian.Uint16(v.skipSection[6:8]))
		if colCount != v.cols {
			return ColumnarWideLeafView{}, ErrCommonPrimaryLeafCorrupt
		}
		wv.skip = WideBlockSkipView{raw: v.skipSection, colCount: colCount}
	}
	return wv, nil
}

// Leaf returns the underlying ColumnarPrimaryLeafView.
func (w ColumnarWideLeafView) Leaf() ColumnarPrimaryLeafView { return w.leaf }

// Header returns the leaf's CommonPrimaryLeafHeader.
func (w ColumnarWideLeafView) Header() CommonPrimaryLeafHeader { return w.leaf.header }

// Rows returns the number of rows in the block.
func (w ColumnarWideLeafView) Rows() int { return w.leaf.rows }

// Cols returns the number of columns in the block.
func (w ColumnarWideLeafView) Cols() int { return w.leaf.cols }

// IsWide reports whether this leaf carries the wide WSK1 skip trailer.
func (w ColumnarWideLeafView) IsWide() bool { return w.leaf.flags&columnarFlagWideSkip != 0 }

// SkipMeta returns the zero-copy WideBlockSkipView (Valid() == false for legacy v1 leaves).
func (w ColumnarWideLeafView) SkipMeta() WideBlockSkipView { return w.skip }

// HasStripeOverflow reports whether the VCSB stripe is stored in PageOverflow extents.
func (w ColumnarWideLeafView) HasStripeOverflow() bool {
	return w.leaf.flags&columnarFlagStripeOverflow != 0
}

// HasKeysOverflow reports whether the keyBlock is stored in PageOverflow extents.
func (w ColumnarWideLeafView) HasKeysOverflow() bool {
	return w.leaf.flags&columnarFlagKeysOverflow != 0
}

// InlineStripe returns the zero-copy raw VCSB stripe slice when stored inline.
func (w ColumnarWideLeafView) InlineStripe() []byte { return w.leaf.stripeData }

// StripeOverflowHead returns the head PageRef of the stripe overflow chain.
func (w ColumnarWideLeafView) StripeOverflowHead() PageRef { return w.leaf.stripeOverflowHead }

// StripeTotalBytes returns the total byte length of the raw VCSB stripe.
func (w ColumnarWideLeafView) StripeTotalBytes() uint32 {
	if w.HasStripeOverflow() {
		return w.leaf.stripeTotal
	}
	return uint32(len(w.leaf.stripeData))
}

// KeyOverflowHead returns the head PageRef of the keyBlock overflow chain.
func (w ColumnarWideLeafView) KeyOverflowHead() PageRef { return w.leaf.keyOverflowHead }

// KeyBlockTotalBytes returns the total byte length of the encoded keyBlock.
func (w ColumnarWideLeafView) KeyBlockTotalBytes() uint32 {
	if w.HasKeysOverflow() {
		return w.leaf.keyBlockTotal
	}
	return uint32(len(w.leaf.keyBlock))
}

// FirstKey returns the block's minimum primary key (zero-copy).
func (w ColumnarWideLeafView) FirstKey() ([]byte, bool) { return w.leaf.FirstKey() }

// LastKey returns the block's maximum primary key (appended to dst when inline).
func (w ColumnarWideLeafView) LastKey(dst []byte) ([]byte, bool) {
	if w.HasKeysOverflow() {
		return append(dst, w.leaf.extLastKey...), len(w.leaf.extLastKey) > 0
	}
	if w.leaf.rows == 0 {
		return dst, false
	}
	return w.leaf.AppendKey(dst, w.leaf.rows-1)
}
