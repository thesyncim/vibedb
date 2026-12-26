package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

const (
	columnarPrimaryMagic       = "VCSB"
	ColumnarPrimaryLeafVersion = uint8(1)
	columnarPrimaryHeaderBytes = 24
	columnarKeyRestartInterval = 16
	ColumnarPrimaryLeafMaxRows = columnbatch.MaxBatchRows
)

// ColumnarPrimaryLeafBuilder owns reusable scratch buffers for encoding "VCSB"
// typed columnar primary leaves without steady-state heap allocations.
type ColumnarPrimaryLeafBuilder struct {
	payload   []byte
	keyBlock  []byte
	stripeBuf []byte
	encoder   columnbatch.StripeEncoder
	size      int // of the payload that EncodeBestColumnarPrimaryLeaf built last
}

// ColumnarPrimaryLeafMaxPayload is the size of the largest payload of a leaf.
const ColumnarPrimaryLeafMaxPayload = CommonPrimaryLeafMaxExtentBytes - PageHeaderSize - PageTrailerSize

// Size returns the payload size of the last EncodeBestColumnarPrimaryLeaf,
// also when it did not fit, and 0 if there was no payload.
func (b *ColumnarPrimaryLeafBuilder) Size() int { return b.size }

// ResetScratch bounds retained temporary encodings after oversized leaf
// attempts. No returned payload may still be in use.
func (b *ColumnarPrimaryLeafBuilder) ResetScratch() {
	b.encoder.ResetScratch()
	if cap(b.payload) > 2*CommonPrimaryLeafMaxExtentBytes {
		b.payload = nil
	}
	if cap(b.keyBlock) > 2*CommonPrimaryLeafMaxExtentBytes {
		b.keyBlock = nil
	}
	if cap(b.stripeBuf) > 2*CommonPrimaryLeafMaxExtentBytes {
		b.stripeBuf = nil
	}
}

// ColumnarPrimaryLeafExtentClass returns the 4 KiB-aligned extent class
// (4/8/12/16/24/32/48/64 KiB) required for a columnar leaf payload of payloadLen
// bytes.
func ColumnarPrimaryLeafExtentClass(payloadLen int) int {
	return compactPrimaryStripeExtentClass(PageHeaderSize + payloadLen + PageTrailerSize)
}

// BuildColumnarPrimaryLeafPayload encodes sorted primary keys and their aligned
// typed columnar batch into a canonical version-1 "VCSB" primary leaf payload.
// The returned slice borrows builder's internal buffer until the next build.
func BuildColumnarPrimaryLeafPayload(
	keys [][]byte,
	batch *columnbatch.Batch,
	builder *ColumnarPrimaryLeafBuilder,
) ([]byte, error) {
	if builder == nil || batch == nil {
		return nil, fmt.Errorf("%w: columnar leaf input", ErrInvalidWrite)
	}
	rows := batch.Rows
	if rows < 0 || rows > ColumnarPrimaryLeafMaxRows || len(keys) != rows {
		return nil, fmt.Errorf("%w: columnar leaf row count mismatch", ErrInvalidWrite)
	}
	if len(batch.Cols) > columnbatch.MaxBatchCols {
		return nil, fmt.Errorf("%w: columnar leaf col count", ErrInvalidWrite)
	}
	for i := range rows {
		if len(keys[i]) == 0 || len(keys[i]) > CommonPrimaryLeafMaxKeyBytes {
			return nil, fmt.Errorf("%w: columnar leaf key length", ErrInvalidWrite)
		}
		if i > 0 && bytes.Compare(keys[i-1], keys[i]) >= 0 {
			return nil, fmt.Errorf("%w: columnar leaf keys not strictly sorted", ErrInvalidWrite)
		}
	}

	keyBlock := encodeColumnarKeyBlock(builder.keyBlock[:0], keys)
	return builder.buildPayload(keyBlock, batch)
}

func (builder *ColumnarPrimaryLeafBuilder) buildPayload(keyBlock []byte, batch *columnbatch.Batch) ([]byte, error) {
	builder.keyBlock = keyBlock
	rows := batch.Rows
	stripeData, err := builder.encoder.EncodeBatch(builder.stripeBuf[:0], batch)
	if err != nil {
		return nil, fmt.Errorf("%w: columnar stripe encode: %w", ErrInvalidWrite, err)
	}
	builder.stripeBuf = stripeData

	totalLen := uint64(columnarPrimaryHeaderBytes) + uint64(len(keyBlock)) + uint64(len(stripeData))
	if totalLen > uint64(MaxPhysicalPageSize) {
		return nil, ErrCommonPrimaryLeafFull
	}
	n := int(totalLen)
	if cap(builder.payload) < n {
		builder.payload = make([]byte, n, min(int(MaxPhysicalPageSize), max(n, 2*cap(builder.payload))))
	} else {
		builder.payload = builder.payload[:n]
	}
	p := builder.payload
	copy(p[0:4], columnarPrimaryMagic)
	p[4] = ColumnarPrimaryLeafVersion
	p[5] = 0 // flags
	binary.LittleEndian.PutUint16(p[6:8], uint16(len(batch.Cols)))
	binary.LittleEndian.PutUint32(p[8:12], uint32(rows))
	binary.LittleEndian.PutUint32(p[12:16], uint32(len(keyBlock)))
	binary.LittleEndian.PutUint32(p[16:20], uint32(len(stripeData)))
	binary.LittleEndian.PutUint32(p[20:24], 0) // reserved
	copy(p[columnarPrimaryHeaderBytes:], keyBlock)
	copy(p[columnarPrimaryHeaderBytes+len(keyBlock):], stripeData)
	return p, nil
}

// EncodeBestColumnarPrimaryLeaf encodes a sorted keyed columnbatch into a
// sealed PagePrimaryLeaf at its smallest extent class (4/8/12/16/24/32/48/64 KiB).
// Returns ErrCommonPrimaryLeafFull if the encoded leaf exceeds
// CommonPrimaryLeafMaxExtentBytes (64 KiB).
func EncodeBestColumnarPrimaryLeaf(
	dst []byte,
	header CommonPrimaryLeafHeader,
	keys [][]byte,
	batch *columnbatch.Batch,
	builder *ColumnarPrimaryLeafBuilder,
) ([]byte, error) {
	if builder == nil {
		return nil, fmt.Errorf("%w: columnar leaf builder", ErrInvalidWrite)
	}
	builder.size = 0
	payloadBytes, err := BuildColumnarPrimaryLeafPayload(keys, batch, builder)
	if err != nil {
		return nil, err
	}
	builder.size = len(payloadBytes)
	return sealColumnarPayload(dst, header, payloadBytes)
}

func sealColumnarPayload(dst []byte, header CommonPrimaryLeafHeader, payloadBytes []byte) ([]byte, error) {
	extent := ColumnarPrimaryLeafExtentClass(len(payloadBytes))
	if extent > CommonPrimaryLeafMaxExtentBytes {
		return nil, ErrCommonPrimaryLeafFull
	}
	if extent > len(dst) {
		return nil, fmt.Errorf("%w: columnar leaf destination buffer too small", ErrInvalidWrite)
	}
	header.PageSize = uint32(extent)
	return encodeColumnarPrimaryLeafPayload(dst[:extent], header, payloadBytes)
}

func encodeColumnarPrimaryLeafPayload(
	dst []byte,
	header CommonPrimaryLeafHeader,
	payloadBytes []byte,
) ([]byte, error) {
	extent := int(header.PageSize)
	logicalID, logicalOK := CommonPrimaryLeafLogicalID(header.Bucket)
	if !logicalOK || header.StoreID == ([16]byte{}) || header.Generation == 0 ||
		extent < int(physicalPageQuantum) || extent%int(physicalPageQuantum) != 0 ||
		extent > int(MaxPhysicalPageSize) || len(dst) < extent ||
		len(payloadBytes) > extent-PageHeaderSize-PageTrailerSize {
		return nil, fmt.Errorf("%w: columnar leaf page", ErrInvalidWrite)
	}
	payload, err := InitPage(dst, PageHeader{
		StoreID:       header.StoreID,
		Generation:    header.Generation,
		LogicalID:     logicalID,
		PageSize:      header.PageSize,
		PayloadLength: uint32(len(payloadBytes)),
		Kind:          PagePrimaryLeaf,
	})
	if err != nil {
		return nil, err
	}
	copy(payload, payloadBytes)
	page := dst[:extent]
	if _, err := sealInitializedPage(page); err != nil {
		return nil, err
	}
	return page, nil
}

// encodeColumnarKeyBlock encodes strictly sorted keys into a compact
// restart-anchor front-coded binary block.
//
// Layout:
//   - [0 .. numRestarts*4): uint32 LE byte offset of each restart anchor
//   - For each restart anchor (i % 16 == 0): uvarint(len) + raw key bytes
//   - For each non-restart key (i % 16 != 0):
//     if sharedPrefix < 15 && suffixLen < 15: 1 byte (sharedPrefix<<4 | suffixLen) + suffix
//     else: 0xff + uvarint(sharedPrefix) + uvarint(suffixLen) + suffix
func encodeColumnarKeyBlock(dst []byte, keys [][]byte) []byte {
	rows := len(keys)
	if rows == 0 {
		return dst[:0]
	}
	numRestarts := (rows + columnarKeyRestartInterval - 1) / columnarKeyRestartInterval
	tableBytes := numRestarts * 4
	if cap(dst) < tableBytes {
		dst = make([]byte, tableBytes)
	} else {
		dst = dst[:tableBytes]
		clear(dst)
	}
	var prev []byte
	for i, key := range keys {
		dst = appendColumnarKey(dst, i, prev, key)
		prev = key
	}
	return dst
}

func appendColumnarKey(dst []byte, i int, prev, cur []byte) []byte {
	if i%columnarKeyRestartInterval == 0 {
		binary.LittleEndian.PutUint32(dst[i/columnarKeyRestartInterval*4:], uint32(len(dst)))
		dst = binary.AppendUvarint(dst, uint64(len(cur)))
		return append(dst, cur...)
	}
	shared := 0
	for shared < min(len(prev), len(cur)) && prev[shared] == cur[shared] {
		shared++
	}
	suffix := cur[shared:]
	if shared < 15 && len(suffix) < 15 {
		dst = append(dst, byte(shared<<4|len(suffix)))
	} else {
		dst = append(dst, 0xff)
		dst = binary.AppendUvarint(dst, uint64(shared))
		dst = binary.AppendUvarint(dst, uint64(len(suffix)))
	}
	return append(dst, suffix...)
}

// EncodeAppended seals the original key sequence followed by key. The
// caller supplies the complete extended batch. Only the final restart
// interval needs decoding. Restart offsets are absolute within the block.
func (v *ColumnarPrimaryLeafView) EncodeAppended(dst []byte, h CommonPrimaryLeafHeader, key []byte, batch *columnbatch.Batch, b *ColumnarPrimaryLeafBuilder) ([]byte, error) {
	if b == nil || batch == nil || v.flags != 0 || v.rows <= 0 || v.rows >= ColumnarPrimaryLeafMaxRows || batch.Rows != v.rows+1 || len(batch.Cols) != v.cols || len(key) == 0 || len(key) > CommonPrimaryLeafMaxKeyBytes {
		return nil, ErrInvalidWrite
	}
	var buf [CommonPrimaryLeafMaxKeyBytes]byte
	prev, ok := v.AppendKey(buf[:0], v.rows-1)
	if !ok {
		return nil, ErrCommonPrimaryLeafCorrupt
	}
	if bytes.Compare(prev, key) >= 0 {
		return nil, ErrInvalidWrite
	}
	block := b.keyBlock[:0]
	if v.rows%columnarKeyRestartInterval == 0 {
		table := v.rows / columnarKeyRestartInterval * 4
		for off := 0; off < table; off += 4 {
			block = binary.LittleEndian.AppendUint32(block, binary.LittleEndian.Uint32(v.keyBlock[off:])+4)
		}
		block = binary.LittleEndian.AppendUint32(block, 0)
		block = append(block, v.keyBlock[table:]...)
	} else {
		block = append(block, v.keyBlock...)
	}
	block = appendColumnarKey(block, v.rows, prev, key)
	payload, err := b.buildPayload(block, batch)
	if err != nil {
		return nil, err
	}
	return sealColumnarPayload(dst, h, payload)
}

// ColumnarPrimaryLeafView is a zero-copy immutable view over a validated "VCSB"
// typed columnar PagePrimaryLeaf (legacy v1 or wide WSK1/overflow).
type ColumnarPrimaryLeafView struct {
	page               []byte
	header             CommonPrimaryLeafHeader
	flags              uint8
	rows               int
	cols               int
	keyBlock           []byte
	stripeData         []byte
	skipSection        []byte
	stripeOverflowHead PageRef
	stripeTotal        uint32
	keyOverflowHead    PageRef
	keyBlockTotal      uint32
	extFirstKey        []byte
	extLastKey         []byte
	trustedCRC         bool
}

// OpenColumnarPrimaryLeaf validates and opens a "VCSB" primary leaf from raw
// page bytes, verifying page CRC32C, page identity/bounds, columnar header,
// strict key-block ordering/bounds, and embedded VCSB stripe CRC32C/bounds.
func OpenColumnarPrimaryLeaf(
	src []byte,
	storeID [16]byte,
	bucket BucketID,
	expected PageRef,
	selectingGeneration uint64,
	bounds CommonPrimaryLeafBounds,
) (ColumnarPrimaryLeafView, error) {
	corrupt := func(what string) (ColumnarPrimaryLeafView, error) {
		return ColumnarPrimaryLeafView{}, fmt.Errorf("%w: columnar leaf %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	if storeID == ([16]byte{}) ||
		!commonPrimaryLeafValidateExpectedRef(expected, bucket, selectingGeneration, bounds) {
		return corrupt("selector")
	}
	pageHeader, payload, err := OpenPage(src)
	if err != nil {
		return ColumnarPrimaryLeafView{}, fmt.Errorf("%w: %w", ErrCommonPrimaryLeafCorrupt, err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(bucket)
	if pageHeader.StoreID != storeID || pageHeader.LogicalID != logicalID ||
		pageHeader.Generation != expected.Generation || pageHeader.PageSize != expected.Length ||
		pageHeader.Kind != PagePrimaryLeaf {
		return corrupt("identity")
	}
	view, err := openColumnarPrimaryLeafPayload(payload, pageHeader, bucket, true)
	if err != nil {
		return ColumnarPrimaryLeafView{}, err
	}
	view.page = src[:pageHeader.PageSize:pageHeader.PageSize]
	view.trustedCRC = true
	return view, nil
}

// ValidateColumnarPrimaryLeafLoaded validates an already CRC-verified "VCSB"
// primary leaf payload during PageCache admission without re-hashing the outer page.
func ValidateColumnarPrimaryLeafLoaded(
	pageHeader PageHeader,
	payload []byte,
	storeID [16]byte,
	bucket BucketID,
	expected PageRef,
	selectingGeneration uint64,
	bounds CommonPrimaryLeafBounds,
) error {
	corrupt := func(what string) error {
		return fmt.Errorf("%w: columnar leaf %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	if storeID == ([16]byte{}) ||
		!commonPrimaryLeafValidateExpectedRef(expected, bucket, selectingGeneration, bounds) {
		return corrupt("selector")
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(bucket)
	if pageHeader.StoreID != storeID || pageHeader.LogicalID != logicalID ||
		pageHeader.Generation != expected.Generation || pageHeader.PageSize != expected.Length ||
		pageHeader.Kind != PagePrimaryLeaf ||
		pageHeader.PayloadLength != uint32(len(payload)) {
		return corrupt("identity")
	}
	_, err := openColumnarPrimaryLeafPayload(payload, pageHeader, bucket, true)
	return err
}

// AdmittedColumnarPrimaryLeaf opens a "VCSB" primary leaf page whose enclosing
// page checksum is verified via OpenPage.
func AdmittedColumnarPrimaryLeaf(
	src []byte,
	storeID [16]byte,
	bucket BucketID,
) (ColumnarPrimaryLeafView, bool) {
	pageHeader, payload, err := OpenPage(src)
	logicalID, logicalOK := CommonPrimaryLeafLogicalID(bucket)
	if err != nil || !logicalOK || pageHeader.StoreID != storeID ||
		pageHeader.LogicalID != logicalID || pageHeader.Kind != PagePrimaryLeaf ||
		pageHeader.Generation == 0 {
		return ColumnarPrimaryLeafView{}, false
	}
	view, err := openColumnarPrimaryLeafPayload(payload, pageHeader, bucket, false)
	if err != nil {
		return ColumnarPrimaryLeafView{}, false
	}
	view.page = src[:pageHeader.PageSize:pageHeader.PageSize]
	view.trustedCRC = true
	return view, true
}

// AdmittedCachedColumnarPrimaryLeaf opens a "VCSB" leaf payload whose enclosing
// page was already checksum- and structure-validated by PageCache admission.
// It performs zero allocations and skips redundant full-page/stripe re-hashing.
func AdmittedCachedColumnarPrimaryLeaf(
	pageHeader PageHeader,
	payload []byte,
	storeID [16]byte,
	bucket BucketID,
) (ColumnarPrimaryLeafView, bool) {
	logicalID, logicalOK := CommonPrimaryLeafLogicalID(bucket)
	if !logicalOK || pageHeader.StoreID != storeID ||
		pageHeader.LogicalID != logicalID || pageHeader.Kind != PagePrimaryLeaf ||
		pageHeader.Generation == 0 || pageHeader.PayloadLength != uint32(len(payload)) {
		return ColumnarPrimaryLeafView{}, false
	}
	view, err := openColumnarPrimaryLeafPayload(payload, pageHeader, bucket, false)
	if err != nil {
		return ColumnarPrimaryLeafView{}, false
	}
	view.trustedCRC = true
	return view, true
}

func openColumnarPrimaryLeafPayload(
	payload []byte,
	pageHeader PageHeader,
	bucket BucketID,
	fullValidate bool,
) (ColumnarPrimaryLeafView, error) {
	corrupt := func(what string) (ColumnarPrimaryLeafView, error) {
		return ColumnarPrimaryLeafView{}, fmt.Errorf("%w: columnar leaf %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	if len(payload) < columnarPrimaryHeaderBytes {
		return corrupt("short header")
	}
	if string(payload[0:4]) != columnarPrimaryMagic {
		return corrupt("magic")
	}
	if payload[4] != ColumnarPrimaryLeafVersion {
		return corrupt("version")
	}
	if payload[5] != 0 {
		return openColumnarWideLeafPayload(payload, pageHeader, bucket, fullValidate)
	}
	colCount := int(binary.LittleEndian.Uint16(payload[6:8]))
	rowCountU32 := binary.LittleEndian.Uint32(payload[8:12])
	keyBlockLenU32 := binary.LittleEndian.Uint32(payload[12:16])
	stripeLenU32 := binary.LittleEndian.Uint32(payload[16:20])
	reserved := binary.LittleEndian.Uint32(payload[20:24])
	if reserved != 0 {
		return corrupt("reserved")
	}
	if colCount > columnbatch.MaxBatchCols || rowCountU32 > ColumnarPrimaryLeafMaxRows {
		return corrupt("counts")
	}
	if uint64(columnarPrimaryHeaderBytes)+uint64(keyBlockLenU32)+uint64(stripeLenU32) != uint64(len(payload)) {
		return corrupt("section bounds")
	}
	rows := int(rowCountU32)
	keyBlockLen := int(keyBlockLenU32)
	stripeLen := int(stripeLenU32)
	keyBlock := payload[columnarPrimaryHeaderBytes : columnarPrimaryHeaderBytes+keyBlockLen]
	stripeData := payload[columnarPrimaryHeaderBytes+keyBlockLen : columnarPrimaryHeaderBytes+keyBlockLen+stripeLen]

	if rows == 0 && keyBlockLen != 0 {
		return corrupt("non-empty key block for zero rows")
	}
	if rows > 0 {
		numRestarts := (rows + columnarKeyRestartInterval - 1) / columnarKeyRestartInterval
		if uint64(numRestarts)*4 > uint64(keyBlockLen) {
			return corrupt("restart table bounds")
		}
	}

	if fullValidate {
		if err := validateColumnarKeyBlock(keyBlock, rows); err != nil {
			return corrupt(err.Error())
		}
		stripeCols, stripeRows, err := columnbatch.ValidateStripe(stripeData)
		if err != nil {
			return ColumnarPrimaryLeafView{}, fmt.Errorf("%w: columnar stripe: %w", ErrCommonPrimaryLeafCorrupt, err)
		}
		if stripeCols != colCount || stripeRows != rows {
			return corrupt("stripe header count mismatch")
		}
	}

	return ColumnarPrimaryLeafView{
		header: CommonPrimaryLeafHeader{
			StoreID:    pageHeader.StoreID,
			Generation: pageHeader.Generation,
			Bucket:     bucket,
			PageSize:   pageHeader.PageSize,
		},
		rows:       rows,
		cols:       colCount,
		keyBlock:   keyBlock,
		stripeData: stripeData,
	}, nil
}

func validateColumnarKeyBlock(data []byte, rows int) error {
	if rows == 0 {
		if len(data) != 0 {
			return fmt.Errorf("trailing key bytes")
		}
		return nil
	}
	numRestarts := (rows + columnarKeyRestartInterval - 1) / columnarKeyRestartInterval
	tableBytes := numRestarts * 4
	if tableBytes > len(data) {
		return fmt.Errorf("restart table truncated")
	}
	var prevBuf [CommonPrimaryLeafMaxKeyBytes]byte
	var curBuf [CommonPrimaryLeafMaxKeyBytes]byte
	prev := prevBuf[:0]
	cursor := tableBytes
	for i := range rows {
		if i%columnarKeyRestartInterval == 0 {
			block := i / columnarKeyRestartInterval
			off := int(binary.LittleEndian.Uint32(data[block*4:]))
			if off != cursor || off < tableBytes || off >= len(data) {
				return fmt.Errorf("restart offset mismatch")
			}
			klen, n := binary.Uvarint(data[cursor:])
			if n <= 0 || klen == 0 || klen > CommonPrimaryLeafMaxKeyBytes || uint64(len(data)-cursor-n) < klen {
				return fmt.Errorf("restart key bounds")
			}
			cursor += n
			cur := append(curBuf[:0], data[cursor:cursor+int(klen)]...)
			cursor += int(klen)
			if i > 0 && bytes.Compare(prev, cur) >= 0 {
				return fmt.Errorf("keys not strictly sorted")
			}
			prev = append(prevBuf[:0], cur...)
			continue
		}
		if cursor >= len(data) {
			return fmt.Errorf("key entry truncated")
		}
		tag := data[cursor]
		cursor++
		var shared, suffixLen int
		if tag != 0xff {
			shared = int(tag >> 4)
			suffixLen = int(tag & 0x0f)
		} else {
			s, sn := binary.Uvarint(data[cursor:])
			if sn <= 0 || s > CommonPrimaryLeafMaxKeyBytes {
				return fmt.Errorf("key shared varint")
			}
			cursor += sn
			l, ln := binary.Uvarint(data[cursor:])
			if ln <= 0 || l > CommonPrimaryLeafMaxKeyBytes {
				return fmt.Errorf("key suffix varint")
			}
			cursor += ln
			shared = int(s)
			suffixLen = int(l)
		}
		if shared > len(prev) || suffixLen > len(data)-cursor || shared+suffixLen == 0 || shared+suffixLen > CommonPrimaryLeafMaxKeyBytes {
			return fmt.Errorf("key prefix/suffix bounds")
		}
		cur := append(curBuf[:0], prev[:shared]...)
		cur = append(cur, data[cursor:cursor+suffixLen]...)
		cursor += suffixLen
		if bytes.Compare(prev, cur) >= 0 {
			return fmt.Errorf("keys not strictly sorted")
		}
		prev = append(prevBuf[:0], cur...)
	}
	if cursor != len(data) {
		return fmt.Errorf("trailing key bytes")
	}
	return nil
}

// Header returns the leaf's CommonPrimaryLeafHeader.
func (v *ColumnarPrimaryLeafView) Header() CommonPrimaryLeafHeader { return v.header }

// Len returns the number of rows in the leaf.
func (v *ColumnarPrimaryLeafView) Len() int { return v.rows }

// NumCols returns the number of columns in the leaf.
func (v *ColumnarPrimaryLeafView) NumCols() int { return v.cols }

// IsWide reports whether this leaf carries wide WSK1 skip metadata.
func (v *ColumnarPrimaryLeafView) IsWide() bool { return v.flags&columnarFlagWideSkip != 0 }

// HasStripeOverflow reports whether the VCSB stripe lives in PageOverflow extents.
func (v *ColumnarPrimaryLeafView) HasStripeOverflow() bool {
	return v.flags&columnarFlagStripeOverflow != 0
}

// HasKeysOverflow reports whether the keyBlock lives in PageOverflow extents.
func (v *ColumnarPrimaryLeafView) HasKeysOverflow() bool {
	return v.flags&columnarFlagKeysOverflow != 0
}

// StripeOverflowHead returns the head PageRef of the stripe overflow chain.
func (v *ColumnarPrimaryLeafView) StripeOverflowHead() PageRef { return v.stripeOverflowHead }

// StripeTotalBytes returns the total length of the VCSB stripe payload.
func (v *ColumnarPrimaryLeafView) StripeTotalBytes() uint32 {
	if v.HasStripeOverflow() {
		return v.stripeTotal
	}
	return uint32(len(v.stripeData))
}

// KeyOverflowHead returns the head PageRef of the keyBlock overflow chain.
func (v *ColumnarPrimaryLeafView) KeyOverflowHead() PageRef { return v.keyOverflowHead }

// KeyBlockTotalBytes returns the total length of the encoded keyBlock payload.
func (v *ColumnarPrimaryLeafView) KeyBlockTotalBytes() uint32 {
	if v.HasKeysOverflow() {
		return v.keyBlockTotal
	}
	return uint32(len(v.keyBlock))
}

// ExtLastKey returns the inline max key when HasKeysOverflow is true.
func (v *ColumnarPrimaryLeafView) ExtLastKey() ([]byte, bool) {
	if v.HasKeysOverflow() && len(v.extLastKey) > 0 {
		return v.extLastKey, true
	}
	return nil, false
}

// InlineStripe returns the raw inline VCSB stripe bytes (nil when overflowed).
func (v *ColumnarPrimaryLeafView) InlineStripe() []byte { return v.stripeData }

// DecodeKeyBlockInto decodes all keys from a standalone front-coded keyBlock
// buffer (e.g. gathered from a keyBlock overflow chain) into reusable slices.
func DecodeKeyBlockInto(data []byte, rows int, dst [][]byte, arena []byte) ([][]byte, []byte, bool) {
	v := ColumnarPrimaryLeafView{rows: rows, keyBlock: data}
	return v.DecodeKeysInto(dst, arena)
}

// FirstKey returns a zero-copy slice of the leaf's first key, or (nil, false) if empty.
func (v *ColumnarPrimaryLeafView) FirstKey() ([]byte, bool) {
	if v.HasKeysOverflow() {
		if len(v.extFirstKey) == 0 {
			return nil, false
		}
		return v.extFirstKey, true
	}
	if v.rows == 0 || len(v.keyBlock) < 4 {
		return nil, false
	}
	off := int(binary.LittleEndian.Uint32(v.keyBlock[0:4]))
	if off < 4 || off >= len(v.keyBlock) {
		return nil, false
	}
	klen, n := binary.Uvarint(v.keyBlock[off:])
	if n <= 0 || klen == 0 || uint64(len(v.keyBlock)-off-n) < klen {
		return nil, false
	}
	return v.keyBlock[off+n : off+n+int(klen)], true
}

// FindKey performs an O(log N) binary search over restart anchors followed by a
// bounded front-coded scan (at most 15 entries) with 0 heap allocations.
func (v *ColumnarPrimaryLeafView) FindKey(key []byte) (int, bool) {
	if v.rows == 0 || len(key) == 0 {
		return 0, false
	}
	data := v.keyBlock
	numBlocks := (v.rows + columnarKeyRestartInterval - 1) / columnarKeyRestartInterval
	if numBlocks*4 > len(data) {
		return 0, false
	}
	loBlock, hiBlock := 0, numBlocks
	for loBlock < hiBlock {
		midBlock := int(uint(loBlock+hiBlock) >> 1)
		cursor := int(binary.LittleEndian.Uint32(data[midBlock*4:]))
		if cursor < numBlocks*4 || cursor >= len(data) {
			return 0, false
		}
		klen, n := binary.Uvarint(data[cursor:])
		if n <= 0 || uint64(len(data)-cursor-n) < klen {
			return 0, false
		}
		anchor := data[cursor+n : cursor+n+int(klen)]
		cmp := bytes.Compare(anchor, key)
		if cmp == 0 {
			return midBlock * columnarKeyRestartInterval, true
		}
		if cmp < 0 {
			loBlock = midBlock + 1
		} else {
			hiBlock = midBlock
		}
	}
	if loBlock == 0 {
		return 0, false
	}
	block := loBlock - 1
	rowStart := block * columnarKeyRestartInterval
	rowEnd := min(rowStart+columnarKeyRestartInterval, v.rows)
	if rowStart+1 >= rowEnd {
		return 0, false
	}
	cursor := int(binary.LittleEndian.Uint32(data[block*4:]))
	if cursor < numBlocks*4 || cursor >= len(data) {
		return 0, false
	}
	klen, n := binary.Uvarint(data[cursor:])
	if n <= 0 || klen > CommonPrimaryLeafMaxKeyBytes || uint64(len(data)-cursor-n) < klen {
		return 0, false
	}
	cursor += n
	var scratch [CommonPrimaryLeafMaxKeyBytes]byte
	candidate := append(scratch[:0], data[cursor:cursor+int(klen)]...)
	cursor += int(klen)
	for row := rowStart + 1; row < rowEnd; row++ {
		if cursor >= len(data) {
			return 0, false
		}
		tag := data[cursor]
		cursor++
		var shared, suffixLen int
		if tag != 0xff {
			shared = int(tag >> 4)
			suffixLen = int(tag & 0x0f)
		} else {
			s, sn := binary.Uvarint(data[cursor:])
			if sn <= 0 || s > CommonPrimaryLeafMaxKeyBytes {
				return 0, false
			}
			cursor += sn
			l, ln := binary.Uvarint(data[cursor:])
			if ln <= 0 || l > CommonPrimaryLeafMaxKeyBytes {
				return 0, false
			}
			cursor += ln
			shared = int(s)
			suffixLen = int(l)
		}
		if shared > len(candidate) || suffixLen > len(data)-cursor || shared+suffixLen > CommonPrimaryLeafMaxKeyBytes {
			return 0, false
		}
		candidate = append(candidate[:shared], data[cursor:cursor+suffixLen]...)
		cursor += suffixLen
		cmp := bytes.Compare(candidate, key)
		if cmp == 0 {
			return row, true
		}
		if cmp > 0 {
			return 0, false
		}
	}
	return 0, false
}

// AppendKey appends the primary key for row onto dst. Zero allocations when dst
// has sufficient capacity.
func (v *ColumnarPrimaryLeafView) AppendKey(dst []byte, row int) ([]byte, bool) {
	if v.HasKeysOverflow() {
		if row == 0 && len(v.extFirstKey) > 0 {
			return append(dst, v.extFirstKey...), true
		}
		if row == v.rows-1 && len(v.extLastKey) > 0 {
			return append(dst, v.extLastKey...), true
		}
		return dst, false
	}
	if row < 0 || row >= v.rows {
		return dst, false
	}
	data := v.keyBlock
	numBlocks := (v.rows + columnarKeyRestartInterval - 1) / columnarKeyRestartInterval
	block := row / columnarKeyRestartInterval
	if numBlocks*4 > len(data) {
		return dst, false
	}
	cursor := int(binary.LittleEndian.Uint32(data[block*4:]))
	if cursor < numBlocks*4 || cursor >= len(data) {
		return dst, false
	}
	klen, n := binary.Uvarint(data[cursor:])
	if n <= 0 || klen > CommonPrimaryLeafMaxKeyBytes || uint64(len(data)-cursor-n) < klen {
		return dst, false
	}
	cursor += n
	if row%columnarKeyRestartInterval == 0 {
		return append(dst, data[cursor:cursor+int(klen)]...), true
	}
	var scratch [CommonPrimaryLeafMaxKeyBytes]byte
	candidate := append(scratch[:0], data[cursor:cursor+int(klen)]...)
	cursor += int(klen)
	rowStart := block * columnarKeyRestartInterval
	for r := rowStart + 1; r <= row; r++ {
		if cursor >= len(data) {
			return dst, false
		}
		tag := data[cursor]
		cursor++
		var shared, suffixLen int
		if tag != 0xff {
			shared = int(tag >> 4)
			suffixLen = int(tag & 0x0f)
		} else {
			s, sn := binary.Uvarint(data[cursor:])
			if sn <= 0 || s > CommonPrimaryLeafMaxKeyBytes {
				return dst, false
			}
			cursor += sn
			l, ln := binary.Uvarint(data[cursor:])
			if ln <= 0 || l > CommonPrimaryLeafMaxKeyBytes {
				return dst, false
			}
			cursor += ln
			shared = int(s)
			suffixLen = int(l)
		}
		if shared > len(candidate) || suffixLen > len(data)-cursor || shared+suffixLen > CommonPrimaryLeafMaxKeyBytes {
			return dst, false
		}
		candidate = append(candidate[:shared], data[cursor:cursor+suffixLen]...)
		cursor += suffixLen
	}
	return append(dst, candidate...), true
}

// DecodeKeysInto decodes all keys in the leaf into reusable slices.
func (v *ColumnarPrimaryLeafView) DecodeKeysInto(dst [][]byte, arena []byte) ([][]byte, []byte, bool) {
	dst = dst[:0]
	arena = arena[:0]
	if v.rows == 0 {
		return dst, arena, true
	}
	data := v.keyBlock
	numBlocks := (v.rows + columnarKeyRestartInterval - 1) / columnarKeyRestartInterval
	if numBlocks*4 > len(data) {
		return dst, arena, false
	}
	initCap := cap(arena)
	cursor := numBlocks * 4
	var prevStart, prevEnd int
	for row := range v.rows {
		if row%columnarKeyRestartInterval == 0 {
			klen, n := binary.Uvarint(data[cursor:])
			if n <= 0 || klen == 0 || klen > CommonPrimaryLeafMaxKeyBytes || uint64(len(data)-cursor-n) < klen {
				return dst, arena, false
			}
			cursor += n
			start := len(arena)
			arena = append(arena, data[cursor:cursor+int(klen)]...)
			cursor += int(klen)
			prevStart, prevEnd = start, len(arena)
			dst = append(dst, arena[prevStart:prevEnd])
			continue
		}
		if cursor >= len(data) {
			return dst, arena, false
		}
		tag := data[cursor]
		cursor++
		var shared, suffixLen int
		if tag != 0xff {
			shared = int(tag >> 4)
			suffixLen = int(tag & 0x0f)
		} else {
			s, sn := binary.Uvarint(data[cursor:])
			if sn <= 0 || s > CommonPrimaryLeafMaxKeyBytes {
				return dst, arena, false
			}
			cursor += sn
			l, ln := binary.Uvarint(data[cursor:])
			if ln <= 0 || l > CommonPrimaryLeafMaxKeyBytes {
				return dst, arena, false
			}
			cursor += ln
			shared = int(s)
			suffixLen = int(l)
		}
		prevLen := prevEnd - prevStart
		if shared > prevLen || suffixLen > len(data)-cursor || shared+suffixLen > CommonPrimaryLeafMaxKeyBytes {
			return dst, arena, false
		}
		start := len(arena)
		arena = append(arena, arena[prevStart:prevStart+shared]...)
		arena = append(arena, data[cursor:cursor+suffixLen]...)
		cursor += suffixLen
		prevStart, prevEnd = start, len(arena)
		dst = append(dst, arena[prevStart:prevEnd])
	}
	// If arena reallocated during append, re-slice dst entries from the final
	// arena backing array so old pre-growth buffers are not pinned.
	if cap(arena) != initCap {
		off := 0
		for i := range dst {
			n := len(dst[i])
			dst[i] = arena[off : off+n : off+n]
			off += n
		}
	}
	return dst, arena, true
}

// DecodeProjectedInto decodes ONLY the requested column indices (cols == nil
// for all columns; non-nil empty []int{} for row-count-only) directly into dst.
// When dst is warm, this performs 0 allocations/op for schemas with <= 64 cols.
func (v *ColumnarPrimaryLeafView) DecodeProjectedInto(dst *columnbatch.Batch, cols []int) error {
	if v.trustedCRC {
		return columnbatch.DecodeBatchProjectedTrustedCRCInto(dst, v.stripeData, cols)
	}
	return columnbatch.DecodeBatchProjectedInto(dst, v.stripeData, cols)
}

// DecodeRowProjectedInto decodes ONLY the single row at rowIdx for the
// requested column indices (cols == nil for all columns; non-nil empty []int{}
// for 0 columns with dst.Rows == 1) directly into dst without decoding the
// remaining rows in the leaf.
func (v *ColumnarPrimaryLeafView) DecodeRowProjectedInto(dst *columnbatch.Batch, rowIdx int, cols []int) error {
	if v.trustedCRC {
		return columnbatch.DecodeRowProjectedTrustedCRCInto(dst, v.stripeData, rowIdx, cols)
	}
	return columnbatch.DecodeRowProjectedInto(dst, v.stripeData, rowIdx, cols)
}

// DecodeInto decodes all columns of the leaf directly into dst.
func (v *ColumnarPrimaryLeafView) DecodeInto(dst *columnbatch.Batch) error {
	return v.DecodeProjectedInto(dst, nil)
}

// MatchesSchema reports whether the leaf's embedded stripe has the exact same
// column count, column types, and decimal scales as batch without decoding any
// column payloads (0 allocs/op).
func (v *ColumnarPrimaryLeafView) MatchesSchema(batch *columnbatch.Batch) bool {
	return columnbatch.MatchesStripeSchema(v.stripeData, batch)
}

// RestampColumnarPrimaryLeafPage copies a validated "VCSB" primary leaf page
// into dst, updates its generation and bucket LogicalID, and reseals its
// CRC32C trailer without decoding or re-encoding the columnar payload.
func RestampColumnarPrimaryLeafPage(
	dst, src []byte,
	generation uint64,
	bucket BucketID,
) error {
	if generation == 0 || generation >= uint64(1)<<48 ||
		len(src) < PageHeaderSize+PageTrailerSize || len(dst) < len(src) {
		return fmt.Errorf("%w: restamp columnar leaf args", ErrInvalidWrite)
	}
	if PrimaryLeafClass(src) != CommonPrimaryLeafColumnar {
		return ErrCommonPrimaryLeafCorrupt
	}
	logicalID, ok := CommonPrimaryLeafLogicalID(bucket)
	if !ok {
		return ErrCommonPrimaryLeafCorrupt
	}
	page := dst[:len(src)]
	copy(page, src)
	binary.LittleEndian.PutUint64(page[24:32], generation)
	binary.LittleEndian.PutUint64(page[32:40], logicalID)
	if _, err := SealPage(page); err != nil {
		return err
	}
	return nil
}

// ColumnarPrimaryGraphStreamBuilder stages an ordered sequence of pre-encoded
// "VCSB" columnar primary leaves into a PrimaryGraphBuildSink (used by online
// compaction) without decoding or re-encoding column vectors.
type ColumnarPrimaryGraphStreamBuilder struct {
	sink              PrimaryGraphBuildSink
	catalog           *PrimaryGraphCatalogFolder
	tabletID          uint32
	localID           uint32
	leaves            []primaryBuiltLeaf
	routerLeaves      []SegmentedTabletRouterLeaf
	fenceArena        []byte
	keyArena          []byte
	priorTabletMax    [CommonPrimaryLeafMaxKeyBytes]byte
	priorTabletMaxLen int
	lastKey           [CommonPrimaryLeafMaxKeyBytes]byte
	lastKeyLen        int
	rows              uint64
	finished          bool
}

// NewColumnarPrimaryGraphStreamBuilder creates a streaming primary-graph builder
// for "VCSB" columnar leaves writing into sink.
func NewColumnarPrimaryGraphStreamBuilder(sink PrimaryGraphBuildSink) (*ColumnarPrimaryGraphStreamBuilder, error) {
	catalog, err := NewPrimaryGraphCatalogFolder(sink)
	if err != nil {
		return nil, err
	}
	return &ColumnarPrimaryGraphStreamBuilder{
		sink:         sink,
		catalog:      catalog,
		leaves:       make([]primaryBuiltLeaf, 0, min(64, TabletLocalIdentityLocalCount)),
		routerLeaves: make([]SegmentedTabletRouterLeaf, 0, min(64, TabletLocalIdentityLocalCount)),
		fenceArena:   make([]byte, 0, 4096),
		keyArena:     make([]byte, 0, 4096),
	}, nil
}

// StageRawLeaf copies a validated "VCSB" primary leaf page into the target
// build sink, re-stamping its LogicalID and Generation and resealing CRC32C.
// Leaves must be staged in strictly ascending primary-key order with rows > 0.
func (b *ColumnarPrimaryGraphStreamBuilder) StageRawLeaf(
	srcPage []byte,
	firstKey, lastKey []byte,
	rows uint64,
) error {
	if b == nil || b.finished || rows == 0 ||
		len(firstKey) == 0 || len(lastKey) == 0 ||
		len(firstKey) > CommonPrimaryLeafMaxKeyBytes ||
		len(lastKey) > CommonPrimaryLeafMaxKeyBytes ||
		bytes.Compare(firstKey, lastKey) > 0 {
		return fmt.Errorf("%w: columnar stream leaf bounds", ErrInvalidWrite)
	}
	if b.rows > 0 && bytes.Compare(b.lastKey[:b.lastKeyLen], firstKey) >= 0 {
		return fmt.Errorf("%w: columnar stream leaf order", ErrInvalidWrite)
	}
	if PrimaryLeafClass(srcPage) != CommonPrimaryLeafColumnar {
		return fmt.Errorf("%w: non-columnar leaf in columnar stream", ErrInvalidWrite)
	}
	header, _, err := OpenPage(srcPage)
	if err != nil {
		return err
	}
	if header.Kind != PagePrimaryLeaf || int(header.PageSize) != len(srcPage) {
		return fmt.Errorf("%w: columnar stream page header", ErrInvalidWrite)
	}
	var nextFence []byte
	if len(b.leaves) > 0 {
		if int(b.localID) >= TabletLocalIdentityLocalCount {
			if err := b.flushTablet(); err != nil {
				return err
			}
		} else {
			var fenceScratch [CommonPrimaryLeafMaxKeyBytes]byte
			var fenceErr error
			nextFence, fenceErr = ShortestPrimaryFence(
				fenceScratch[:len(firstKey)], b.lastKey[:b.lastKeyLen], firstKey,
			)
			if fenceErr != nil {
				return fenceErr
			}
			b.routerLeaves = append(b.routerLeaves, SegmentedTabletRouterLeaf{
				LocalID: uint16(b.localID),
				Fence:   nextFence,
			})
			_, pageCount, planErr := PlanSegmentedTabletRouterAnchors(b.routerLeaves)
			b.routerLeaves = b.routerLeaves[:len(b.routerLeaves)-1]
			if errors.Is(planErr, ErrSegmentedTabletRouterNoSpace) ||
				(planErr == nil && (pageCount == 0 || pageCount > SegmentedTabletRouterMaxPages)) {
				if err := b.flushTablet(); err != nil {
					return err
				}
				nextFence = nil
			} else if planErr != nil {
				return planErr
			}
		}
	}
	bucketU, ok := MakeTabletLocalIdentityBucket(b.tabletID, b.localID)
	if !ok {
		return fmt.Errorf("%w: columnar stream bucket", ErrInvalidWrite)
	}
	bucket := BucketID(bucketU)
	logicalID, ok := CommonPrimaryLeafLogicalID(bucket)
	if !ok {
		return fmt.Errorf("%w: columnar stream logical id", ErrInvalidWrite)
	}
	txPage, err := b.sink.AllocatePage(PagePrimaryLeaf, uint32(len(srcPage)), logicalID)
	if err != nil {
		return err
	}
	if err := RestampColumnarPrimaryLeafPage(txPage.Bytes(), srcPage, b.sink.BuildGeneration(), bucket); err != nil {
		return err
	}
	if err := txPage.Stage(); err != nil {
		return err
	}
	var copiedFence []byte
	if len(nextFence) > 0 {
		start := len(b.fenceArena)
		b.fenceArena = append(b.fenceArena, nextFence...)
		copiedFence = b.fenceArena[start:len(b.fenceArena):len(b.fenceArena)]
	}
	firstCopy := b.copyKey(firstKey)
	lastCopy := b.copyKey(lastKey)
	b.leaves = append(b.leaves, primaryBuiltLeaf{
		firstKey: firstCopy,
		lastKey:  lastCopy,
		ref:      txPage.Ref(),
	})
	b.routerLeaves = append(b.routerLeaves, SegmentedTabletRouterLeaf{
		LocalID: uint16(b.localID),
		Fence:   copiedFence,
	})
	b.lastKeyLen = copy(b.lastKey[:], lastKey)
	b.rows += rows
	b.localID++
	if int(b.localID) == TabletLocalIdentityLocalCount {
		if err := b.flushTablet(); err != nil {
			return err
		}
	}
	return nil
}

func (b *ColumnarPrimaryGraphStreamBuilder) copyKey(key []byte) []byte {
	start := len(b.keyArena)
	b.keyArena = append(b.keyArena, key...)
	return b.keyArena[start:len(b.keyArena):len(b.keyArena)]
}

func (b *ColumnarPrimaryGraphStreamBuilder) flushTablet() error {
	if len(b.leaves) == 0 {
		return nil
	}
	child, err := stagePrimaryTabletWindow(
		b.sink, b.tabletID, b.leaves,
		b.priorTabletMax[:b.priorTabletMaxLen],
	)
	if err != nil {
		return err
	}
	if err := b.catalog.AddTablet(child); err != nil {
		return err
	}
	last := b.leaves[len(b.leaves)-1].lastKey
	b.priorTabletMaxLen = copy(b.priorTabletMax[:], last)
	b.tabletID++
	b.localID = 0
	b.leaves = b.leaves[:0]
	b.routerLeaves = b.routerLeaves[:0]
	b.fenceArena = b.fenceArena[:0]
	b.keyArena = b.keyArena[:0]
	return nil
}

// Finish flushes the final tablet and returns the new PrimaryRoot (either a
// direct PagePrimaryLeaf for a single-leaf store or a GlobalTabletCatalog root).
func (b *ColumnarPrimaryGraphStreamBuilder) Finish() (PageRef, error) {
	if b == nil || b.finished || b.rows == 0 {
		return PageRef{}, ErrBatchState
	}
	b.finished = true
	if b.tabletID == 0 && len(b.leaves) == 1 &&
		b.leaves[0].ref.Length <= DirectPrimaryLeafMaxBytes {
		return b.leaves[0].ref, nil
	}
	if err := b.flushTablet(); err != nil {
		return PageRef{}, err
	}
	return b.catalog.Finish()
}
