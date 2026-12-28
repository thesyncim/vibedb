package storeio

import (
	"bytes"
	"encoding/binary"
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
	if !pageHeader.matches(storeID, expected) {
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
	if !pageHeader.matches(storeID, expected) ||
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
