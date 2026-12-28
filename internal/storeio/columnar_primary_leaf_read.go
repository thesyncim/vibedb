package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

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
