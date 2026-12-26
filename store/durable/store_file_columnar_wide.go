package durable

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// WideSealStats summarizes one synchronous SealWideColumnar rebuild.
type WideSealStats struct {
	RowsSealed       uint64
	InputLeaves      int
	WideBlocks       int
	InlineBlocks     int
	OverflowBlocks   int
	OverflowPages    int
	KeyBlockBytes    uint64
	StripeBytes      uint64
	SkipTrailerBytes uint64
	DiskBytes        uint64
}

// WideExpireStats summarizes one synchronous ExpireWideColumnarBefore COW swap.
type WideExpireStats struct {
	InputLeaves      int
	DroppedBlocks    int
	KeptBlocks       int
	FilteredBlocks   int
	RowsDropped      uint64
	RowsKept         uint64
	OverflowRefsKept int
}

// ColumnarRawScanScratch owns reusable buffers for zero-alloc-warm scanning
// over wide (and legacy v1) "VCSB" columnar blocks.
type ColumnarRawScanScratch struct {
	keyBuf    []byte
	blockView ColumnarRawBlockView
}

// ColumnarRawBlockView is a zero-copy view over a validated "VCSB" primary
// leaf in a pinned Snapshot. Callers inspect SkipMeta() FIRST and skip
// disjoint blocks without touching a single PageOverflow extent.
type ColumnarRawBlockView struct {
	table *Table
	state *fileStoreState
	wide  storeio.ColumnarWideLeafView
	sc    *ColumnarRawScanScratch
}

// Rows returns the number of rows in the block.
func (v *ColumnarRawBlockView) Rows() int { return v.wide.Rows() }

// Cols returns the number of columns in the block.
func (v *ColumnarRawBlockView) Cols() int { return v.wide.Cols() }

// IsWide reports whether this block carries inline WSK1/VTT1 skip metadata.
func (v *ColumnarRawBlockView) IsWide() bool { return v.wide.IsWide() }

// HasStripeOverflow reports whether the raw VCSB stripe resides in PageOverflow extents.
func (v *ColumnarRawBlockView) HasStripeOverflow() bool { return v.wide.HasStripeOverflow() }

// HasKeysOverflow reports whether the front-coded keyBlock resides in PageOverflow extents.
func (v *ColumnarRawBlockView) HasKeysOverflow() bool { return v.wide.HasKeysOverflow() }

// SkipMeta returns the zero-copy WideBlockSkipView (Valid() == false for legacy v1 leaves).
func (v *ColumnarRawBlockView) SkipMeta() storeio.WideBlockSkipView { return v.wide.SkipMeta() }

// StripeTotalBytes returns the exact raw VCSB stripe byte length.
func (v *ColumnarRawBlockView) StripeTotalBytes() uint32 { return v.wide.StripeTotalBytes() }

// FirstKey returns the block's minimum primary key (zero-copy).
func (v *ColumnarRawBlockView) FirstKey() ([]byte, bool) { return v.wide.FirstKey() }

// LastKey appends the block's maximum primary key to dst.
func (v *ColumnarRawBlockView) LastKey(dst []byte) ([]byte, bool) { return v.wide.LastKey(dst) }

// MaterializeStripeInto returns the raw VCSB stripe bytes ready for
// columnbatch zero-decompress operators. For inline blocks it returns the
// zero-copy page slice directly (0 copies, 0 allocs); for overflow blocks it
// gathers the <= 64 KiB PageOverflow chain into dst (0 allocs warm).
func (v *ColumnarRawBlockView) MaterializeStripeInto(dst []byte) ([]byte, error) {
	if !v.wide.HasStripeOverflow() {
		return v.wide.InlineStripe(), nil
	}
	return v.table.readColumnarOverflowChainInto(
		dst[:0], v.wide.StripeOverflowHead(), v.wide.StripeTotalBytes(), v.state,
	)
}

// MaterializeKeysInto decodes all primary keys for the block into dst/arena.
func (v *ColumnarRawBlockView) MaterializeKeysInto(dst [][]byte, arena []byte) ([][]byte, []byte, error) {
	if !v.wide.HasKeysOverflow() {
		leaf := v.wide.Leaf()
		var ok bool
		dst, arena, ok = leaf.DecodeKeysInto(dst, arena)
		if !ok {
			return dst, arena, storeio.ErrCommonPrimaryLeafCorrupt
		}
		return dst, arena, nil
	}
	var keyBuf []byte
	if v.sc != nil {
		keyBuf = v.sc.keyBuf[:0]
	}
	var err error
	keyBuf, err = v.table.readColumnarOverflowChainInto(
		keyBuf, v.wide.KeyOverflowHead(), v.wide.KeyBlockTotalBytes(), v.state,
	)
	if v.sc != nil {
		v.sc.keyBuf = keyBuf
	}
	if err != nil {
		return dst, arena, err
	}
	var ok bool
	dst, arena, ok = storeio.DecodeKeyBlockInto(keyBuf, v.wide.Rows(), dst, arena)
	if !ok {
		return dst, arena, storeio.ErrCommonPrimaryLeafCorrupt
	}
	return dst, arena, nil
}

// ScanColumnarRawStripesInto iterates over every non-empty "VCSB" columnar
// primary leaf in this Snapshot's pinned generation in sorted primary-key
// order, yielding a zero-copy ColumnarRawBlockView. SkipMeta() can be checked
// BEFORE MaterializeStripeInto so skipped blocks never read overflow extents.
func (s *Snapshot) ScanColumnarRawStripesInto(
	sc *ColumnarRawScanScratch,
	fn func(*ColumnarRawBlockView) error,
) error {
	if s == nil || s.collection == nil || s.state == nil {
		return ErrClosed
	}
	if fn == nil {
		return nil
	}
	if s.state.root.PrimaryRoot == (storeio.PageRef{}) {
		return nil
	}
	c := s.collection
	state := s.state
	catBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                c.storeID,
		SelectedRootGeneration: state.root.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}
	if sc == nil {
		var tmp ColumnarRawScanScratch
		return s.ScanColumnarRawStripesInto(&tmp, fn)
	}
	blockView := &sc.blockView
	blockView.table = c
	blockView.state = state
	blockView.sc = sc

	// Direct single-leaf fast path (0 closures, 0 allocs warm).
	if state.root.PrimaryRoot.Kind == storeio.PagePrimaryLeaf {
		bucketU, ok := storeio.MakeTabletLocalIdentityBucket(0, 0)
		if !ok {
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		bucket := storeio.BucketID(bucketU)
		lease, err := c.cache.Acquire(state.root.PrimaryRoot)
		if err != nil {
			return err
		}
		payload := lease.Payload()
		cls := storeio.PrimaryLeafClassPayload(payload)
		if cls == storeio.CommonPrimaryLeafCompact {
			stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
				lease.Header(), payload, c.storeID, bucket,
			)
			lease.Release()
			if !ok {
				return storeio.ErrCommonPrimaryLeafCorrupt
			}
			if stripe.Len() == 0 {
				return nil
			}
			return ErrColumnarLeafMismatch
		}
		if cls != storeio.CommonPrimaryLeafColumnar {
			lease.Release()
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		wv, ok := storeio.AdmittedCachedColumnarWideLeaf(
			lease.Header(), payload, c.storeID, bucket,
		)
		if !ok {
			lease.Release()
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		if wv.Rows() == 0 {
			lease.Release()
			return nil
		}
		blockView.wide = wv
		callErr := fn(blockView)
		lease.Release()
		return callErr
	}

	visitRoute := func(route storeio.SegmentedTabletRouterRoute) error {
		lease, err := c.cache.Acquire(route.Ref)
		if err != nil {
			return err
		}
		payload := lease.Payload()
		cls := storeio.PrimaryLeafClassPayload(payload)
		if cls == storeio.CommonPrimaryLeafCompact {
			stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
				lease.Header(), payload, c.storeID, route.Bucket,
			)
			lease.Release()
			if !ok {
				return storeio.ErrCommonPrimaryLeafCorrupt
			}
			if stripe.Len() == 0 {
				return nil
			}
			return ErrColumnarLeafMismatch
		}
		if cls != storeio.CommonPrimaryLeafColumnar {
			lease.Release()
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		wv, ok := storeio.AdmittedCachedColumnarWideLeaf(
			lease.Header(), payload, c.storeID, route.Bucket,
		)
		if !ok {
			lease.Release()
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		if wv.Rows() == 0 {
			lease.Release()
			return nil
		}
		blockView.wide = wv
		callErr := fn(blockView)
		lease.Release()
		return callErr
	}

	if router := c.primaryRouter.Load(); router != nil && router.Generation() == state.root.Generation && router.Len() > 0 {
		n := router.Len()
		for rank := 0; rank < n; rank++ {
			route, ok := router.RouteAtRank(rank)
			if !ok {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			if route.Ref.Generation <= state.root.Generation {
				lease, err := router.AcquireLeaf(c.cache, route)
				if err != nil {
					return err
				}
				payload := lease.Payload()
				cls := storeio.PrimaryLeafClassPayload(payload)
				if cls == storeio.CommonPrimaryLeafCompact {
					stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
						lease.Header(), payload, c.storeID, route.Bucket,
					)
					lease.Release()
					if !ok {
						return storeio.ErrCommonPrimaryLeafCorrupt
					}
					if stripe.Len() == 0 {
						continue
					}
					return ErrColumnarLeafMismatch
				}
				if cls != storeio.CommonPrimaryLeafColumnar {
					lease.Release()
					return storeio.ErrCommonPrimaryLeafCorrupt
				}
				wv, ok := storeio.AdmittedCachedColumnarWideLeaf(
					lease.Header(), payload, c.storeID, route.Bucket,
				)
				if !ok {
					lease.Release()
					return storeio.ErrCommonPrimaryLeafCorrupt
				}
				if wv.Rows() == 0 {
					lease.Release()
					continue
				}
				blockView.wide = wv
				callErr := fn(blockView)
				lease.Release()
				if callErr != nil {
					return callErr
				}
				continue
			}
			_, floor, floorOK := router.ResolveBucketFloor(route.Bucket)
			if !floorOK {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			rootedRoute, err := c.routeKeyInPrimaryRoot(state.root.PrimaryRoot, catBounds, floor)
			if err != nil {
				return err
			}
			if err := visitRoute(rootedRoute); err != nil {
				return err
			}
		}
		return nil
	}
	return c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, visitRoute)
}

func (c *Table) readColumnarOverflowChainInto(
	dst []byte,
	head storeio.PageRef,
	expectTotal uint32,
	state *fileStoreState,
) ([]byte, error) {
	if head == (storeio.PageRef{}) || head.Kind != storeio.PageOverflow || expectTotal == 0 {
		return dst, ErrOverflowChainCorrupt
	}
	if cap(dst) < int(expectTotal) {
		dst = make([]byte, 0, int(expectTotal))
	}
	dst = dst[:0]
	quantum := uint32(c.options.PageSize)
	fileEnd := state.fileEnd
	nextLogicalID := state.root.NextLogicalID
	ref := head
	var have uint64
	want := uint64(expectTotal)
	for pages := 0; ref != (storeio.PageRef{}); pages++ {
		if pages > 0 && uint64(pages) > want {
			return dst, ErrOverflowChainCorrupt
		}
		lease, err := c.cache.Acquire(ref)
		if err != nil {
			return dst, err
		}
		hdr, nextDst, rerr := storeio.ReadAdmittedCachedOverflowPage(
			dst, lease.Header(), lease.Payload(), fileEnd, nextLogicalID, quantum,
		)
		lease.Release()
		if rerr != nil {
			return dst, rerr
		}
		if hdr.Total != want || hdr.Offset != have {
			return dst, ErrOverflowChainCorrupt
		}
		dst = nextDst
		have = uint64(len(dst))
		if have > want {
			return dst, ErrOverflowChainCorrupt
		}
		ref = hdr.Next
	}
	if have != want {
		return dst, ErrOverflowChainCorrupt
	}
	return dst, nil
}

func (c *Table) stageColumnarOverflowChain(
	tx *storeio.WriteTransaction,
	data []byte,
	generation uint64,
) (head storeio.PageRef, pages int, diskBytes uint64, err error) {
	quantum := uint32(c.options.PageSize)
	maxExtent := uint32(c.options.MaxPageSize)
	perPage := int(maxExtent) - primaryOverflowPageOverhead
	if perPage <= 0 || len(data) == 0 || len(data) > storeio.ColumnarWideMaxStripeBytes {
		return storeio.PageRef{}, 0, 0, fmt.Errorf("%w: columnar overflow data length %d", storeio.ErrInvalidWrite, len(data))
	}
	numPieces := 1 + (len(data)-1)/perPage
	var totalBound int
	for off := 0; off < len(data); {
		n := min(perPage, len(data)-off)
		totalBound += storeio.OverflowCompressBlockBound(n)
		off += n
	}
	arena := make([]byte, totalBound)
	prepared := make([]storeio.OverflowPreparedPiece, 0, numPieces)
	offsets := make([]int, 0, numPieces)
	used := 0
	for off := 0; off < len(data); {
		n := min(perPage, len(data)-off)
		bound := storeio.OverflowCompressBlockBound(n)
		prep, prepErr := storeio.PrepareOverflowPiece(arena[used:used+bound], data[off:off+n], quantum)
		if prepErr != nil {
			return storeio.PageRef{}, 0, 0, prepErr
		}
		if prep.Compressed() {
			used += prep.StoredLen()
		}
		prepared = append(prepared, prep)
		offsets = append(offsets, off)
		off += n
	}

	txPages := make([]storeio.TransactionPage, len(prepared))
	for i := range prepared {
		ext := prepared[i].ExtentSize()
		page, allocErr := tx.Allocate(storeio.PageOverflow, ext, 0)
		if allocErr != nil {
			return storeio.PageRef{}, 0, 0, allocErr
		}
		txPages[i] = page
		diskBytes += uint64(ext)
	}
	fileEnd := tx.FileEnd()
	nextLogicalID := tx.NextLogicalID()
	total := uint64(len(data))
	for i := range txPages {
		var next storeio.PageRef
		if i+1 < len(txPages) {
			next = txPages[i+1].Ref()
		}
		hdr := storeio.OverflowPageHeader{
			StoreID: c.storeID, Generation: generation,
			LogicalID: txPages[i].Ref().LogicalID, PageSize: txPages[i].Ref().Length,
			Total: total, Offset: uint64(offsets[i]), Next: next,
		}
		if _, err := storeio.EncodePreparedOverflowPage(
			txPages[i].Bytes(), hdr, prepared[i], fileEnd, nextLogicalID, quantum,
		); err != nil {
			return storeio.PageRef{}, 0, 0, err
		}
		if err := txPages[i].Stage(); err != nil {
			return storeio.PageRef{}, 0, 0, err
		}
	}
	return txPages[0].Ref(), len(txPages), diskBytes, nil
}

// --- WideBatch construction & clustering sort helpers -----------------------

func initWideBatchSchema(wb *columnbatch.WideBatch, specs []columnbatch.ColSpec) {
	wb.ResetSchema(specs...)
}

func appendWideColNull(col *columnbatch.Column) {
	row := col.Rows
	w := row >> 6
	for len(col.Nulls) <= w {
		col.Nulls = append(col.Nulls, 0)
	}
	col.Nulls[w] |= uint64(1) << (uint(row) & 63)
	col.SetNull(row)
	switch col.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		col.I64 = append(col.I64, 0)
	case columnbatch.TypeFloat64:
		col.F64 = append(col.F64, 0)
	case columnbatch.TypeBool:
		for len(col.Bools) <= w {
			col.Bools = append(col.Bools, 0)
		}
	case columnbatch.TypeBytes:
		col.Refs = append(col.Refs, 0)
	case columnbatch.TypeDynamic:
		col.Kinds = append(col.Kinds, uint8(columnbatch.DynNull))
		col.Words = append(col.Words, 0)
	}
	col.Rows++
}

func appendWideColValueFrom(dst *columnbatch.Column, src *columnbatch.Column, row int) error {
	if src.IsNull(row) {
		appendWideColNull(dst)
		return nil
	}
	r := dst.Rows
	if r >= storeio.ColumnarWideLeafMaxRows {
		return columnbatch.ErrBoundsExceeded
	}
	w := r >> 6
	for len(dst.Nulls) <= w {
		dst.Nulls = append(dst.Nulls, 0)
	}
	switch dst.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		dst.I64 = append(dst.I64, src.I64[row])
	case columnbatch.TypeFloat64:
		dst.F64 = append(dst.F64, src.F64[row])
	case columnbatch.TypeBool:
		for len(dst.Bools) <= w {
			dst.Bools = append(dst.Bools, 0)
		}
		if src.Bool(row) {
			dst.Bools[w] |= uint64(1) << (uint(r) & 63)
		}
	case columnbatch.TypeBytes:
		b := src.Bytes(row)
		off := len(dst.Arena)
		dst.Arena = append(dst.Arena, b...)
		dst.Refs = append(dst.Refs, columnbatch.PackRef(off, len(b)))
	case columnbatch.TypeDynamic:
		kind := src.DynamicKindAt(row)
		switch kind {
		case columnbatch.DynNull:
			appendWideColNull(dst)
			return nil
		case columnbatch.DynBool:
			var word uint64
			if src.DynamicBool(row) {
				word = 1
			}
			dst.Kinds = append(dst.Kinds, uint8(columnbatch.DynBool))
			dst.Words = append(dst.Words, word)
		case columnbatch.DynInt64:
			dst.Kinds = append(dst.Kinds, uint8(columnbatch.DynInt64))
			dst.Words = append(dst.Words, uint64(src.DynamicInt64(row)))
		case columnbatch.DynFloat64:
			dst.Kinds = append(dst.Kinds, uint8(columnbatch.DynFloat64))
			dst.Words = append(dst.Words, math.Float64bits(src.DynamicFloat64(row)))
		case columnbatch.DynBytes, columnbatch.DynJSON:
			b := src.DynamicBytes(row)
			off := len(dst.Arena)
			dst.Arena = append(dst.Arena, b...)
			dst.Kinds = append(dst.Kinds, uint8(kind))
			dst.Words = append(dst.Words, columnbatch.PackRef(off, len(b)))
		default:
			return columnbatch.ErrInvalidColumn
		}
	default:
		return columnbatch.ErrInvalidColumn
	}
	dst.Rows++
	return nil
}

func appendWideRowFromBatch(dst *columnbatch.WideBatch, src *columnbatch.Batch, row int) error {
	if len(dst.Cols) != len(src.Cols) {
		return ErrColumnarSchemaMismatch
	}
	for ci := range dst.Cols {
		if err := appendWideColValueFrom(&dst.Cols[ci], &src.Cols[ci], row); err != nil {
			return err
		}
	}
	dst.Rows++
	return nil
}

func compareWideColRows(col *columnbatch.Column, a, b int) int {
	aNull := col.IsNull(a)
	bNull := col.IsNull(b)
	if aNull && bNull {
		return 0
	}
	if aNull {
		return -1
	}
	if bNull {
		return 1
	}
	switch col.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		return cmp.Compare(col.I64[a], col.I64[b])
	case columnbatch.TypeFloat64:
		return cmp.Compare(col.F64[a], col.F64[b])
	case columnbatch.TypeBool:
		ab, bb := col.Bool(a), col.Bool(b)
		if ab == bb {
			return 0
		}
		if !ab {
			return -1
		}
		return 1
	case columnbatch.TypeBytes:
		return bytes.Compare(col.Bytes(a), col.Bytes(b))
	default:
		return 0
	}
}

type bytesRankScratch struct {
	dict          *bytemap.Table[uint32]
	distinctArena []byte
	distinctOff   []uint32
	perm          []uint32
	remap         []uint32
}

var bytesRankScratchPool = sync.Pool{
	New: func() any {
		return &bytesRankScratch{
			dict:        bytemap.NewTable[uint32](64),
			distinctOff: make([]uint32, 0, 65),
		}
	},
}

func acquireBytesRankScratch() *bytesRankScratch {
	s := bytesRankScratchPool.Get().(*bytesRankScratch)
	s.dict.Reset()
	s.distinctArena = s.distinctArena[:0]
	s.distinctOff = append(s.distinctOff[:0], 0)
	s.perm = s.perm[:0]
	s.remap = s.remap[:0]
	return s
}

func releaseBytesRankScratch(s *bytesRankScratch) {
	if s == nil {
		return
	}
	if s.dict.Len() > 16384 || cap(s.distinctArena) > 1<<20 {
		return
	}
	s.dict.Reset()
	bytesRankScratchPool.Put(s)
}

// encodeBytesColRanks assigns dense lexicographic integer ranks (0 = NULL,
// 1..K = sorted distinct values) to a low-cardinality TypeBytes column so
// clustering sort compares uint32 integers instead of calling bytes.Compare
// O(N log N) times. Returns (nil, 0, false) if distinct count exceeds maxCard.
func encodeBytesColRanks(col *columnbatch.Column, rows, maxCard int) ([]uint32, int, bool) {
	if col.Type != columnbatch.TypeBytes || rows == 0 {
		return nil, 0, false
	}
	s := acquireBytesRankScratch()
	defer releaseBytesRankScratch(s)
	rawIDs := make([]uint32, rows)
	for r := 0; r < rows; r++ {
		if col.IsNull(r) {
			rawIDs[r] = 0
			continue
		}
		b := col.Bytes(r)
		if id, ok := s.dict.Get(b); ok {
			rawIDs[r] = id
			continue
		}
		nDistinct := len(s.distinctOff) - 1
		if nDistinct >= maxCard || uint64(len(s.distinctArena))+uint64(len(b)) > math.MaxUint32 {
			return nil, 0, false
		}
		id := uint32(nDistinct + 1)
		s.dict.Put(b, id)
		s.distinctArena = append(s.distinctArena, b...)
		s.distinctOff = append(s.distinctOff, uint32(len(s.distinctArena)))
		rawIDs[r] = id
	}
	nDistinct := len(s.distinctOff) - 1
	if nDistinct == 0 {
		return rawIDs, 1, true
	}
	// Map original insertion IDs (1..K) to lexicographically sorted ranks (1..K).
	perm := slices.Grow(s.perm[:0], nDistinct)[:nDistinct]
	for i := range perm {
		perm[i] = uint32(i)
	}
	arena := s.distinctArena
	offs := s.distinctOff
	slices.SortFunc(perm, func(a, b uint32) int {
		return bytes.Compare(arena[offs[a]:offs[a+1]], arena[offs[b]:offs[b+1]])
	})
	remap := slices.Grow(s.remap[:0], nDistinct+1)[:nDistinct+1]
	remap[0] = 0
	for rankIdx, origIdx := range perm {
		remap[origIdx+1] = uint32(rankIdx + 1)
	}
	for r, id := range rawIDs {
		rawIDs[r] = remap[id]
	}
	s.perm = perm
	s.remap = remap
	return rawIDs, nDistinct + 1, true
}

func reorderWideColumn(dst, src *columnbatch.Column, order []int) error {
	rows := len(order)
	nWords := columnbatch.NullWords(rows)
	dst.Rows = rows
	dst.Nulls = make([]uint64, nWords)
	allNonNull := true
	for _, w := range src.Nulls {
		if w != 0 {
			allNonNull = false
			break
		}
	}
	if !allNonNull {
		for i, srcRow := range order {
			if src.IsNull(srcRow) {
				dst.Nulls[i>>6] |= uint64(1) << (uint(i) & 63)
			}
		}
		dst.RefreshNullState()
	}

	switch src.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		out := make([]int64, rows)
		s := src.I64
		if allNonNull {
			for i, srcRow := range order {
				out[i] = s[srcRow]
			}
		} else {
			for i, srcRow := range order {
				if (dst.Nulls[i>>6] & (uint64(1) << (uint(i) & 63))) == 0 {
					out[i] = s[srcRow]
				}
			}
		}
		dst.I64 = out
	case columnbatch.TypeFloat64:
		out := make([]float64, rows)
		s := src.F64
		if allNonNull {
			for i, srcRow := range order {
				out[i] = s[srcRow]
			}
		} else {
			for i, srcRow := range order {
				if (dst.Nulls[i>>6] & (uint64(1) << (uint(i) & 63))) == 0 {
					out[i] = s[srcRow]
				}
			}
		}
		dst.F64 = out
	case columnbatch.TypeBool:
		out := make([]uint64, nWords)
		for i, srcRow := range order {
			if (allNonNull || (dst.Nulls[i>>6]&(uint64(1)<<(uint(i)&63))) == 0) && src.Bool(srcRow) {
				out[i>>6] |= uint64(1) << (uint(i) & 63)
			}
		}
		dst.Bools = out
	case columnbatch.TypeBytes:
		refs := make([]uint64, rows)
		arena := make([]byte, 0, len(src.Arena))
		srcArena := src.Arena
		srcRefs := src.Refs
		if allNonNull {
			for i, srcRow := range order {
				off, length := columnbatch.UnpackRef(srcRefs[srcRow])
				dstOff := len(arena)
				arena = append(arena, srcArena[off:off+length]...)
				refs[i] = columnbatch.PackRef(dstOff, length)
			}
		} else {
			for i, srcRow := range order {
				if (dst.Nulls[i>>6] & (uint64(1) << (uint(i) & 63))) != 0 {
					continue
				}
				off, length := columnbatch.UnpackRef(srcRefs[srcRow])
				dstOff := len(arena)
				arena = append(arena, srcArena[off:off+length]...)
				refs[i] = columnbatch.PackRef(dstOff, length)
			}
		}
		dst.Refs = refs
		dst.Arena = arena
	default:
		// Fallback for dynamic or future column types.
		dst.Rows = 0
		dst.Nulls = dst.Nulls[:0]
		for _, srcRow := range order {
			if err := appendWideColValueFrom(dst, src, srcRow); err != nil {
				return err
			}
		}
	}
	return nil
}

func clusterSortWideBlock(
	wb *columnbatch.WideBatch,
	keys [][]byte,
	clusterByCols []int,
	blockBaseRow uint64,
) (*columnbatch.WideBatch, [][]byte, error) {
	if len(clusterByCols) == 0 {
		return wb, keys, nil
	}
	for _, ci := range clusterByCols {
		if ci < 0 || ci >= len(wb.Cols) {
			return nil, nil, fmt.Errorf("%w: clusterBy col %d out of range [0,%d)", columnbatch.ErrInvalidColumn, ci, len(wb.Cols))
		}
	}
	rows := wb.Rows
	const maxRankCard = 4096
	const maxBucketProduct = 16384

	// Pre-rank low-cardinality TypeBytes cluster_by columns so comparisons are
	// integer compares instead of O(N log N) bytes.Compare calls.
	ranks := make([][]uint32, len(clusterByCols))
	cards := make([]int, len(clusterByCols))
	prefixRanked := 0
	bucketCount := 1
	for k, ci := range clusterByCols {
		if wb.Cols[ci].Type != columnbatch.TypeBytes {
			break
		}
		r, card, ok := encodeBytesColRanks(&wb.Cols[ci], rows, maxRankCard)
		if !ok {
			break
		}
		ranks[k] = r
		cards[k] = card
		if bucketCount <= maxBucketProduct/max(card, 1) {
			bucketCount *= card
			prefixRanked = k + 1
		} else {
			prefixRanked = k
			break
		}
	}
	// Also rank any remaining low-cardinality TypeBytes columns after prefix.
	for k := prefixRanked; k < len(clusterByCols); k++ {
		if ranks[k] != nil {
			continue
		}
		ci := clusterByCols[k]
		if wb.Cols[ci].Type == columnbatch.TypeBytes {
			if r, card, ok := encodeBytesColRanks(&wb.Cols[ci], rows, maxRankCard); ok {
				ranks[k] = r
				cards[k] = card
			}
		}
	}

	var order []int
	compareTail := func(a, b, startK int) int {
		for k := startK; k < len(clusterByCols); k++ {
			if rk := ranks[k]; rk != nil {
				if c := cmp.Compare(rk[a], rk[b]); c != 0 {
					return c
				}
				continue
			}
			if c := compareWideColRows(&wb.Cols[clusterByCols[k]], a, b); c != 0 {
				return c
			}
		}
		return cmp.Compare(a, b)
	}

	if prefixRanked > 0 && bucketCount > 1 && bucketCount <= maxBucketProduct {
		// Stable counting sort on composite low-cardinality prefix key, then sort
		// only within each small bucket (fast insertion sort for mostly-sorted ts!).
		counts := make([]int, bucketCount)
		bucketIDs := make([]uint32, rows)
		for i := 0; i < rows; i++ {
			b := 0
			for k := 0; k < prefixRanked; k++ {
				b = b*cards[k] + int(ranks[k][i])
			}
			bucketIDs[i] = uint32(b)
			counts[b]++
		}
		offsets := make([]int, bucketCount+1)
		for b := 0; b < bucketCount; b++ {
			offsets[b+1] = offsets[b] + counts[b]
		}
		cursor := make([]int, bucketCount)
		copy(cursor, offsets[:bucketCount])
		order = make([]int, rows)
		for i := 0; i < rows; i++ {
			b := bucketIDs[i]
			pos := cursor[b]
			order[pos] = i
			cursor[b] = pos + 1
		}
		// Sort each bucket on remaining clusterByCols (often a single int64 ts).
		if prefixRanked < len(clusterByCols) {
			// Fast specialized path for single trailing non-null int64/decimal column.
			remColIdx := clusterByCols[prefixRanked]
			singleInt64 := prefixRanked+1 == len(clusterByCols) &&
				(wb.Cols[remColIdx].Type == columnbatch.TypeInt64 || wb.Cols[remColIdx].Type == columnbatch.TypeDecimal)
			var i64Vals []int64
			if singleInt64 {
				col := &wb.Cols[remColIdx]
				allNonNull := true
				for _, w := range col.Nulls {
					if w != 0 {
						allNonNull = false
						break
					}
				}
				if allNonNull {
					i64Vals = col.I64
				} else {
					singleInt64 = false
				}
			}
			for b := 0; b < bucketCount; b++ {
				lo, hi := offsets[b], offsets[b+1]
				if hi-lo <= 1 {
					continue
				}
				slice := order[lo:hi]
				if singleInt64 {
					// Quick ascending check: chronological inputs hit O(bucket) directly!
					sorted := true
					prev := i64Vals[slice[0]]
					for j := 1; j < len(slice); j++ {
						cur := i64Vals[slice[j]]
						if cur < prev {
							sorted = false
							break
						}
						prev = cur
					}
					if sorted {
						continue
					}
					if len(slice) <= 64 {
						for j := 1; j < len(slice); j++ {
							keyRow := slice[j]
							keyVal := i64Vals[keyRow]
							p := j - 1
							for p >= 0 && (i64Vals[slice[p]] > keyVal || (i64Vals[slice[p]] == keyVal && slice[p] > keyRow)) {
								slice[p+1] = slice[p]
								p--
							}
							slice[p+1] = keyRow
						}
						continue
					}
					slices.SortFunc(slice, func(a, b int) int {
						if c := cmp.Compare(i64Vals[a], i64Vals[b]); c != 0 {
							return c
						}
						return cmp.Compare(a, b)
					})
					continue
				}
				slices.SortFunc(slice, func(a, b int) int {
					return compareTail(a, b, prefixRanked)
				})
			}
		}
	} else {
		order = make([]int, rows)
		for i := range order {
			order[i] = i
		}
		slices.SortFunc(order, func(a, b int) int {
			return compareTail(a, b, 0)
		})
	}

	specs := make([]columnbatch.ColSpec, len(wb.Cols))
	for i := range wb.Cols {
		specs[i] = columnbatch.ColSpec{Name: wb.Cols[i].Name, Type: wb.Cols[i].Type, Scale: wb.Cols[i].Scale}
	}
	var sorted columnbatch.WideBatch
	sorted.ResetSchema(specs...)
	sorted.Rows = rows
	for ci := range wb.Cols {
		if err := reorderWideColumn(&sorted.Cols[ci], &wb.Cols[ci], order); err != nil {
			return nil, nil, err
		}
	}
	// Assign strictly ascending 8-byte BE physical keys for the clustered block.
	newKeys := make([][]byte, rows)
	keyArena := make([]byte, rows*8)
	for i := 0; i < rows; i++ {
		off := i * 8
		binary.BigEndian.PutUint64(keyArena[off:off+8], blockBaseRow+uint64(i))
		newKeys[i] = keyArena[off : off+8 : off+8]
	}
	return &sorted, newKeys, nil
}

type wideBlockPrepared struct {
	firstKey []byte
	lastKey  []byte
	rowCount int
	colCount int
	keyBlock []byte
	stripe   []byte
	skipMeta []byte
}

// PreparedWideBlock is an immutable, pre-encoded wide "VCSB" columnar block
// ready to be committed via PutColumnarWideBlocks or AppendColumnarWideBlocks
// without re-decoding or re-compressing.
type PreparedWideBlock struct {
	blk wideBlockPrepared
}

// Rows returns the number of rows encoded in the prepared wide block.
func (b PreparedWideBlock) Rows() int { return b.blk.rowCount }

// ApproxBytes returns the approximate encoded byte footprint of the block.
func (b PreparedWideBlock) ApproxBytes() int {
	return len(b.blk.keyBlock) + len(b.blk.stripe) + len(b.blk.skipMeta)
}

// FirstKey returns a copy-free view of the block's minimum physical key.
func (b PreparedWideBlock) FirstKey() []byte { return b.blk.firstKey }

// LastKey returns a copy-free view of the block's maximum physical key.
func (b PreparedWideBlock) LastKey() []byte { return b.blk.lastKey }

// Stripe returns a copy-free view of the block's encoded VCSB wide stripe.
func (b PreparedWideBlock) Stripe() []byte { return b.blk.stripe }

// PrepareColumnarWideBlock encodes wb (up to 65,536 rows) into a self-contained
// PreparedWideBlock with optional clustering sort and inline WSK1/VTT1 skip
// metadata. When clusterByCols is non-empty, rows are sorted by clusterByCols
// and assigned strictly ascending 8-byte big-endian physical keys starting at
// blockBaseRow.
func PrepareColumnarWideBlock(
	keys [][]byte,
	wb *columnbatch.WideBatch,
	clusterByCols []int,
	skipTextCols []int,
	blockBaseRow uint64,
	builder *storeio.ColumnarWideLeafBuilder,
) (PreparedWideBlock, error) {
	var localBuilder storeio.ColumnarWideLeafBuilder
	if builder == nil {
		builder = &localBuilder
	}
	blk, err := prepareWideBlockData(wb, keys, clusterByCols, skipTextCols, blockBaseRow, builder)
	if err != nil {
		return PreparedWideBlock{}, err
	}
	return PreparedWideBlock{blk: blk}, nil
}

func (c *Table) prepareWideBlock(
	wb *columnbatch.WideBatch,
	keys [][]byte,
	clusterByCols []int,
	skipTextCols []int,
	blockBaseRow uint64,
	builder *storeio.ColumnarWideLeafBuilder,
) (wideBlockPrepared, error) {
	return prepareWideBlockData(wb, keys, clusterByCols, skipTextCols, blockBaseRow, builder)
}

func prepareWideBlockData(
	wb *columnbatch.WideBatch,
	keys [][]byte,
	clusterByCols []int,
	skipTextCols []int,
	blockBaseRow uint64,
	builder *storeio.ColumnarWideLeafBuilder,
) (wideBlockPrepared, error) {
	if wb == nil || wb.Rows == 0 || wb.Rows > storeio.ColumnarWideLeafMaxRows {
		return wideBlockPrepared{}, fmt.Errorf("%w: invalid wide block row count", columnbatch.ErrInvalidBatch)
	}
	var err error
	wb, keys, err = clusterSortWideBlock(wb, keys, clusterByCols, blockBaseRow)
	if err != nil {
		return wideBlockPrepared{}, err
	}
	keyBlock, err := storeio.EncodeColumnarKeyBlockInto(nil, keys)
	if err != nil {
		return wideBlockPrepared{}, err
	}
	stripe, err := columnbatch.EncodeWideStripe(nil, wb)
	if err != nil {
		return wideBlockPrepared{}, err
	}
	if len(stripe) > storeio.ColumnarWideMaxStripeBytes {
		return wideBlockPrepared{}, fmt.Errorf("%w: wide stripe %d exceeds %d", storeio.ErrInvalidWrite, len(stripe), storeio.ColumnarWideMaxStripeBytes)
	}
	builder.Reset()
	skipMeta, err := storeio.BuildColumnarWideSkipMetaInto(nil, wb, skipTextCols, builder)
	if err != nil {
		return wideBlockPrepared{}, err
	}
	// Clone both boundary keys into one backing slice so callers may safely
	// reuse their key arena for subsequent blocks without aliasing.
	k0, k1 := keys[0], keys[len(keys)-1]
	bounds := make([]byte, len(k0)+len(k1))
	copy(bounds, k0)
	copy(bounds[len(k0):], k1)
	return wideBlockPrepared{
		firstKey: bounds[:len(k0):len(k0)],
		lastKey:  bounds[len(k0):],
		rowCount: wb.Rows,
		colCount: len(wb.Cols),
		keyBlock: keyBlock,
		stripe:   stripe,
		skipMeta: skipMeta,
	}, nil
}

func (c *Table) collectColumnarOverflowRefs(
	head storeio.PageRef,
	state *fileStoreState,
	dst map[storeio.PageRef]struct{},
) error {
	if head == (storeio.PageRef{}) || head.Kind != storeio.PageOverflow {
		return ErrOverflowChainCorrupt
	}
	quantum := uint32(c.options.PageSize)
	fileEnd := state.fileEnd
	nextLogicalID := state.root.NextLogicalID
	ref := head
	for ref != (storeio.PageRef{}) {
		if _, dup := dst[ref]; dup {
			return ErrOverflowChainCorrupt
		}
		dst[ref] = struct{}{}
		lease, err := c.cache.Acquire(ref)
		if err != nil {
			return err
		}
		hdr, _, rerr := storeio.ReadAdmittedCachedOverflowPage(
			nil, lease.Header(), lease.Payload(), fileEnd, nextLogicalID, quantum,
		)
		lease.Release()
		if rerr != nil {
			return rerr
		}
		ref = hdr.Next
	}
	return nil
}

func (c *Table) stagePreparedWideBlock(
	tx *storeio.WriteTransaction,
	colBuilder *storeio.ColumnarPrimaryGraphStreamBuilder,
	blk *wideBlockPrepared,
	generation uint64,
	leafBuf []byte,
	wideBuilder *storeio.ColumnarWideLeafBuilder,
	stats *WideSealStats,
) error {
	maxLeafPayload := storeio.CommonPrimaryLeafMaxExtentBytes - storeio.PageHeaderSize - storeio.PageTrailerSize
	stats.KeyBlockBytes += uint64(len(blk.keyBlock))
	stats.StripeBytes += uint64(len(blk.stripe))
	stats.SkipTrailerBytes += uint64(len(blk.skipMeta))

	hdr := storeio.CommonPrimaryLeafHeader{
		StoreID:    c.storeID,
		Generation: generation,
		Bucket:     storeio.BucketID(0), // restamped by StageRawLeaf
	}
	page, inlined, err := storeio.BuildColumnarWideLeafInline(
		leafBuf, hdr, blk.keyBlock, blk.stripe, blk.skipMeta,
		blk.rowCount, blk.colCount, wideBuilder,
	)
	if err != nil {
		return err
	}
	if inlined {
		stats.InlineBlocks++
		stats.DiskBytes += uint64(len(page))
	} else {
		stats.OverflowBlocks++
		stripeOverflow := true
		stripeRef, sPages, sBytes, sErr := c.stageColumnarOverflowChain(tx, blk.stripe, generation)
		if sErr != nil {
			return sErr
		}
		stats.OverflowPages += sPages
		stats.DiskBytes += sBytes

		// Keep keys inline when header + keyBlock + stripeRef + skipMeta fits in 64 KiB.
		// Otherwise spill keyBlock to its own <= 64 KiB PageOverflow chain.
		const headerAndStripeRef = 24 + storeio.PageRefSize + 4
		needWithInlineKeys := uint64(headerAndStripeRef) + uint64(len(blk.keyBlock)) + uint64(len(blk.skipMeta))
		var (
			keysOverflow  bool
			keyRef        storeio.PageRef
			inlineKeyData []byte
		)
		if needWithInlineKeys <= uint64(maxLeafPayload) {
			inlineKeyData = blk.keyBlock
		} else {
			keysOverflow = true
			var kPages int
			var kBytes uint64
			keyRef, kPages, kBytes, err = c.stageColumnarOverflowChain(tx, blk.keyBlock, generation)
			if err != nil {
				return err
			}
			stats.OverflowPages += kPages
			stats.DiskBytes += kBytes
		}
		page, err = storeio.BuildColumnarWideLeafExternal(
			leafBuf, hdr, blk.rowCount, blk.colCount,
			inlineKeyData, keysOverflow,
			blk.firstKey, blk.lastKey,
			keyRef, uint32(len(blk.keyBlock)),
			nil, stripeOverflow,
			stripeRef, uint32(len(blk.stripe)),
			blk.skipMeta, wideBuilder,
		)
		if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
			// Last-resort safety net: strip embedded VTT1 filters while preserving
			// every column's null flags and min/max bounds so COPY/SEAL never fails
			// with ErrCommonPrimaryLeafFull due to skip filters.
			var stripped []byte
			stripped, err = storeio.StripColumnarWideSkipVTT1Into(nil, blk.skipMeta, blk.colCount)
			if err != nil {
				return err
			}
			if !keysOverflow && uint64(headerAndStripeRef)+uint64(len(blk.keyBlock))+uint64(len(stripped)) > uint64(maxLeafPayload) {
				keysOverflow = true
				var kPages int
				var kBytes uint64
				keyRef, kPages, kBytes, err = c.stageColumnarOverflowChain(tx, blk.keyBlock, generation)
				if err != nil {
					return err
				}
				stats.OverflowPages += kPages
				stats.DiskBytes += kBytes
				inlineKeyData = nil
			}
			page, err = storeio.BuildColumnarWideLeafExternal(
				leafBuf, hdr, blk.rowCount, blk.colCount,
				inlineKeyData, keysOverflow,
				blk.firstKey, blk.lastKey,
				keyRef, uint32(len(blk.keyBlock)),
				nil, stripeOverflow,
				stripeRef, uint32(len(blk.stripe)),
				stripped, wideBuilder,
			)
		}
		if err != nil {
			return err
		}
		stats.DiskBytes += uint64(len(page))
	}
	return colBuilder.StageRawLeaf(page, blk.firstKey, blk.lastKey, uint64(blk.rowCount))
}

func (c *Table) publishWideBlocksLocked(
	state *fileStoreState,
	blocks []wideBlockPrepared,
	totalRows uint64,
) (WideSealStats, error) {
	return c.publishWideBlocksModeLocked(state, blocks, totalRows, false)
}

func (c *Table) publishWideBlocksModeLocked(
	state *fileStoreState,
	blocks []wideBlockPrepared,
	newRows uint64,
	appendExisting bool,
) (WideSealStats, error) {
	var stats WideSealStats
	stats.WideBlocks = len(blocks)

	if err := c.checkpointGroupPhysicalFence(); err != nil {
		return stats, err
	}
	if err := c.settleHeldLocked(); err != nil {
		return stats, err
	}
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return stats, storeio.ErrGenerationOrder
	}

	c.retireScratch = c.retireScratch[:0]
	c.retireRefScratch = c.retireRefScratch[:0]

	if err := c.refreshReusableFor(
		state, c.options.maxTransactionPages, c.options.freeFoldLimit,
	); err != nil {
		return stats, err
	}
	tx, err := c.beginWriteTransaction(
		c.options.maxTransactionPages,
		storeio.WriteTransactionOptions{
			StoreID: c.storeID, Generation: generation,
			PageSize: uint32(c.options.PageSize), FileEnd: state.fileEnd,
			NextLogicalID: state.root.NextLogicalID, Reusable: c.reusable,
			ReuseJournal: c.reuseJournal, ReusableIndex: &c.freeExtentIndex,
		},
	)
	if err != nil {
		return stats, err
	}
	abort := true
	retirementReserved := false
	defer func() {
		if abort {
			if retirementReserved {
				_ = c.reclaimer.CancelRetiredGeneration(state.root.Generation)
			}
			_ = tx.Abort()
		}
	}()

	colBuilder, err := storeio.NewColumnarPrimaryGraphStreamBuilder(tx)
	if err != nil {
		return stats, err
	}
	var wideBuilder storeio.ColumnarWideLeafBuilder
	leafBuf := make([]byte, storeio.CommonPrimaryLeafMaxExtentBytes)

	var keptOverflowRefs map[storeio.PageRef]struct{}
	var totalRows uint64
	if appendExisting && state.root.PrimaryRoot != (storeio.PageRef{}) {
		keptOverflowRefs = make(map[storeio.PageRef]struct{})
		catBounds := storeio.GlobalTabletCatalogBounds{
			StoreID:                c.storeID,
			SelectedRootGeneration: state.root.Generation,
			FileEnd:                state.fileEnd,
			NextLogicalID:          state.root.NextLogicalID,
		}
		var lastKeyBuf []byte
		var existingRows uint64
		walkErr := c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
			lease, err := c.cache.Acquire(route.Ref)
			if err != nil {
				return err
			}
			payload := lease.Payload()
			if storeio.PrimaryLeafClassPayload(payload) != storeio.CommonPrimaryLeafColumnar {
				lease.Release()
				return ErrColumnarLeafMismatch
			}
			wv, ok := storeio.AdmittedCachedColumnarWideLeaf(lease.Header(), payload, c.storeID, route.Bucket)
			if !ok {
				lease.Release()
				return storeio.ErrCommonPrimaryLeafCorrupt
			}
			if wv.Rows() == 0 {
				lease.Release()
				return nil
			}
			fk, fkOK := wv.FirstKey()
			var lk []byte
			var lkOK bool
			lk, lkOK = wv.LastKey(lastKeyBuf[:0])
			if !fkOK || !lkOK {
				lease.Release()
				return storeio.ErrCommonPrimaryLeafCorrupt
			}
			lastKeyBuf = lk
			rawPage := lease.Page()
			stageErr := colBuilder.StageRawLeaf(rawPage, fk, lastKeyBuf, uint64(wv.Rows()))
			hasStripeOv := wv.HasStripeOverflow()
			sHead := wv.StripeOverflowHead()
			hasKeysOv := wv.HasKeysOverflow()
			kHead := wv.KeyOverflowHead()
			rows := uint64(wv.Rows())
			lease.Release()
			if stageErr != nil {
				return stageErr
			}
			if hasStripeOv {
				if cerr := c.collectColumnarOverflowRefs(sHead, state, keptOverflowRefs); cerr != nil {
					return cerr
				}
			}
			if hasKeysOv {
				if cerr := c.collectColumnarOverflowRefs(kHead, state, keptOverflowRefs); cerr != nil {
					return cerr
				}
			}
			existingRows += rows
			return nil
		})
		if walkErr != nil {
			return stats, walkErr
		}
		if len(blocks) > 0 && len(lastKeyBuf) > 0 && bytes.Compare(lastKeyBuf, blocks[0].firstKey) >= 0 {
			return stats, fmt.Errorf("%w: append wide block first key not greater than existing last key", storeio.ErrInvalidWrite)
		}
		totalRows = existingRows
	}

	for bi := range blocks {
		if err := c.stagePreparedWideBlock(tx, colBuilder, &blocks[bi], generation, leafBuf, &wideBuilder, &stats); err != nil {
			return stats, err
		}
		totalRows += uint64(blocks[bi].rowCount)
	}
	stats.RowsSealed = totalRows
	if !appendExisting && newRows != totalRows {
		stats.RowsSealed = newRows
		totalRows = newRows
	}

	newRoot, err := colBuilder.Finish()
	if err != nil {
		return stats, err
	}

	// Collect all existing reachable primary refs so COW swap retires every old
	// catalog, routing page, replaced leaf, and (for non-append rebuilds) old
	// overflow chain cleanly.
	if state.root.PrimaryRoot != (storeio.PageRef{}) {
		catBounds := storeio.GlobalTabletCatalogBounds{
			StoreID:                c.storeID,
			SelectedRootGeneration: state.root.Generation,
			FileEnd:                state.fileEnd,
			NextLogicalID:          state.root.NextLogicalID,
		}
		if err := storeio.VisitPrimaryGraphRefs(c.cache, state.root.PrimaryRoot, catBounds, func(ref storeio.PageRef) error {
			if len(keptOverflowRefs) > 0 {
				if _, keep := keptOverflowRefs[ref]; keep {
					return nil
				}
			}
			return c.appendPrimaryRetirement(state, ref)
		}); err != nil {
			return stats, err
		}
	}

	freeLog, err := c.syncFreeLogFor(tx, state, c.options.freeFoldLimit)
	if err != nil {
		return stats, fmt.Errorf("vibedb: persist wide seal reusable extents: %w", err)
	}
	value, err := c.primaryStateValue(tx, state, generation, newRoot, freeLog.head, freeLog.inline, totalRows)
	if err != nil {
		return stats, err
	}
	nextInline := *freeLog.inline
	if err := c.reserveFileRetirements(); err != nil {
		return stats, fmt.Errorf("vibedb: reserve wide seal retirements: %w", err)
	}
	retirementReserved = true

	c.snapshotGate.Lock()
	c.beginReaderFence()
	retiring := !c.anyActiveReaders()
	absorbedStart := len(c.retirementAbsorbed)
	if retiring {
		absorbed := c.retirementAbsorbed
		var extracted []storeio.FreeExtent
		extracted, err = tx.PublishInlineRetiring(
			value.root, nextInline,
			c.retireRefScratch, c.retireScratch,
			c.neverDurableRetirementOutput(),
		)
		c.retirementAbsorbed = absorbed[:len(extracted)]
	} else {
		err = tx.PublishInline(value.root, nextInline)
	}
	if err != nil {
		clear(c.retirementAbsorbed[absorbedStart:])
		c.retirementAbsorbed = c.retirementAbsorbed[:absorbedStart]
		c.endReaderFence()
		c.snapshotGate.Unlock()
		return stats, err
	}
	abort = false
	nextState := c.nextFileState(value.root, value.fileEnd, value.freeHead)
	c.pageValidator.update(nextState)
	c.primaryRouter.Store(nil)
	c.publishFileState(nextState)
	if retiring {
		c.cache.MarkUnreachable(c.retireRefScratch)
		c.extractNeverDurableRetirements(absorbedStart)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	c.finalizeReusable()
	c.commitFreeLog(freeLog)
	c.inlineFree = nextInline

	if c.deferredCanonicalLane() {
		err = c.flushPublishedPhysicalLocked()
	} else {
		err = c.waitPublished(generation)
	}
	if err != nil {
		return stats, err
	}

	// Rebuild resident router eagerly so subsequent reads stay O(log N) hot.
	newBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                c.storeID,
		SelectedRootGeneration: nextState.root.Generation,
		FileEnd:                nextState.fileEnd,
		NextLogicalID:          nextState.root.NextLogicalID,
	}
	if nextRouter, rerr := storeio.BuildResidentPrimaryRouter(c.cache, newRoot, newBounds); rerr == nil {
		c.primaryRouter.Store(nextRouter)
	}
	return stats, nil
}

// PutColumnarWideBlocks atomically replaces the table contents with one or more
// pre-encoded wide "VCSB" blocks in a single COW root swap and fsync. Blocks
// must have strictly ascending, non-overlapping physical key ranges.
func (c *Table) PutColumnarWideBlocks(blocks []PreparedWideBlock) error {
	if c == nil {
		return ErrClosed
	}
	if !c.isColumnar() || len(c.options.indexes) != 0 {
		return ErrColumnarLeafMismatch
	}
	if len(blocks) == 0 {
		return nil
	}
	prepared := make([]wideBlockPrepared, len(blocks))
	var totalRows uint64
	for i := range blocks {
		blk := blocks[i].blk
		if blk.rowCount == 0 || len(blk.firstKey) == 0 || len(blk.lastKey) == 0 {
			return columnbatch.ErrInvalidBatch
		}
		if i > 0 && bytes.Compare(prepared[i-1].lastKey, blk.firstKey) >= 0 {
			return fmt.Errorf("%w: wide blocks not strictly ordered", storeio.ErrInvalidWrite)
		}
		prepared[i] = blk
		totalRows += uint64(blk.rowCount)
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed {
		return ErrClosed
	}
	state := c.state.Load()
	_, err := c.publishWideBlocksModeLocked(state, prepared, totalRows, false)
	return err
}

// AppendColumnarWideBlocks atomically appends one or more pre-encoded wide
// "VCSB" blocks after the table's existing leaves in a single COW root swap
// without decoding, re-compressing, or rewriting existing PageOverflow chains.
// Existing leaves' keys must be strictly less than blocks[0].FirstKey().
func (c *Table) AppendColumnarWideBlocks(blocks []PreparedWideBlock) error {
	if c == nil {
		return ErrClosed
	}
	if !c.isColumnar() || len(c.options.indexes) != 0 {
		return ErrColumnarLeafMismatch
	}
	if len(blocks) == 0 {
		return nil
	}
	prepared := make([]wideBlockPrepared, len(blocks))
	var newRows uint64
	for i := range blocks {
		blk := blocks[i].blk
		if blk.rowCount == 0 || len(blk.firstKey) == 0 || len(blk.lastKey) == 0 {
			return columnbatch.ErrInvalidBatch
		}
		if i > 0 && bytes.Compare(prepared[i-1].lastKey, blk.firstKey) >= 0 {
			return fmt.Errorf("%w: wide blocks not strictly ordered", storeio.ErrInvalidWrite)
		}
		prepared[i] = blk
		newRows += uint64(blk.rowCount)
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed {
		return ErrClosed
	}
	state := c.state.Load()
	_, err := c.publishWideBlocksModeLocked(state, prepared, newRows, true)
	return err
}

// AppendColumnarWideBatch encodes up to 65,536 rows directly as a wide "VCSB"
// block and appends it after existing leaves in a single COW root swap without
// rewriting prior overflow chains. When clusterByCols is non-empty and the
// table already contains 8-byte BE clustered keys, the new block is assigned
// monotonically increasing physical keys starting immediately after the last
// existing block's max key.
func (c *Table) AppendColumnarWideBatch(
	keys [][]byte,
	wb *columnbatch.WideBatch,
	clusterByCols []int,
	skipTextCols []int,
) error {
	if c == nil {
		return ErrClosed
	}
	if !c.isColumnar() || len(c.options.indexes) != 0 {
		return ErrColumnarLeafMismatch
	}
	if wb == nil || len(keys) != wb.Rows {
		return columnbatch.ErrInvalidBatch
	}
	if wb.Rows == 0 {
		return nil
	}
	if wb.Rows > storeio.ColumnarWideLeafMaxRows {
		return fmt.Errorf("%w: rows=%d exceeds %d", columnbatch.ErrBoundsExceeded, wb.Rows, storeio.ColumnarWideLeafMaxRows)
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed {
		return ErrClosed
	}
	state := c.state.Load()
	blockBase := uint64(1)
	if len(clusterByCols) > 0 && state.root.PrimaryRoot != (storeio.PageRef{}) {
		catBounds := storeio.GlobalTabletCatalogBounds{
			StoreID:                c.storeID,
			SelectedRootGeneration: state.root.Generation,
			FileEnd:                state.fileEnd,
			NextLogicalID:          state.root.NextLogicalID,
		}
		var lastKeyBuf []byte
		if err := c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
			lease, err := c.cache.Acquire(route.Ref)
			if err != nil {
				return err
			}
			payload := lease.Payload()
			if storeio.PrimaryLeafClassPayload(payload) != storeio.CommonPrimaryLeafColumnar {
				lease.Release()
				return ErrColumnarLeafMismatch
			}
			wv, ok := storeio.AdmittedCachedColumnarWideLeaf(lease.Header(), payload, c.storeID, route.Bucket)
			if !ok {
				lease.Release()
				return storeio.ErrCommonPrimaryLeafCorrupt
			}
			if wv.Rows() > 0 {
				var lkOK bool
				lastKeyBuf, lkOK = wv.LastKey(lastKeyBuf[:0])
				if !lkOK {
					lease.Release()
					return storeio.ErrCommonPrimaryLeafCorrupt
				}
			}
			lease.Release()
			return nil
		}); err != nil {
			return err
		}
		if len(lastKeyBuf) > 0 {
			if len(lastKeyBuf) != 8 {
				return fmt.Errorf("%w: cannot auto-sequence clustered wide append after %d-byte key", storeio.ErrInvalidWrite, len(lastKeyBuf))
			}
			prev := binary.BigEndian.Uint64(lastKeyBuf)
			if prev == math.MaxUint64 {
				return fmt.Errorf("%w: clustered wide block key overflow", storeio.ErrInvalidWrite)
			}
			blockBase = prev + 1
		}
	}
	var builder storeio.ColumnarWideLeafBuilder
	blk, err := c.prepareWideBlock(wb, keys, clusterByCols, skipTextCols, blockBase, &builder)
	if err != nil {
		return err
	}
	_, err = c.publishWideBlocksModeLocked(state, []wideBlockPrepared{blk}, uint64(blk.rowCount), true)
	return err
}

// PutColumnarWideBatch writes up to 65,536 rows directly as a wide "VCSB" cold
// block with inline WSK1 min/max + optional VTT1 token/trigram skip filters.
// Existing rows in the table are replaced atomically via COW root swap.
// Intended for sealed cold partitions and bulk ingest tests.
func (c *Table) PutColumnarWideBatch(
	keys [][]byte,
	wb *columnbatch.WideBatch,
	clusterByCols []int,
	skipTextCols []int,
) error {
	if c == nil {
		return ErrClosed
	}
	if !c.isColumnar() {
		return ErrColumnarLeafMismatch
	}
	if len(c.options.indexes) != 0 {
		return ErrColumnarLeafMismatch
	}
	if wb == nil || len(keys) != wb.Rows {
		return columnbatch.ErrInvalidBatch
	}
	if wb.Rows == 0 {
		return nil
	}
	if wb.Rows > storeio.ColumnarWideLeafMaxRows {
		return fmt.Errorf("%w: rows=%d exceeds %d", columnbatch.ErrBoundsExceeded, wb.Rows, storeio.ColumnarWideLeafMaxRows)
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed {
		return ErrClosed
	}
	state := c.state.Load()
	var builder storeio.ColumnarWideLeafBuilder
	blk, err := c.prepareWideBlock(wb, keys, clusterByCols, skipTextCols, 1, &builder)
	if err != nil {
		return err
	}
	_, err = c.publishWideBlocksLocked(state, []wideBlockPrepared{blk}, uint64(blk.rowCount))
	return err
}

// SealWideColumnar synchronously coalesces all existing "VCSB" columnar leaves
// into wide cold blocks (up to 65,536 rows each), optionally clustering rows
// within each block by clusterByCols, building inline WSK1 min/max bounds and
// VTT1 Binary-Fuse3 token/trigram filters for skipTextCols, and atomically
// swapping the durable root while retiring all old leaves and overflow chains.
// Zero background goroutines are spawned.
func (c *Table) SealWideColumnar(clusterByCols []int, skipTextCols []int) (WideSealStats, error) {
	var stats WideSealStats
	if c == nil {
		return stats, ErrClosed
	}
	if !c.isColumnar() {
		return stats, ErrColumnarLeafMismatch
	}
	if len(c.options.indexes) != 0 {
		return stats, ErrColumnarLeafMismatch
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed {
		return stats, ErrClosed
	}
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return stats, nil
	}
	if len(c.options.ColumnarCols) == 0 {
		return stats, ErrColumnarLeafMismatch
	}
	for _, ci := range clusterByCols {
		if ci < 0 || ci >= len(c.options.ColumnarCols) {
			return stats, fmt.Errorf("%w: clusterBy col %d out of range", columnbatch.ErrInvalidColumn, ci)
		}
	}

	var (
		blocks      []wideBlockPrepared
		curWB       columnbatch.WideBatch
		curKeys     [][]byte
		curKeyArena []byte
		blockBase   uint64 = 1
		totalRows   uint64
		inputLeaves int
		wideBuilder storeio.ColumnarWideLeafBuilder
		scanBatch   = columnbatch.GetBatch()
		scanKeys    ColumnarKeys
	)
	defer columnbatch.PutBatch(scanBatch)
	initWideBatchSchema(&curWB, c.options.ColumnarCols)

	// Normalize curKeys slices against final curKeyArena before sealing each block.
	finalizeKeySlices := func(keys [][]byte, arena []byte) [][]byte {
		out := make([][]byte, len(keys))
		off := 0
		for i, k := range keys {
			n := len(k)
			out[i] = arena[off : off+n : off+n]
			off += n
		}
		return out
	}
	flushBlock := func() error {
		if curWB.Rows == 0 {
			return nil
		}
		finalKeys := finalizeKeySlices(curKeys, curKeyArena)
		blk, err := c.prepareWideBlock(&curWB, finalKeys, clusterByCols, skipTextCols, blockBase, &wideBuilder)
		if err != nil {
			return err
		}
		blocks = append(blocks, blk)
		blockBase += uint64(blk.rowCount)
		curWB.Reset()
		initWideBatchSchema(&curWB, c.options.ColumnarCols)
		curKeys = curKeys[:0]
		curKeyArena = curKeyArena[:0]
		return nil
	}

	// Count input leaves and stream all existing rows (supports both legacy v1 and wide VCSB).
	catBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                c.storeID,
		SelectedRootGeneration: state.root.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}
	err := c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
		inputLeaves++
		lease, err := c.cache.Acquire(route.Ref)
		if err != nil {
			return err
		}
		_, err = c.decodeColumnarLeafLease(&lease, route.Bucket, nil, scanBatch, &scanKeys, func(b *columnbatch.Batch) error {
			for r := 0; r < b.Rows; r++ {
				if curWB.Rows == storeio.ColumnarWideLeafMaxRows {
					if ferr := flushBlock(); ferr != nil {
						return ferr
					}
				}
				if aerr := appendWideRowFromBatch(&curWB, b, r); aerr != nil {
					return aerr
				}
				k := scanKeys.Keys[r]
				start := len(curKeyArena)
				curKeyArena = append(curKeyArena, k...)
				curKeys = append(curKeys, curKeyArena[start:len(curKeyArena):len(curKeyArena)])
				totalRows++
			}
			return nil
		})
		return err
	})
	if err != nil {
		return stats, err
	}
	if err := flushBlock(); err != nil {
		return stats, err
	}
	if totalRows == 0 {
		return stats, nil
	}
	stats, err = c.publishWideBlocksLocked(state, blocks, totalRows)
	stats.InputLeaves = inputLeaves
	return stats, err
}

// ExpireWideColumnarBefore synchronously drops all wide "VCSB" blocks whose
// inline WSK1 metadata proves max(partCol) < cutoff (O(1) drop without
// decompressing a single byte or reading overflow extents), keeps blocks where
// min(partCol) >= cutoff or allNull untouched (zero rewrite, preserving their
// PageOverflow chains), and filters only straddling boundary blocks or legacy
// small leaves. Rows with NULL partCol are preserved (matching SQL semantics).
// Exact original primary keys are preserved for filtered blocks.
// Zero background goroutines are spawned.
func (c *Table) ExpireWideColumnarBefore(
	partCol int,
	cutoff int64,
	skipTextCols []int,
) (WideExpireStats, error) {
	var stats WideExpireStats
	if c == nil {
		return stats, ErrClosed
	}
	if !c.isColumnar() || len(c.options.indexes) != 0 {
		return stats, ErrColumnarLeafMismatch
	}
	if partCol < 0 || partCol >= len(c.options.ColumnarCols) {
		return stats, fmt.Errorf("%w: partition col %d out of range", columnbatch.ErrInvalidColumn, partCol)
	}
	partType := c.options.ColumnarCols[partCol].Type
	if partType != columnbatch.TypeInt64 && partType != columnbatch.TypeDecimal {
		return stats, fmt.Errorf("%w: ExpireWideColumnarBefore requires int64/decimal column, got %v", columnbatch.ErrInvalidColumn, partType)
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed {
		return stats, ErrClosed
	}
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return stats, nil
	}

	type expireAction uint8
	const (
		expireDrop expireAction = iota
		expireKeep
		expireFilter
	)
	type leafPlan struct {
		ref    storeio.PageRef
		bucket storeio.BucketID
		action expireAction
		rows   uint64
	}
	catBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                c.storeID,
		SelectedRootGeneration: state.root.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}
	var plans []leafPlan
	var needsMutation bool
	var preKeptRows uint64
	var preKeptBlocks int

	// Phase 1: classify every leaf from inline metadata only (zero overflow reads).
	err := c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
		lease, err := c.cache.Acquire(route.Ref)
		if err != nil {
			return err
		}
		payload := lease.Payload()
		if storeio.PrimaryLeafClassPayload(payload) != storeio.CommonPrimaryLeafColumnar {
			lease.Release()
			return ErrColumnarLeafMismatch
		}
		wv, ok := storeio.AdmittedCachedColumnarWideLeaf(lease.Header(), payload, c.storeID, route.Bucket)
		if !ok {
			lease.Release()
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		rows := uint64(wv.Rows())
		isWide := wv.IsWide()
		var action expireAction
		if rows == 0 {
			action = expireDrop
		} else if isWide {
			minV, maxV, hasNull, allNull, boundsOK := wv.SkipMeta().Int64Bounds(partCol)
			switch {
			case boundsOK && !hasNull && !allNull && maxV < cutoff:
				action = expireDrop
				needsMutation = true
			case boundsOK && (allNull || minV >= cutoff):
				action = expireKeep
				preKeptBlocks++
				preKeptRows += rows
			default:
				action = expireFilter
				needsMutation = true
			}
		} else {
			action = expireFilter
			needsMutation = true
		}
		lease.Release()
		plans = append(plans, leafPlan{
			ref:    route.Ref,
			bucket: route.Bucket,
			action: action,
			rows:   rows,
		})
		return nil
	})
	if err != nil {
		return stats, err
	}
	stats.InputLeaves = len(plans)
	if !needsMutation {
		stats.KeptBlocks = preKeptBlocks
		stats.RowsKept = preKeptRows
		return stats, nil
	}

	// Phase 2: atomic COW root swap dropping disjoint leaves and reusing kept overflow chains.
	if err := c.checkpointGroupPhysicalFence(); err != nil {
		return stats, err
	}
	if err := c.settleHeldLocked(); err != nil {
		return stats, err
	}
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return stats, storeio.ErrGenerationOrder
	}
	c.retireScratch = c.retireScratch[:0]
	c.retireRefScratch = c.retireRefScratch[:0]
	if err := c.refreshReusableFor(
		state, c.options.maxTransactionPages, c.options.freeFoldLimit,
	); err != nil {
		return stats, err
	}
	tx, err := c.beginWriteTransaction(
		c.options.maxTransactionPages,
		storeio.WriteTransactionOptions{
			StoreID: c.storeID, Generation: generation,
			PageSize: uint32(c.options.PageSize), FileEnd: state.fileEnd,
			NextLogicalID: state.root.NextLogicalID, Reusable: c.reusable,
			ReuseJournal: c.reuseJournal, ReusableIndex: &c.freeExtentIndex,
		},
	)
	if err != nil {
		return stats, err
	}
	abort := true
	retirementReserved := false
	defer func() {
		if abort {
			if retirementReserved {
				_ = c.reclaimer.CancelRetiredGeneration(state.root.Generation)
			}
			_ = tx.Abort()
		}
	}()

	colBuilder, err := storeio.NewColumnarPrimaryGraphStreamBuilder(tx)
	if err != nil {
		return stats, err
	}
	var (
		wideBuilder      storeio.ColumnarWideLeafBuilder
		leafBuf          = make([]byte, storeio.CommonPrimaryLeafMaxExtentBytes)
		sealStats        WideSealStats
		keptOverflowRefs = make(map[storeio.PageRef]struct{})
		lastKeyBuf       []byte
		scanBatch        = columnbatch.GetBatch()
		scanKeys         ColumnarKeys
		totalKeptRows    uint64
	)
	defer columnbatch.PutBatch(scanBatch)

	for _, lp := range plans {
		switch lp.action {
		case expireDrop:
			if lp.rows > 0 {
				stats.DroppedBlocks++
				stats.RowsDropped += lp.rows
			}
		case expireKeep:
			lease, err := c.cache.Acquire(lp.ref)
			if err != nil {
				return stats, err
			}
			payload := lease.Payload()
			wv, ok := storeio.AdmittedCachedColumnarWideLeaf(lease.Header(), payload, c.storeID, lp.bucket)
			if !ok {
				lease.Release()
				return stats, storeio.ErrCommonPrimaryLeafCorrupt
			}
			fk, fkOK := wv.FirstKey()
			var lkOK bool
			lastKeyBuf, lkOK = wv.LastKey(lastKeyBuf[:0])
			if !fkOK || !lkOK {
				lease.Release()
				return stats, storeio.ErrCommonPrimaryLeafCorrupt
			}
			rawPage := lease.Page()
			stageErr := colBuilder.StageRawLeaf(rawPage, fk, lastKeyBuf, uint64(wv.Rows()))
			hasStripeOv := wv.HasStripeOverflow()
			sHead := wv.StripeOverflowHead()
			hasKeysOv := wv.HasKeysOverflow()
			kHead := wv.KeyOverflowHead()
			rows := uint64(wv.Rows())
			lease.Release()
			if stageErr != nil {
				return stats, stageErr
			}
			if hasStripeOv {
				if cerr := c.collectColumnarOverflowRefs(sHead, state, keptOverflowRefs); cerr != nil {
					return stats, cerr
				}
			}
			if hasKeysOv {
				if cerr := c.collectColumnarOverflowRefs(kHead, state, keptOverflowRefs); cerr != nil {
					return stats, cerr
				}
			}
			stats.KeptBlocks++
			stats.RowsKept += rows
			totalKeptRows += rows
		case expireFilter:
			lease, err := c.cache.Acquire(lp.ref)
			if err != nil {
				return stats, err
			}
			var filteredWB columnbatch.WideBatch
			initWideBatchSchema(&filteredWB, c.options.ColumnarCols)
			var filteredKeys [][]byte
			var filteredKeyArena []byte
			var keptInLeaf, droppedInLeaf uint64
			_, err = c.decodeColumnarLeafLease(&lease, lp.bucket, nil, scanBatch, &scanKeys, func(b *columnbatch.Batch) error {
				pCol := &b.Cols[partCol]
				for r := 0; r < b.Rows; r++ {
					if !pCol.IsNull(r) && pCol.I64[r] < cutoff {
						droppedInLeaf++
						continue
					}
					if aerr := appendWideRowFromBatch(&filteredWB, b, r); aerr != nil {
						return aerr
					}
					k := scanKeys.Keys[r]
					start := len(filteredKeyArena)
					filteredKeyArena = append(filteredKeyArena, k...)
					filteredKeys = append(filteredKeys, filteredKeyArena[start:len(filteredKeyArena):len(filteredKeyArena)])
					keptInLeaf++
				}
				return nil
			})
			if err != nil {
				return stats, err
			}
			stats.RowsDropped += droppedInLeaf
			if keptInLeaf == 0 {
				if droppedInLeaf > 0 {
					stats.DroppedBlocks++
				}
				continue
			}
			finalKeys := make([][]byte, len(filteredKeys))
			off := 0
			for i, k := range filteredKeys {
				n := len(k)
				finalKeys[i] = filteredKeyArena[off : off+n : off+n]
				off += n
			}
			// Pass clusterByCols=nil to preserve exact original primary keys.
			blk, err := c.prepareWideBlock(&filteredWB, finalKeys, nil, skipTextCols, 1, &wideBuilder)
			if err != nil {
				return stats, err
			}
			if err := c.stagePreparedWideBlock(tx, colBuilder, &blk, generation, leafBuf, &wideBuilder, &sealStats); err != nil {
				return stats, err
			}
			stats.FilteredBlocks++
			stats.RowsKept += keptInLeaf
			totalKeptRows += keptInLeaf
		}
	}

	var newRoot storeio.PageRef
	if totalKeptRows > 0 {
		newRoot, err = colBuilder.Finish()
		if err != nil {
			return stats, err
		}
	} else {
		newRoot, err = storeio.BuildEmptyPrimaryGraphSummarized(tx, c.options.skipIndexes)
		if err != nil {
			return stats, err
		}
	}

	// Retire every old reachable primary ref except overflow chains reused by kept leaves.
	if err := storeio.VisitPrimaryGraphRefs(c.cache, state.root.PrimaryRoot, catBounds, func(ref storeio.PageRef) error {
		if len(keptOverflowRefs) > 0 {
			if _, keep := keptOverflowRefs[ref]; keep {
				return nil
			}
		}
		return c.appendPrimaryRetirement(state, ref)
	}); err != nil {
		return stats, err
	}
	stats.OverflowRefsKept = len(keptOverflowRefs)

	freeLog, err := c.syncFreeLogFor(tx, state, c.options.freeFoldLimit)
	if err != nil {
		return stats, fmt.Errorf("vibedb: persist wide expire reusable extents: %w", err)
	}
	value, err := c.primaryStateValue(tx, state, generation, newRoot, freeLog.head, freeLog.inline, totalKeptRows)
	if err != nil {
		return stats, err
	}
	nextInline := *freeLog.inline
	if err := c.reserveFileRetirements(); err != nil {
		return stats, fmt.Errorf("vibedb: reserve wide expire retirements: %w", err)
	}
	retirementReserved = true

	c.snapshotGate.Lock()
	c.beginReaderFence()
	retiring := !c.anyActiveReaders()
	absorbedStart := len(c.retirementAbsorbed)
	if retiring {
		absorbed := c.retirementAbsorbed
		var extracted []storeio.FreeExtent
		extracted, err = tx.PublishInlineRetiring(
			value.root, nextInline,
			c.retireRefScratch, c.retireScratch,
			c.neverDurableRetirementOutput(),
		)
		c.retirementAbsorbed = absorbed[:len(extracted)]
	} else {
		err = tx.PublishInline(value.root, nextInline)
	}
	if err != nil {
		clear(c.retirementAbsorbed[absorbedStart:])
		c.retirementAbsorbed = c.retirementAbsorbed[:absorbedStart]
		c.endReaderFence()
		c.snapshotGate.Unlock()
		return stats, err
	}
	abort = false
	nextState := c.nextFileState(value.root, value.fileEnd, value.freeHead)
	c.pageValidator.update(nextState)
	c.primaryRouter.Store(nil)
	c.publishFileState(nextState)
	if retiring {
		c.cache.MarkUnreachable(c.retireRefScratch)
		c.extractNeverDurableRetirements(absorbedStart)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	c.finalizeReusable()
	c.commitFreeLog(freeLog)
	c.inlineFree = nextInline

	if c.deferredCanonicalLane() {
		err = c.flushPublishedPhysicalLocked()
	} else {
		err = c.waitPublished(generation)
	}
	if err != nil {
		return stats, err
	}
	if newRoot != (storeio.PageRef{}) {
		newBounds := storeio.GlobalTabletCatalogBounds{
			StoreID:                c.storeID,
			SelectedRootGeneration: nextState.root.Generation,
			FileEnd:                nextState.fileEnd,
			NextLogicalID:          nextState.root.NextLogicalID,
		}
		if nextRouter, rerr := storeio.BuildResidentPrimaryRouter(c.cache, newRoot, newBounds); rerr == nil {
			c.primaryRouter.Store(nextRouter)
		}
	}
	return stats, nil
}

// --- Point lookup & decode helpers for wide overflow leaves -----------------

func (c *Table) findKeyInWideColumnarLeaf(
	lease *storeio.PageLease,
	view *storeio.ColumnarPrimaryLeafView,
	key []byte,
	state *fileStoreState,
) (int, bool, error) {
	if !view.HasKeysOverflow() {
		idx, found := view.FindKey(key)
		lease.Release()
		return idx, found, nil
	}
	if fk, ok := view.FirstKey(); ok && bytes.Compare(key, fk) < 0 {
		lease.Release()
		return 0, false, nil
	}
	if lk, ok := view.ExtLastKey(); ok && bytes.Compare(key, lk) > 0 {
		lease.Release()
		return 0, false, nil
	}
	kHead := view.KeyOverflowHead()
	kTotal := view.KeyBlockTotalBytes()
	rows := view.Len()
	lease.Release()
	keyBuf, err := c.readColumnarOverflowChainInto(nil, kHead, kTotal, state)
	if err != nil {
		return 0, false, err
	}
	keys, _, ok := storeio.DecodeKeyBlockInto(keyBuf, rows, nil, nil)
	if !ok {
		return 0, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	idx, found := slices.BinarySearchFunc(keys, key, bytes.Compare)
	return idx, found, nil
}

func (c *Table) streamWideColumnarLeafChunks(
	lease *storeio.PageLease,
	view *storeio.ColumnarPrimaryLeafView,
	cols []int,
	dst *columnbatch.Batch,
	keys *ColumnarKeys,
	state *fileStoreState,
	fn func(*columnbatch.Batch) error,
) error {
	total := view.Len()
	hasStripeOv := view.HasStripeOverflow()
	sHead := view.StripeOverflowHead()
	sTotal := view.StripeTotalBytes()
	var inlineStripeCopy []byte
	if !hasStripeOv {
		inlineStripeCopy = view.InlineStripe()
	}
	hasKeysOv := view.HasKeysOverflow()
	kHead := view.KeyOverflowHead()
	kTotal := view.KeyBlockTotalBytes()
	var fullKeys [][]byte
	if keys != nil && !hasKeysOv {
		var ok bool
		fullKeys, keys.arena, ok = view.DecodeKeysInto(keys.Keys, keys.arena)
		if !ok {
			lease.Release()
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	if hasStripeOv || hasKeysOv {
		if !hasStripeOv {
			inlineStripeCopy = bytes.Clone(inlineStripeCopy)
		}
		lease.Release()
	} else {
		defer lease.Release()
	}

	stripe := inlineStripeCopy
	if hasStripeOv {
		var err error
		stripe, err = c.readColumnarOverflowChainInto(nil, sHead, sTotal, state)
		if err != nil {
			return err
		}
	}
	if keys != nil && hasKeysOv {
		keyBuf, err := c.readColumnarOverflowChainInto(nil, kHead, kTotal, state)
		if err != nil {
			return err
		}
		var ok bool
		fullKeys, keys.arena, ok = storeio.DecodeKeyBlockInto(keyBuf, total, keys.Keys, keys.arena)
		if !ok {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	for start := 0; start < total; start += columnbatch.MaxBatchRows {
		chunkRows := min(columnbatch.MaxBatchRows, total-start)
		if err := columnbatch.DecodeWideStripeChunkInto(dst, stripe, start, chunkRows, cols); err != nil {
			return err
		}
		if keys != nil {
			keys.Keys = fullKeys[start : start+chunkRows]
		}
		if err := fn(dst); err != nil {
			return err
		}
	}
	return nil
}

func (c *Table) stageWideCompactionLeaf(
	view *storeio.ColumnarPrimaryLeafView,
	page []byte,
	firstKey, lastKey []byte,
	colBuilder *storeio.ColumnarPrimaryGraphStreamBuilder,
	sink storeio.PrimaryGraphBuildSink,
	state *fileStoreState,
) error {
	if !view.HasStripeOverflow() && !view.HasKeysOverflow() {
		return colBuilder.StageRawLeaf(page, firstKey, lastKey, uint64(view.Len()))
	}
	return fmt.Errorf("%w: online compaction of overflowed wide columnar leaf requires re-seal", errors.New("vibedb: wide columnar compaction unsupported"))
}
