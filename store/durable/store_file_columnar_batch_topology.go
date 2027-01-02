package durable

import (
	"bytes"
	"errors"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

func (c *Table) buildColumnarPrimaryBatchLeaf(
	baseGen uint64,
	leaf *primaryBatchLeaf,
	leafLease *storeio.PageLease,
) ([]byte, error) {
	leaf.tailAppendOnly = false
	leaf.stableSlots = false

	scratch := columnarMerges.Get()
	defer columnarMerges.Put(scratch)
	existingBatch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(existingBatch)
	// A single increasing key can reuse the admitted compressed prefix.
	// A full leaf falls through to the normal split-key selection path.
	if leaf.mutationEnd-leaf.mutationAt == 1 && !c.batchPrimaryMutations[leaf.mutationAt].remove {
		handled, err := c.appendColumnarBatchTail(baseGen, leaf, leafLease, existingBatch, &scratch.builder)
		if handled || err != nil {
			return nil, err
		}
	}
	if err := c.decodeColumnarBatchSource(leafLease, leaf.resident.Bucket, scratch, existingBatch); err != nil {
		return nil, err
	}
	existingKeys := scratch.existing

	cols := c.options.ColumnarCols
	needed := min(storeio.ColumnarPrimaryLeafMaxRows, len(existingKeys)+(leaf.mutationEnd-leaf.mutationAt))
	var textBuf []byte
	applied := 0
	ei := 0
	mi := leaf.mutationAt
	var mergedKeys [][]byte
	mergedBatch := existingBatch
	// Mutations are sorted. When the first key follows the entire leaf,
	// append directly to private decoder storage. Keep dictionary and
	// variable-width columns on the normalizing merge path.
	if len(existingKeys) > 0 && mi < leaf.mutationEnd &&
		bytes.Compare(existingKeys[len(existingKeys)-1], c.batchPrimaryMutations[mi].key) < 0 &&
		canExtendColumnarBatch(existingBatch, cols, len(existingKeys)) {
		ei = len(existingKeys)
		mergedKeys = slices.Grow(existingKeys, needed-ei)
		// release must clear borrowed mutation keys even on an early split.
		scratch.existing = mergedKeys[:needed]
	} else {
		mergedBatch = columnbatch.GetBatch()
		defer columnbatch.PutBatch(mergedBatch)
		mergedBatch.ResetSchema(cols...)
		if cap(scratch.merged) < needed {
			scratch.merged = make([][]byte, min(storeio.ColumnarPrimaryLeafMaxRows, max(needed, 2*cap(scratch.merged))))
		}
		scratch.merged = scratch.merged[:needed]
		mergedKeys = scratch.merged[:0]
	}
	for ei < len(existingKeys) || mi < leaf.mutationEnd {
		// Split before appending beyond the typed batch. A trailing
		// delete that consumes no output row can still finish in place.
		if len(mergedKeys) == storeio.ColumnarPrimaryLeafMaxRows {
			nextIsDelete := mi < leaf.mutationEnd && c.batchPrimaryMutations[mi].remove &&
				(ei == len(existingKeys) || bytes.Compare(c.batchPrimaryMutations[mi].key, existingKeys[ei]) <= 0)
			if !nextIsDelete {
				c.primaryLeafSplitRequired.Add(1)
				return bytes.Clone(mergedKeys[len(mergedKeys)/2]), errBatchLeafFull
			}
		}
		cmp := 1
		if mi >= leaf.mutationEnd {
			cmp = -1
		} else if ei < len(existingKeys) {
			cmp = bytes.Compare(existingKeys[ei], c.batchPrimaryMutations[mi].key)
		}
		if cmp < 0 {
			mergedKeys = append(mergedKeys, existingKeys[ei])
			if err := mergedBatch.AppendRowForEncoding(existingBatch, ei); err != nil {
				return nil, err
			}
			ei++
			continue
		}
		mut := &c.batchPrimaryMutations[mi]
		if cmp == 0 {
			mut.found = true
			applied++
			ei++
		} else {
			mut.found = false
			if !mut.remove {
				applied++
			}
		}
		if !mut.remove {
			mergedKeys = append(mergedKeys, mut.key)
			var encErr error
			textBuf, encErr = appendJSONDocumentToColumnarBatch(mergedBatch, cols, mut.value, textBuf)
			if encErr != nil {
				return nil, encErr
			}
		}
		mi++
	}

	leaf.initialLen = len(existingKeys)
	leaf.applied = applied
	if applied == 0 {
		leaf.skip = true
		return nil, nil
	}
	leaf.docDelta = len(mergedKeys) - len(existingKeys)
	leaf.finalLen = len(mergedKeys)
	leaf.frameGen = baseGen + 1
	image, err := storeio.EncodeBestColumnarPrimaryLeaf(
		c.primaryLeafScratch,
		storeio.CommonPrimaryLeafHeader{
			StoreID: c.storeID, Generation: leaf.frameGen, Bucket: leaf.resident.Bucket,
		},
		mergedKeys, mergedBatch, &scratch.builder,
	)
	if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
		if len(mergedKeys) < 2 {
			return nil, ErrDocumentTooLarge
		}
		c.primaryLeafSplitRequired.Add(1)
		return append([]byte(nil), mergedKeys[len(mergedKeys)/2]...), errors.Join(
			ErrPrimaryLeafSplitRequired, err,
		)
	}
	if err != nil {
		return nil, err
	}
	leaf.imageOffset = len(c.batchPrimaryLeafArena)
	c.batchPrimaryLeafArena = append(c.batchPrimaryLeafArena, image...)
	leaf.imageLength = len(c.batchPrimaryLeafArena) - leaf.imageOffset
	return nil, nil
}

func (c *Table) appendColumnarBatchTail(
	baseGen uint64, leaf *primaryBatchLeaf, lease *storeio.PageLease,
	batch *columnbatch.Batch, builder *storeio.ColumnarPrimaryLeafBuilder,
) (bool, error) {
	// Variable-width encodings need normalization. Decline before decoding
	// so they pay for only the ordinary merge.
	for _, spec := range c.options.ColumnarCols {
		switch spec.Type {
		case columnbatch.TypeBool, columnbatch.TypeFloat64, columnbatch.TypeInt64, columnbatch.TypeDecimal:
		default:
			return false, nil
		}
	}
	bucket := leaf.resident.Bucket
	if storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafColumnar {
		return false, nil
	}
	view, ok := storeio.AdmittedCachedColumnarPrimaryLeaf(lease.Header(), lease.Payload(), c.storeID, bucket)
	if !ok {
		return false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	n := view.Len()
	if view.IsWide() || n == 0 || n >= storeio.ColumnarPrimaryLeafMaxRows {
		return false, nil
	}
	mut := &c.batchPrimaryMutations[leaf.mutationAt]
	var buf [storeio.CommonPrimaryLeafMaxKeyBytes]byte
	last, ok := view.AppendKey(buf[:0], n-1)
	if !ok {
		return false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	if bytes.Compare(mut.key, last) <= 0 {
		return false, nil
	}
	if err := view.DecodeInto(batch); err != nil {
		return false, err
	}
	cols := c.options.ColumnarCols
	if !canExtendColumnarBatch(batch, cols, n) {
		return false, nil
	}
	if _, err := appendJSONDocumentToColumnarBatch(batch, cols, mut.value, nil); err != nil {
		return false, err
	}
	image, err := view.EncodeAppended(c.primaryLeafScratch, storeio.CommonPrimaryLeafHeader{StoreID: c.storeID, Generation: baseGen + 1, Bucket: bucket}, mut.key, batch, builder)
	if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	mut.found = false
	leaf.initialLen, leaf.finalLen = n, n+1
	leaf.applied, leaf.docDelta = 1, 1
	leaf.frameGen = baseGen + 1
	leaf.imageOffset = len(c.batchPrimaryLeafArena)
	c.batchPrimaryLeafArena = append(c.batchPrimaryLeafArena, image...)
	leaf.imageLength = len(image)
	return true, nil
}

func (c *Table) fitColumnarStructuralLeaf(
	generation uint64,
	bucket storeio.BucketID,
	rows []storeio.CommonPrimaryLeafRecord,
) (int, error) {
	if len(rows) > storeio.ColumnarPrimaryLeafMaxRows {
		return 0, errors.Join(ErrPrimaryLeafSplitRequired, storeio.ErrCommonPrimaryLeafFull)
	}
	cols := c.options.ColumnarCols
	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	batch.ResetSchema(cols...)
	var keysStack [64][]byte
	var keys [][]byte
	if len(rows) <= len(keysStack) {
		keys = keysStack[:len(rows)]
	} else {
		keys = make([][]byte, len(rows))
	}
	var textBuf []byte
	for i := range rows {
		keys[i] = rows[i].Key
		var err error
		textBuf, err = appendJSONDocumentToColumnarBatch(batch, cols, rows[i].Value.Inline, textBuf)
		if err != nil {
			return 0, err
		}
	}
	var builder storeio.ColumnarPrimaryLeafBuilder
	image, err := storeio.EncodeBestColumnarPrimaryLeaf(
		c.primaryLeafScratch,
		storeio.CommonPrimaryLeafHeader{
			StoreID: c.storeID, Generation: generation, Bucket: bucket,
		},
		keys, batch, &builder,
	)
	if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
		return 0, errors.Join(ErrPrimaryLeafSplitRequired, storeio.ErrCommonPrimaryLeafFull)
	}
	if err != nil {
		return 0, err
	}
	return len(image), nil
}

func (c *Table) planColumnarPrimaryBatchTopologyCuts(
	split *columnarSplitRows, baseRows, prospective []storeio.CommonPrimaryLeafRecord,
) ([][]byte, [][]byte, error) {
	unionKeys := make([][]byte, 0, len(baseRows)+len(prospective))
	bi, pi := 0, 0
	for bi < len(baseRows) || pi < len(prospective) {
		if pi >= len(prospective) {
			unionKeys = append(unionKeys, baseRows[bi].Key)
			bi++
			continue
		}
		if bi >= len(baseRows) {
			unionKeys = append(unionKeys, prospective[pi].Key)
			pi++
			continue
		}
		cmp := bytes.Compare(baseRows[bi].Key, prospective[pi].Key)
		switch {
		case cmp < 0:
			unionKeys = append(unionKeys, baseRows[bi].Key)
			bi++
		case cmp == 0:
			unionKeys = append(unionKeys, baseRows[bi].Key)
			bi++
			pi++
		default:
			unionKeys = append(unionKeys, prospective[pi].Key)
			pi++
		}
	}
	if len(prospective) < 2 {
		return nil, unionKeys, nil
	}

	fits := func(chunk []storeio.CommonPrimaryLeafRecord) (bool, error) {
		_, err := split.fit(c, chunk, 1, 0)
		if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return true, nil
	}

	var cuts [][]byte
	// size is about how many bytes chunk takes, or 0. A chunk that is clearly
	// too large is split without encoding it.
	var partition func(chunk []storeio.CommonPrimaryLeafRecord, size int) error
	partition = func(chunk []storeio.CommonPrimaryLeafRecord, size int) error {
		if size <= storeio.ColumnarPrimaryLeafMaxPayload*5/4 {
			ok, err := fits(chunk)
			if ok || err != nil {
				return err
			}
			size = split.scratch.builder.Size()
		}
		if len(chunk) < 2 {
			return ErrDocumentTooLarge
		}
		mid := len(chunk) / 2
		if err := partition(chunk[:mid], size/2); err != nil {
			return err
		}
		cuts = append(cuts, chunk[mid].Key)
		return partition(chunk[mid:], size/2)
	}

	mid := len(prospective) / 2
	if err := partition(prospective[:mid], 0); err != nil {
		if errors.Is(err, ErrDocumentTooLarge) {
			return nil, unionKeys, nil
		}
		return nil, nil, err
	}
	cuts = append(cuts, prospective[mid].Key)
	if err := partition(prospective[mid:], 0); err != nil {
		if errors.Is(err, ErrDocumentTooLarge) {
			return nil, unionKeys, nil
		}
		return nil, nil, err
	}
	return cuts, unionKeys, nil
}

func appendColumnarPrefixUpperBound(dst, prefix []byte) ([]byte, bool) {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] != 0xff {
			dst = append(dst, prefix[:i+1]...)
			dst[len(dst)-1]++
			return dst, true
		}
	}
	return nil, false
}

var errColumnarGraphRangeStop = errors.New("columnar range stop")

type columnarGraphRangeState struct {
	table       *Table
	state       *fileStoreState
	scratch     []byte
	batch       *columnbatch.Batch
	wideScratch *columnbatch.CompressedOpScratch
	keys        [][]byte
	keyArena    []byte
	ordinalKeys ColumnarKeys
}

func (g *columnarGraphRangeState) visitWideLeaf(
	view *storeio.ColumnarPrimaryLeafView,
	lease *storeio.PageLease,
	hasLease bool,
	effLower, effUpper, prefix []byte,
	fn func(key, value []byte) error,
) error {
	totalRows := view.Len()
	hasStripeOv := view.HasStripeOverflow()
	stripeOvHead := view.StripeOverflowHead()
	stripeTotalBytes := view.StripeTotalBytes()
	base, ordinal := view.OrdinalBase()
	hasKeysOv := view.HasKeysOverflow()
	keyOvHead := view.KeyOverflowHead()
	keyTotalBytes := view.KeyBlockTotalBytes()

	if !ordinal && !hasKeysOv {
		var kOK bool
		g.keys, g.keyArena, kOK = view.DecodeKeysInto(g.keys[:0], g.keyArena[:0])
		if !kOK {
			if hasLease {
				lease.Release()
			}
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	var stripe []byte
	if !hasStripeOv {
		stripe = view.InlineStripe()
	}
	if hasLease && (hasStripeOv || hasKeysOv) {
		if !hasStripeOv {
			inlineStripeBuf := columnarInlineStripePool.Get(len(stripe))
			defer columnarInlineStripePool.Put(inlineStripeBuf)
			stripe = append((*inlineStripeBuf)[:0], stripe...)
			*inlineStripeBuf = stripe
		}
		// Release the primary leaf lease before reading overflow pages
		// to avoid self-contention (ErrPageCachePinned) on small caches.
		lease.Release()
	} else if hasLease {
		defer lease.Release()
	}
	if hasStripeOv {
		stripeOv, sErr := g.table.readColumnarOverflowStripe(stripeOvHead, stripeTotalBytes, g.state)
		if sErr != nil {
			return sErr
		}
		defer stripeOv.release()
		stripe = stripeOv.data
	}
	if g.wideScratch == nil {
		g.wideScratch = columnarWidePointScratch.Get()
	}
	if ordinal {
		start, end, done := ordinalRange(base, totalRows, effLower, effUpper, false)
		for off := start; off < end; off += columnbatch.MaxBatchRows {
			n := min(columnbatch.MaxBatchRows, end-off)
			if err := columnbatch.DecodeWideStripeChunkWithScratchInto(g.batch, stripe, off, n, nil, g.wideScratch); err != nil {
				return err
			}
			g.ordinalKeys.fillOrdinals(base+uint64(off), n)
			var err error
			g.scratch, err = emitColumnarBatchRows(g.ordinalKeys.Keys, 0, g.batch, 0, n, effUpper, prefix, g.scratch, errColumnarGraphRangeStop, fn)
			if err != nil {
				return err
			}
		}
		if done {
			return errColumnarGraphRangeStop
		}
		return nil
	}
	if hasKeysOv {
		keyOv, kErr := g.table.readColumnarOverflowKeys(keyOvHead, keyTotalBytes, totalRows, g.state)
		if kErr != nil {
			return kErr
		}
		defer keyOv.release()
		var kOK bool
		g.keys, g.keyArena, kOK = columnbatch.DecodeKeyBlockInto(keyOv.data, totalRows, g.keys[:0], g.keyArena[:0])
		if !kOK {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	start := lowerBoundColumnarKeys(g.keys, effLower)
	if start >= len(g.keys) {
		return nil
	}
	if len(effUpper) != 0 && bytes.Compare(g.keys[start], effUpper) >= 0 {
		return errColumnarGraphRangeStop
	}
	for off := start; off < totalRows; off += columnbatch.MaxBatchRows {
		chunkRows := min(columnbatch.MaxBatchRows, totalRows-off)
		if err := columnbatch.DecodeWideStripeChunkWithScratchInto(g.batch, stripe, off, chunkRows, nil, g.wideScratch); err != nil {
			return err
		}
		var eErr error
		g.scratch, eErr = emitColumnarBatchRows(g.keys, off, g.batch, 0, chunkRows, effUpper, prefix, g.scratch, errColumnarGraphRangeStop, fn)
		if eErr != nil {
			return eErr
		}
	}
	return nil
}

func (g *columnarGraphRangeState) visitLeaf(
	view *storeio.ColumnarPrimaryLeafView,
	lease *storeio.PageLease,
	hasLease bool,
	effLower, effUpper, prefix []byte,
	fn func(key, value []byte) error,
) error {
	if view.IsWide() {
		return g.visitWideLeaf(view, lease, hasLease, effLower, effUpper, prefix, fn)
	}
	if hasLease {
		defer lease.Release()
	}
	var kOK bool
	g.keys, g.keyArena, kOK = view.DecodeKeysInto(g.keys[:0], g.keyArena[:0])
	if !kOK {
		return storeio.ErrCommonPrimaryLeafCorrupt
	}
	start := lowerBoundColumnarKeys(g.keys, effLower)
	if start >= len(g.keys) {
		return nil
	}
	if len(effUpper) != 0 && bytes.Compare(g.keys[start], effUpper) >= 0 {
		return errColumnarGraphRangeStop
	}
	if err := view.DecodeInto(g.batch); err != nil {
		return err
	}
	var eErr error
	g.scratch, eErr = emitColumnarBatchRows(g.keys, 0, g.batch, start, len(g.keys)-start, effUpper, prefix, g.scratch, errColumnarGraphRangeStop, fn)
	return eErr
}

func (c *Table) rangeColumnarPrimaryGraphBuffer(
	state *fileStoreState,
	generation uint64,
	lower, upper, prefix, scratch []byte,
	fn func(key, value []byte) error,
) ([]byte, error) {
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) || fn == nil {
		return scratch, nil
	}
	if generation == 0 {
		generation = state.root.Generation
	}
	effLower := lower
	effUpper := upper
	if len(prefix) != 0 {
		if len(effLower) == 0 || bytes.Compare(prefix, effLower) > 0 {
			effLower = prefix
		}
		var pUpperBuf [64]byte
		if pUpper, ok := appendColumnarPrefixUpperBound(pUpperBuf[:0], prefix); ok {
			if len(effUpper) == 0 || bytes.Compare(pUpper, effUpper) < 0 {
				effUpper = pUpper
			}
		}
	}
	if len(effLower) != 0 && len(effUpper) != 0 && bytes.Compare(effLower, effUpper) >= 0 {
		return scratch, nil
	}

	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	g := columnarGraphRangeState{
		table:   c,
		state:   state,
		scratch: scratch,
		batch:   batch,
	}
	defer func() {
		if g.wideScratch != nil {
			columnarWidePointScratch.Put(g.wideScratch)
		}
	}()

	catBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                c.storeID,
		SelectedRootGeneration: state.root.PrimaryRoot.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}

	if router := c.primaryRouter.Load(); router != nil && router.Generation() == generation && router.Len() > 0 {
		return g.scratch, g.scanRouter(router, generation, catBounds, effLower, effUpper, prefix, fn)
	}

	err := c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
		view, lease, empty, err := c.openColumnarRangeRef(
			route.Ref, route.Bucket, nil, storeio.ResidentPrimaryRoute{}, false,
		)
		if err != nil || empty {
			return err
		}
		return g.visitLeaf(&view, &lease, true, effLower, effUpper, prefix, fn)
	})
	if errors.Is(err, errColumnarGraphRangeStop) {
		return g.scratch, nil
	}
	return g.scratch, err
}

func (g *columnarGraphRangeState) scanRouter(
	router *storeio.ResidentPrimaryRouter,
	generation uint64,
	catBounds storeio.GlobalTabletCatalogBounds,
	effLower, effUpper, prefix []byte,
	fn func(key, value []byte) error,
) error {
	n := router.Len()
	startRank := 0
	if len(effLower) != 0 {
		startRoute, ok := router.Route(effLower)
		if !ok {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		startRank = startRoute.Rank()
	}
	for rank := startRank; rank < n; rank++ {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		var (
			floor         []byte
			floorOK       bool
			floorResolved bool
		)
		if len(effUpper) != 0 {
			_, floor, floorOK = router.ResolveBucketFloor(route.Bucket)
			floorResolved = true
			if floorOK && len(floor) > 0 && bytes.Compare(floor, effUpper) >= 0 {
				break
			}
		}
		var (
			view  storeio.ColumnarPrimaryLeafView
			lease storeio.PageLease
			empty bool
			err   error
		)
		if route.Ref.Generation <= generation {
			view, lease, empty, err = g.table.openColumnarRangeRef(
				route.Ref, route.Bucket, router, route, true,
			)
		} else {
			if !floorResolved {
				_, floor, floorOK = router.ResolveBucketFloor(route.Bucket)
			}
			if !floorOK {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			rootedRoute, rErr := g.table.routeKeyInPrimaryRoot(g.state.root.PrimaryRoot, catBounds, floor)
			if rErr != nil {
				return rErr
			}
			view, lease, empty, err = g.table.openColumnarRangeRef(
				rootedRoute.Ref, rootedRoute.Bucket, nil, storeio.ResidentPrimaryRoute{}, false,
			)
		}
		if err != nil {
			return err
		}
		if empty {
			continue
		}
		visitErr := g.visitLeaf(&view, &lease, true, effLower, effUpper, prefix, fn)
		if errors.Is(visitErr, errColumnarGraphRangeStop) {
			return nil
		}
		if visitErr != nil {
			return visitErr
		}
	}
	return nil
}

func canExtendColumnarBatch(b *columnbatch.Batch, cols []columnbatch.ColSpec, rows int) bool {
	if b.Rows != rows || b.HasSel || len(b.Cols) != len(cols) {
		return false
	}
	for i, spec := range cols {
		col := &b.Cols[i]
		if col.Rows != rows || col.Type != spec.Type {
			return false
		}
		switch spec.Type {
		case columnbatch.TypeBool, columnbatch.TypeFloat64, columnbatch.TypeInt64:
		case columnbatch.TypeDecimal:
			if col.Scale != spec.Scale {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func lowerBoundColumnarKeys(keys [][]byte, lower []byte) int {
	if len(lower) == 0 {
		return 0
	}
	lo, hi := 0, len(keys)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if bytes.Compare(keys[mid], lower) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func emitColumnarBatchRows(
	keys [][]byte,
	keyBase int,
	batch *columnbatch.Batch,
	rowStart, rowCount int,
	effUpper, prefix, scratch []byte,
	stopErr error,
	fn func(key, value []byte) error,
) ([]byte, error) {
	for i := 0; i < rowCount; i++ {
		rowIdx := rowStart + i
		k := keys[keyBase+rowIdx]
		if len(effUpper) != 0 && bytes.Compare(k, effUpper) >= 0 {
			return scratch, stopErr
		}
		if len(prefix) != 0 && !bytes.HasPrefix(k, prefix) {
			return scratch, stopErr
		}
		scratch = appendColumnarBatchRowJSON(scratch[:0], batch, rowIdx)
		if err := fn(k, scratch); err != nil {
			return scratch, err
		}
	}
	return scratch, nil
}
