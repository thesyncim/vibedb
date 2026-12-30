package durable

import (
	"bytes"
	"fmt"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

// BatchProbeScratch holds reusable caller-owned state for sorted-leaf batched
// primary-key probes against a pinned Snapshot. Reusing one instance across
// queries makes warm batches allocation-free.
type BatchProbeScratch struct {
	point     storeio.CompactPointScratch
	lease     storeio.PageLease
	stripe    storeio.CompactPrimaryStripeView
	route     storeio.ResidentPrimaryRoute
	lower     []byte
	upper     []byte
	hasUp     bool
	pinned    bool
	isCol     bool
	batchText []byte

	// Rows of one leaf that a run of keys found, and the keys that found them.
	project storeio.MaskProjectScratch
	ranks   []int
	keyOf   []int

	// Cached columnar leaf view and overflow blocks held while the leaf stays pinned.
	hasLease          bool
	colView           storeio.ColumnarPrimaryLeafView
	colEmpty          bool
	colRows           int
	colHasKeysOv      bool
	colHasStripeOv    bool
	colFirstKey       []byte
	colLastKey        []byte
	colKHead          storeio.PageRef
	colKTotal         uint32
	colSHead          storeio.PageRef
	colSTotal         uint32
	colInlineStripe   []byte
	colInlineBuf      *[]byte
	colKeyOv          columnarOverflowBuf
	colKeyOvLoaded    bool
	colStripeOv       columnarOverflowBuf
	colStripeOvLoaded bool
	colWideScratch    columnbatch.CompressedOpScratch
}

func (sc *BatchProbeScratch) releaseLease() {
	if sc == nil {
		return
	}
	if sc.colKeyOvLoaded {
		sc.colKeyOv.release()
		sc.colKeyOv = columnarOverflowBuf{}
		sc.colKeyOvLoaded = false
	}
	if sc.colStripeOvLoaded {
		sc.colStripeOv.release()
		sc.colStripeOv = columnarOverflowBuf{}
		sc.colStripeOvLoaded = false
	}
	if sc.colInlineBuf != nil {
		columnarInlineStripePool.Put(sc.colInlineBuf)
		sc.colInlineBuf = nil
	}
	sc.colInlineStripe = nil
	if sc.hasLease {
		sc.lease.Release()
		sc.lease = storeio.PageLease{}
		sc.hasLease = false
	}
	if sc.pinned {
		sc.stripe = storeio.CompactPrimaryStripeView{}
		sc.colView = storeio.ColumnarPrimaryLeafView{}
		sc.colEmpty = false
		sc.colRows = 0
		sc.colHasKeysOv = false
		sc.colHasStripeOv = false
		sc.colFirstKey = sc.colFirstKey[:0]
		sc.colLastKey = sc.colLastKey[:0]
		sc.colKHead = storeio.PageRef{}
		sc.colKTotal = 0
		sc.colSHead = storeio.PageRef{}
		sc.colSTotal = 0
		sc.route = storeio.ResidentPrimaryRoute{}
		sc.pinned = false
		sc.isCol = false
		sc.hasUp = false
	}
}

// BatchProbeSession keeps one pinned leaf PageLease and CompactPrimaryStripeView
// hot across consecutive primary-key probes landing in the same leaf range,
// eliminating redundant router walks, AcquireLeaf/Release calls, and stripe
// validations. Callers MUST call End (typically via defer).
type BatchProbeSession struct {
	snap       *Snapshot
	sc         *BatchProbeScratch
	router     *storeio.ResidentPrimaryRouter
	storeID    [16]byte
	generation uint64
	bounds     storeio.CommonPrimaryLeafBounds
	canRoute   bool

	// Lightweight reuse diagnostics for tests and benchmarks.
	LeafAcquires int
	LeafHits     int
}

// BeginBatchProbe starts a sorted-leaf pinned batch probe session over s.
// Callers MUST invoke End on the returned session to release any pinned lease.
func (s *Snapshot) BeginBatchProbe(sc *BatchProbeScratch) BatchProbeSession {
	if s == nil || s.collection == nil || s.state == nil || sc == nil {
		return BatchProbeSession{snap: s, sc: sc}
	}
	sc.releaseLease()
	gen := s.state.root.Generation
	router := s.collection.primaryRouter.Load()
	canRoute := s.state.root.PrimaryRoot != (storeio.PageRef{}) &&
		router != nil && router.Generation() == gen
	if s.live != nil {
		// A live snapshot finds the leaves of its cut wherever they moved.
		router, canRoute = s.live.router, true
	}
	return BatchProbeSession{
		snap:       s,
		sc:         sc,
		router:     router,
		storeID:    s.state.root.StoreID,
		generation: gen,
		bounds:     s.leafBounds(),
		canRoute:   canRoute,
	}
}

// End releases any pinned leaf lease while retaining scratch capacities for reuse.
func (bs *BatchProbeSession) End() {
	if bs != nil && bs.sc != nil {
		bs.sc.releaseLease()
	}
	if bs != nil {
		bs.canRoute = false
		bs.router = nil
	}
}

// ensureLeaf routes and pins the leaf containing key, reusing the currently
// pinned leaf whenever key falls inside [sc.lower, sc.upper). Returns
// routed=false when the caller must fall back to the rooted page-walk oracle.
func (bs *BatchProbeSession) ensureLeaf(key []byte) (routed bool, err error) {
	if bs == nil || bs.snap == nil || bs.sc == nil || !bs.canRoute {
		return false, nil
	}
	live := bs.snap.live
	if live == nil && bs.router.Generation() != bs.generation {
		bs.sc.releaseLease()
		bs.canRoute = false
		return false, nil
	}
	sc := bs.sc
	if sc.pinned &&
		bytes.Compare(key, sc.lower) >= 0 &&
		(!sc.hasUp || bytes.Compare(key, sc.upper) < 0) {
		bs.LeafHits++
		return true, nil
	}
	route, ok := bs.router.Route(key)
	if !ok {
		sc.releaseLease()
		return false, fmt.Errorf("%w: resident primary route", storeio.ErrSegmentedTabletRouterCorrupt)
	}
	if live == nil && (bs.router.Generation() != bs.generation || route.Ref.Generation > bs.generation) {
		sc.releaseLease()
		bs.canRoute = false
		return false, nil
	}
	// If the router unexpectedly resolved to the exact same leaf ref, just
	// expand our lower witness without re-pinning.
	if live == nil && sc.pinned && sc.route.Ref == route.Ref && sc.route.Bucket == route.Bucket {
		sc.lower = append(sc.lower[:0], key...)
		bs.LeafHits++
		return true, nil
	}
	sc.releaseLease()
	var lease storeio.PageLease
	if live != nil {
		lease, err = live.acquireLeaf(route)
	} else {
		lease, err = bs.router.AcquireLeaf(bs.snap.collection.cache, route)
	}
	if err != nil {
		return false, err
	}
	bs.LeafAcquires++
	sc.lease = lease
	sc.hasLease = true
	sc.route = route
	sc.pinned = true
	sc.lower = append(sc.lower[:0], key...)
	if upper, hasUp := bs.router.UpperFence(route); hasUp {
		sc.upper = append(sc.upper[:0], upper...)
		sc.hasUp = true
	} else {
		sc.upper = sc.upper[:0]
		sc.hasUp = false
	}
	if storeio.PrimaryLeafClassPayload(lease.Payload()) == storeio.CommonPrimaryLeafColumnar {
		cv, empty, admitErr := admitColumnarPrimaryLeaf(lease.Header(), lease.Payload(), bs.storeID, route.Bucket)
		if admitErr != nil {
			sc.releaseLease()
			return false, admitErr
		}
		sc.isCol = true
		sc.colView = cv
		sc.colEmpty = empty
		sc.colRows = cv.Len()
		sc.colHasKeysOv = cv.HasKeysOverflow()
		sc.colHasStripeOv = cv.HasStripeOverflow()
		sc.colFirstKey = sc.colFirstKey[:0]
		sc.colLastKey = sc.colLastKey[:0]
		sc.colKHead = storeio.PageRef{}
		sc.colKTotal = 0
		sc.colSHead = storeio.PageRef{}
		sc.colSTotal = 0
		if sc.colHasKeysOv {
			sc.colKHead = cv.KeyOverflowHead()
			sc.colKTotal = cv.KeyBlockTotalBytes()
			if fk, ok := cv.FirstKey(); ok {
				sc.colFirstKey = append(sc.colFirstKey[:0], fk...)
			}
			if lk, ok := cv.ExtLastKey(); ok {
				sc.colLastKey = append(sc.colLastKey[:0], lk...)
			}
		}
		if sc.colHasStripeOv {
			sc.colSHead = cv.StripeOverflowHead()
			sc.colSTotal = cv.StripeTotalBytes()
		}
		sc.stripe = storeio.CompactPrimaryStripeView{}
		return true, nil
	}
	stripe, ok := lease.CompactPrimaryStripe(bs.storeID, route.Bucket)
	if !ok {
		sc.releaseLease()
		return false, fmt.Errorf("%w: compact primary leaf", storeio.ErrCommonPrimaryLeafCorrupt)
	}
	sc.isCol = false
	sc.stripe = stripe
	return true, nil
}

func (bs *BatchProbeSession) overlay() *primaryUnifiedOverlay {
	if bs.snap.live != nil {
		return bs.snap.live.overlay
	}
	return bs.snap.collection.overlayAt(bs.generation)
}

// lookupOverlay checks whether key has a pending or historical overlay record
// visible at bs.generation. When overlay.count == 0, it performs zero hashing.
func (bs *BatchProbeSession) lookupOverlay(key []byte) ([]byte, primaryUnifiedOverlayDisposition) {
	overlay := bs.overlay()
	if overlay.count.Load() == 0 {
		return nil, primaryUnifiedOverlayMissing
	}
	hash := storeio.KeyHashBytes(bs.storeID, key)
	val, disp, _ := overlay.lookup(bs.sc.route.Bucket, hash, key, bs.generation)
	return val, disp
}

// ProbeRaw looks up key and appends its canonical JSON document (or opaque
// value) into dst, keeping the current leaf pinned across sorted keys.
func (bs *BatchProbeSession) ProbeRaw(key, dst []byte) ([]byte, bool, error) {
	if bs == nil || bs.snap == nil || bs.snap.collection == nil || bs.snap.state == nil {
		return dst, false, ErrClosed
	}
	if len(key) == 0 || len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return dst, false, nil
	}
	routed, err := bs.ensureLeaf(key)
	if err != nil {
		return dst, false, err
	}
	if !routed {
		return bs.snap.AppendRaw(dst, key)
	}
	if val, disp := bs.lookupOverlay(key); disp == primaryUnifiedOverlayValue {
		return append(dst, val...), true, nil
	} else if disp == primaryUnifiedOverlayDeleted {
		return dst, false, nil
	}
	sc := bs.sc
	if sc.isCol {
		if !sc.hasLease {
			return bs.snap.AppendRaw(dst, key)
		}
		return bs.snap.collection.appendColumnarLeafValue(
			dst, &sc.lease, bs.storeID, sc.route.Bucket, key, nil,
		)
	}
	rank, found := sc.stripe.FindKeyPointScratch(key, &sc.point)
	if !found {
		return dst, false, nil
	}
	if ref, overflow := sc.stripe.OverflowRef(rank); overflow {
		out, _, overflowErr := bs.snap.collection.appendPrimaryOverflowValueWithReserve(
			dst, ref, bs.bounds, nil, nil,
		)
		return out, overflowErr == nil, overflowErr
	}
	out, decoded := sc.stripe.AppendValue(dst, rank)
	if !decoded {
		return dst, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	return out, true, nil
}

// ProbeDocument is ProbeRaw with a binary row appended in its JSON form.
func (bs *BatchProbeSession) ProbeDocument(key, dst []byte) ([]byte, bool, error) {
	out, found, err := bs.ProbeRaw(key, dst)
	if err != nil || !found {
		return out, found, err
	}
	return bs.snap.collection.decodeAppended(out, len(dst), found, err)
}

// ProbeProjected looks up key on the pinned compact primary leaf and decodes
// ONLY projKeys directly from its column streams without rendering
// untouched columns to JSON.
//
// A field that the row does not have is PointFieldMissing. When projected=false, the key requires the full ProbeRaw / AppendRaw fallback
// (overlay value, overflow row, columnar leaf, multi-shape/union leaf, escaped
// string, or router generation transition). Text/Raw slices in returned values
// borrow from BatchProbeScratch until the next ProbeProjected call.
func (bs *BatchProbeSession) ProbeProjected(
	key []byte,
	projKeys []string,
	dst []PointFieldValue,
) (found, projected bool, err error) {
	if bs == nil || bs.snap == nil || bs.snap.collection == nil || bs.snap.state == nil {
		return false, false, ErrClosed
	}
	if len(key) == 0 || len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return false, true, nil
	}
	routed, err := bs.ensureLeaf(key)
	if err != nil {
		return false, false, err
	}
	if !routed {
		return false, false, nil
	}
	if _, disp := bs.lookupOverlay(key); disp == primaryUnifiedOverlayDeleted {
		return false, true, nil
	} else if disp == primaryUnifiedOverlayValue {
		return false, false, nil
	}
	sc := bs.sc
	if sc.isCol {
		return false, false, nil
	}
	rank, keyFound := sc.stripe.FindKeyPointScratch(key, &sc.point)
	if !keyFound {
		return false, true, nil
	}
	if _, overflow := sc.stripe.OverflowRef(rank); overflow {
		return false, false, nil
	}
	if len(projKeys) == 0 {
		return true, true, nil
	}
	hdr := sc.lease.Header()
	leafKey := storeio.CompactPointLeafKey{
		StoreID:    hdr.StoreID,
		Generation: hdr.Generation,
		LogicalID:  hdr.LogicalID,
		Bucket:     sc.route.Bucket,
		Offset:     sc.route.Ref.Offset,
		PageSize:   hdr.PageSize,
		PayloadLen: hdr.PayloadLength,
	}
	_, _, ok := sc.stripe.ProjectPointFieldsWithPage(rank, leafKey, "", projKeys, dst, &sc.point)
	if !ok {
		return false, false, nil
	}
	return true, true, nil
}

// ProbeColumnarInto looks up key in a pinned columnar ("VCSB") leaf, decoding
// only cols into dst. Repeated keys landing in the same leaf reuse the pinned
// lease, admitted leaf view, and any overflow key/stripe chains.
func (bs *BatchProbeSession) ProbeColumnarInto(
	key []byte,
	cols []int,
	dst *columnbatch.Batch,
) (found bool, err error) {
	if bs == nil || bs.snap == nil || bs.snap.collection == nil || bs.snap.state == nil {
		return false, ErrClosed
	}
	if dst == nil {
		return false, columnbatch.ErrInvalidBatch
	}
	if len(key) == 0 || len(key) > bs.snap.collection.options.MaxKeyBytes {
		return false, nil
	}
	if bs.overlay().hasPending() {
		return bs.snap.GetColumnarInto(key, cols, dst)
	}
	routed, err := bs.ensureLeaf(key)
	if err != nil {
		return false, err
	}
	if !routed {
		return bs.snap.GetColumnarInto(key, cols, dst)
	}
	sc := bs.sc
	if !sc.isCol {
		if sc.stripe.Len() == 0 {
			return false, nil
		}
		return false, ErrColumnarLeafMismatch
	}
	if sc.colEmpty {
		return false, nil
	}
	rows := sc.colRows
	hasKeysOv := sc.colHasKeysOv
	hasStripeOv := sc.colHasStripeOv
	var rowIdx int
	if !hasKeysOv {
		rowIdx, found = sc.colView.FindKey(key)
		if !found {
			return false, nil
		}
	} else {
		if len(sc.colFirstKey) > 0 && bytes.Compare(key, sc.colFirstKey) < 0 {
			return false, nil
		}
		if len(sc.colLastKey) > 0 && bytes.Compare(key, sc.colLastKey) > 0 {
			return false, nil
		}
		// Release the leaf PageLease BEFORE calling readColumnarOverflowBuf so
		// we never hold a pinned page frame across overflow page acquisitions.
		if sc.hasLease {
			if !hasStripeOv {
				src := sc.colView.InlineStripe()
				buf := columnarInlineStripePool.Get(len(src))
				copied := append((*buf)[:0], src...)
				*buf = copied
				sc.colInlineBuf = buf
				sc.colInlineStripe = copied
			}
			sc.lease.Release()
			sc.lease = storeio.PageLease{}
			sc.hasLease = false
			sc.colView = storeio.ColumnarPrimaryLeafView{}
		}
		if !sc.colKeyOvLoaded {
			ov, ovErr := bs.snap.collection.readColumnarOverflowBuf(sc.colKHead, sc.colKTotal, bs.snap.state)
			if ovErr != nil {
				return false, ovErr
			}
			sc.colKeyOv = ov
			sc.colKeyOvLoaded = true
		}
		var ok bool
		rowIdx, found, ok = storeio.FindKeyInKeyBlock(sc.colKeyOv.data, rows, key)
		if !ok {
			return false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if !found {
			return false, nil
		}
	}
	if len(cols) == 0 && cols != nil {
		dst.Reset()
		dst.Rows = 1
		return true, nil
	}
	if !hasStripeOv && !hasKeysOv && rows <= columnbatch.MaxBatchRows {
		if err := sc.colView.DecodeRowProjectedInto(dst, rowIdx, cols); err != nil {
			return false, err
		}
		return true, nil
	}
	var stripe []byte
	if hasStripeOv {
		if sc.hasLease {
			sc.lease.Release()
			sc.lease = storeio.PageLease{}
			sc.hasLease = false
			sc.colView = storeio.ColumnarPrimaryLeafView{}
		}
		if !sc.colStripeOvLoaded {
			ov, ovErr := bs.snap.collection.readColumnarOverflowBuf(sc.colSHead, sc.colSTotal, bs.snap.state)
			if ovErr != nil {
				return false, ovErr
			}
			sc.colStripeOv = ov
			sc.colStripeOvLoaded = true
		}
		stripe = sc.colStripeOv.data
	} else if sc.hasLease {
		stripe = sc.colView.InlineStripe()
	} else {
		stripe = sc.colInlineStripe
	}
	if rows <= columnbatch.MaxBatchRows {
		if err := columnbatch.DecodeRowProjectedInto(dst, stripe, rowIdx, cols); err != nil {
			return false, err
		}
	} else {
		if err := columnbatch.DecodeWideStripeChunkWithScratchInto(dst, stripe, rowIdx, 1, cols, &sc.colWideScratch); err != nil {
			return false, err
		}
	}
	return true, nil
}

// ProbeProjectedMany is ProbeProjected for many keys: key i ends at ends[i] in
// keys, its fields go to dst[i*len(projKeys):] and found[i] tells whether it
// exists. Keys in ascending order cost one route for each leaf, whose rows are
// then decoded together, column by column. Text in dst is valid until the next
// call. It reports false when a row cannot be projected.
func (bs *BatchProbeSession) ProbeProjectedMany(
	keys []byte, ends []int, projKeys []string, dst []PointFieldValue, found []bool,
) (projected bool, err error) {
	if bs == nil || bs.snap == nil || bs.snap.collection == nil || bs.snap.state == nil {
		return false, ErrClosed
	}
	fields := len(projKeys)
	if fields == 0 || len(found) < len(ends) || len(dst) < len(ends)*fields {
		return false, nil
	}
	sc := bs.sc
	sc.batchText = sc.batchText[:0]
	start := 0
	for i := 0; i < len(ends); {
		key := keys[start:ends[i]]
		if len(key) == 0 || len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
			found[i] = false
			start = ends[i]
			i++
			continue
		}
		routed, err := bs.ensureLeaf(key)
		if err != nil || !routed || sc.isCol {
			return false, err
		}
		waiting := bs.snap.waitingLeaf(sc.route.Bucket)
		sc.ranks, sc.keyOf = sc.ranks[:0], sc.keyOf[:0]
		for first := key; ; {
			found[i] = false
			value, disposition := []byte(nil), primaryUnifiedOverlayMissing
			if waiting {
				value, disposition = bs.lookupOverlay(key)
			}
			switch disposition {
			case primaryUnifiedOverlayValue:
				if !projectStoredRow(value, bs.snap.TypedTupleSchema(), projKeys, dst[i*fields:], nil) {
					return false, nil
				}
				found[i] = true
			case primaryUnifiedOverlayMissing:
				if rank, ok := sc.stripe.FindKeyPointScratch(key, &sc.point); ok {
					sc.ranks, sc.keyOf = append(sc.ranks, rank), append(sc.keyOf, i)
				}
			}
			start = ends[i]
			if i++; i == len(ends) {
				break
			}
			next := keys[start:ends[i]]
			if bytes.Compare(next, key) < 0 || bytes.Compare(next, first) < 0 ||
				sc.hasUp && bytes.Compare(next, sc.upper) >= 0 {
				break
			}
			key = next
		}
		if len(sc.ranks) == 0 {
			continue
		}
		rows, ok, err := sc.stripe.ExtractRowColumns(sc.ranks, projKeys, &sc.project)
		if err != nil || !ok || rows != len(sc.ranks) {
			return false, err
		}
		for row, at := range sc.keyOf {
			found[at] = true
			for field := range fields {
				value := sc.project.Col(field, row)
				if len(value.Raw) != 0 {
					// Text is the inside of Raw's quotes.
					from := len(sc.batchText)
					sc.batchText = append(sc.batchText, value.Raw...)
					value.Raw = sc.batchText[from:len(sc.batchText):len(sc.batchText)]
					if value.Kind == PointFieldString {
						value.Text = value.Raw[1 : len(value.Raw)-1]
					}
				}
				dst[at*fields+field] = value
			}
		}
	}
	return true, nil
}
