package durable

import (
	"bytes"
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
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
}

func (sc *BatchProbeScratch) releaseLease() {
	if sc != nil && sc.pinned {
		sc.lease.Release()
		sc.lease = storeio.PageLease{}
		sc.stripe = storeio.CompactPrimaryStripeView{}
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
		bounds: storeio.CommonPrimaryLeafBounds{
			FileEnd:           s.state.fileEnd,
			NextLogicalID:     s.state.root.NextLogicalID,
			AllocationQuantum: s.state.root.PageSize,
		},
		canRoute: canRoute,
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
		sc.isCol = true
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
// ONLY whereKey and projKeys directly from its column streams without rendering
// untouched columns to JSON.
//
// When projected=false, the key requires the full ProbeRaw / AppendRaw fallback
// (overlay value, overflow row, columnar leaf, multi-shape/union leaf, escaped
// string, or router generation transition). Text/Raw slices in returned values
// borrow from BatchProbeScratch until the next ProbeProjected call.
func (bs *BatchProbeSession) ProbeProjected(
	key []byte,
	whereKey string,
	projKeys []string,
	dst []PointFieldValue,
) (whereVal PointFieldValue, found, projected bool, err error) {
	if bs == nil || bs.snap == nil || bs.snap.collection == nil || bs.snap.state == nil {
		return PointFieldValue{}, false, false, ErrClosed
	}
	if len(key) == 0 || len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return PointFieldValue{}, false, true, nil
	}
	routed, err := bs.ensureLeaf(key)
	if err != nil {
		return PointFieldValue{}, false, false, err
	}
	if !routed {
		return PointFieldValue{}, false, false, nil
	}
	if _, disp := bs.lookupOverlay(key); disp == primaryUnifiedOverlayDeleted {
		return PointFieldValue{}, false, true, nil
	} else if disp == primaryUnifiedOverlayValue {
		return PointFieldValue{}, false, false, nil
	}
	sc := bs.sc
	if sc.isCol {
		return PointFieldValue{}, false, false, nil
	}
	rank, keyFound := sc.stripe.FindKeyPointScratch(key, &sc.point)
	if !keyFound {
		return PointFieldValue{}, false, true, nil
	}
	if _, overflow := sc.stripe.OverflowRef(rank); overflow {
		return PointFieldValue{}, false, false, nil
	}
	if len(projKeys) == 0 && whereKey == "" {
		return PointFieldValue{}, true, true, nil
	}
	wv, whereFound, ok := sc.stripe.ProjectPointFields(rank, whereKey, projKeys, dst, &sc.point)
	if !ok {
		return PointFieldValue{}, false, false, nil
	}
	if !whereFound {
		return PointFieldValue{}, false, true, nil
	}
	return wv, true, true, nil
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
				if !storeio.ProjectRow(value, projKeys, dst[i*fields:], false) {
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

// BatchProbeProjectedInto resolves a slice of ordered primary keys against s
// using a single pinned leaf session, decoding only projKeys directly from
// compact primary leaves. Text/Raw slices in dst borrow from sc's reusable
// batch buffer and stay valid until the next BatchProbeProjectedInto call on sc.
// For each key:
//   - foundOut[i] reports whether key[i] exists
//   - projectedOut[i] reports whether dst[i*len(projKeys):(i+1)*len(projKeys)]
//     holds the projected fields; false indicates the caller should fall back
//     to AppendRaw for key[i]
//
// Callers passing preallocated slices execute with zero heap allocations when warm.
func (s *Snapshot) BatchProbeProjectedInto(
	keys [][]byte,
	projKeys []string,
	dst []PointFieldValue,
	foundOut []bool,
	projectedOut []bool,
	sc *BatchProbeScratch,
) error {
	stride := len(projKeys)
	if len(foundOut) < len(keys) || len(projectedOut) < len(keys) || len(dst) < len(keys)*stride {
		return fmt.Errorf("durable: BatchProbeProjectedInto destination buffers too small")
	}
	whereKey := ""
	if stride > 0 {
		whereKey = projKeys[0]
	}
	sc.batchText = sc.batchText[:0]
	bs := s.BeginBatchProbe(sc)
	defer bs.End()
	for i, k := range keys {
		rowDst := dst[i*stride : (i+1)*stride]
		_, found, ok, err := bs.ProbeProjected(k, whereKey, projKeys, rowDst)
		if err != nil {
			return err
		}
		foundOut[i] = found
		projectedOut[i] = ok
		if found && ok {
			for j := range rowDst {
				if len(rowDst[j].Text) > 0 {
					start := len(sc.batchText)
					sc.batchText = append(sc.batchText, rowDst[j].Text...)
					rowDst[j].Text = sc.batchText[start:len(sc.batchText)]
				}
				if len(rowDst[j].Raw) > 0 {
					start := len(sc.batchText)
					sc.batchText = append(sc.batchText, rowDst[j].Raw...)
					rowDst[j].Raw = sc.batchText[start:len(sc.batchText)]
				}
			}
		}
	}
	return nil
}
