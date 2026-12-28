package durable

import (
	"bytes"
	"errors"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// RangeRaw visits live rows in bytewise lexical key order. key and value are
// borrowed only for the callback; overflow values reuse one bounded buffer.
// Returning an error stops the scan immediately.
func (s *Snapshot) RangeRaw(fn func(key, value []byte) error) error {
	if s == nil || s.collection == nil || s.state == nil {
		return ErrClosed
	}
	s.collection.snapshotFullScanCalls.Add(1)
	_, err := s.rangeRawBuffer(nil, fn)
	return err
}

// RangeDocuments is RangeRaw with each row in its JSON form. The value is
// borrowed only for the callback.
func (s *Snapshot) RangeDocuments(fn func(key, value []byte) error) error {
	return s.RangeRaw(s.documentVisitor(fn))
}

// RangeAfterDocuments is RangeAfterRawBuffer with each row in its JSON form.
func (s *Snapshot) RangeAfterDocuments(after, scratch []byte, fn func(key, value []byte) error) ([]byte, error) {
	return s.RangeAfterRawBuffer(after, scratch, s.documentVisitor(fn))
}

// documentVisitor wraps fn to receive binary rows as JSON. It returns fn
// itself for a table that cannot hold binary rows.
func (s *Snapshot) documentVisitor(fn func(key, value []byte) error) func(key, value []byte) error {
	schema := s.TypedTupleSchema()
	if fn == nil || schema == nil || s.collection.options.OpaqueValues {
		return fn
	}
	var document []byte
	return func(key, value []byte) error {
		if IsTypedTuple(value) {
			var err error
			if document, err = AppendRowDocument(document[:0], schema, value); err != nil {
				return err
			}
			value = document
		}
		return fn(key, value)
	}
}

// RangeRawBuffer is RangeRaw with optional caller-owned overflow storage. When
// scratch is nil, the snapshot retains the grown buffer for subsequent scans;
// when scratch is non-nil, the returned slice preserves its grown capacity for
// the caller. Inline-only scans and warmed overflow scans allocate nothing when
// the selected scratch has sufficient capacity.
func (s *Snapshot) RangeRawBuffer(scratch []byte, fn func(key, value []byte) error) ([]byte, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return scratch, ErrClosed
	}
	s.collection.snapshotFullScanCalls.Add(1)
	return s.rangeRawBuffer(scratch, fn)
}

// rangeRawBuffer executes one already-accounted complete snapshot scan. It is
// private so Table.RangeRawCurrentBuffer can preserve one-call/one-count
// semantics when its rare deferred-structural fallback materializes a Snapshot.
func (s *Snapshot) rangeRawBuffer(scratch []byte, fn func(key, value []byte) error) ([]byte, error) {
	if fn == nil {
		return scratch, nil
	}
	if scratch == nil {
		retained, err := s.rangePrimaryGraphBuffer(
			nil, nil, nil, s.overflowScanValue, fn,
		)
		s.overflowScanValue = retained
		return nil, err
	}
	return s.rangePrimaryGraphBuffer(nil, nil, nil, scratch, fn)
}

// RangeAfterRaw visits live rows whose key is strictly greater than after, in
// the same lexical order as RangeRaw. The primary graph seeks directly to the
// supplied floor; only an exact key equal to after is skipped. This is the
// resumable scan primitive used by online backfill and export workers.
func (s *Snapshot) RangeAfterRaw(
	after []byte,
	fn func(key, value []byte) error,
) error {
	if s == nil || s.collection == nil || s.state == nil {
		return ErrClosed
	}
	if fn == nil {
		return nil
	}
	if len(after) == 0 {
		return s.RangeRaw(fn)
	}
	return s.rangePrimaryGraph(after, nil, nil, func(key, value []byte) error {
		if bytes.Equal(key, after) {
			return nil
		}
		return fn(key, value)
	})
}

// RangeAfterRawBuffer is RangeAfterRaw with caller-owned overflow storage.
func (s *Snapshot) RangeAfterRawBuffer(
	after, scratch []byte,
	fn func(key, value []byte) error,
) ([]byte, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return scratch, ErrClosed
	}
	if fn == nil {
		return scratch, nil
	}
	if len(after) == 0 {
		return s.RangeRawBuffer(scratch, fn)
	}
	return s.rangePrimaryGraphBuffer(after, nil, nil, scratch, func(key, value []byte) error {
		if bytes.Equal(key, after) {
			return nil
		}
		return fn(key, value)
	})
}

// RangeBoundsRaw visits live rows between native ordered-primary bounds.
// lower is inclusive unless lowerExclusive is true; upper is always exclusive.
// A nil bound is unbounded. The primary graph seeks directly to lower and stops
// at upper, so excluded leaves and rows are never decoded. The callback still
// receives borrowed bytes with the same lifetime and order as [Snapshot.RangeRaw].
func (s *Snapshot) RangeBoundsRaw(
	lower, upper []byte,
	lowerExclusive bool,
	fn func(key, value []byte) error,
) error {
	if s == nil || s.collection == nil || s.state == nil {
		return ErrClosed
	}
	if fn == nil || len(lower) != 0 && len(upper) != 0 && bytes.Compare(lower, upper) >= 0 {
		return nil
	}
	if len(lower) == 0 && len(upper) == 0 {
		return s.RangeRaw(fn)
	}
	lower = s.exclusiveRangeLower(lower, lowerExclusive)
	return s.rangePrimaryGraph(lower, upper, nil, fn)
}

// RangeBoundsRawBuffer is [Snapshot.RangeBoundsRaw] with caller-owned overflow
// reconstruction storage. Reusing the returned slice keeps warmed bounded scans
// allocation-free.
func (s *Snapshot) RangeBoundsRawBuffer(
	lower, upper, scratch []byte,
	lowerExclusive bool,
	fn func(key, value []byte) error,
) ([]byte, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return scratch, ErrClosed
	}
	if fn == nil || len(lower) != 0 && len(upper) != 0 && bytes.Compare(lower, upper) >= 0 {
		return scratch, nil
	}
	if len(lower) == 0 && len(upper) == 0 {
		return s.RangeRawBuffer(scratch, fn)
	}
	lower = s.exclusiveRangeLower(lower, lowerExclusive)
	return s.rangePrimaryGraphBuffer(lower, upper, nil, scratch, fn)
}

// RangeBoundsRawInto is [Snapshot.RangeBoundsRawBuffer] (inclusive lower,
// exclusive upper, either may be empty) that decodes each inline row onto
// the tail of *dst, so a caller that keeps rows stores them without a
// second copy: when fn runs, key and value are the last bytes of *dst. The
// caller may truncate *dst between rows. Overflow and columnar rows are
// delivered from scratch instead and leave *dst unchanged.
func (s *Snapshot) RangeBoundsRawInto(
	lower, upper []byte,
	dst *[]byte,
	scratch []byte,
	fn func(key, value []byte) error,
) ([]byte, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return scratch, ErrClosed
	}
	s.scanAccumulate = dst
	defer func() { s.scanAccumulate = nil }()
	if len(lower) == 0 && len(upper) == 0 {
		s.collection.snapshotFullScanCalls.Add(1)
	}
	return s.rangeBoundsRawBuffer(lower, upper, scratch, fn)
}

func (s *Snapshot) rangeBoundsRawBuffer(
	lower, upper, scratch []byte,
	fn func(key, value []byte) error,
) ([]byte, error) {
	if fn == nil || len(lower) != 0 && len(upper) != 0 && bytes.Compare(lower, upper) >= 0 {
		return scratch, nil
	}
	if len(lower) == 0 && len(upper) == 0 {
		return s.rangeRawBuffer(scratch, fn)
	}
	return s.rangePrimaryGraphBuffer(lower, upper, nil, scratch, fn)
}

func (s *Snapshot) exclusiveRangeLower(lower []byte, exclusive bool) []byte {
	if !exclusive || len(lower) == 0 {
		return lower
	}
	s.rangeLowerScratch = append(s.rangeLowerScratch[:0], lower...)
	s.rangeLowerScratch = append(s.rangeLowerScratch, 0)
	return s.rangeLowerScratch
}

// RangeBoundsKeysBuffer is [Snapshot.RangeBoundsRawBuffer] for callers that
// need only keys: fn receives each key with a nil value, and no value is
// decoded or read from an overflow chain. lower is inclusive and upper is
// exclusive; both must be non-empty.
func (s *Snapshot) RangeBoundsKeysBuffer(
	lower, upper []byte,
	fn func(key, value []byte) error,
) error {
	if s == nil || s.collection == nil || s.state == nil {
		return ErrClosed
	}
	if fn == nil || len(lower) == 0 || len(upper) == 0 || bytes.Compare(lower, upper) >= 0 {
		return nil
	}
	if s.collection.isColumnar() {
		_, err := s.collection.rangeColumnarPrimaryGraphBuffer(
			s.state, s.state.root.Generation, lower, upper, nil, nil,
			func(key, _ []byte) error { return fn(key, nil) },
		)
		return err
	}
	if s.live != nil {
		scratch, err := s.rangeLive(lower, upper, nil, s.overflowScanValue, true, fn)
		s.overflowScanValue = scratch
		return err
	}
	state := s.state
	var cursor storeio.PrimaryGraphCursor
	err := storeio.InitPrimaryGraphCursor(
		&cursor, s.collection.cache, state.root.PrimaryRoot,
		storeio.GlobalTabletCatalogBounds{
			StoreID:                state.root.StoreID,
			SelectedRootGeneration: state.root.Generation,
			FileEnd:                state.fileEnd,
			NextLogicalID:          state.root.NextLogicalID,
		},
		storeio.CommonPrimaryLeafBounds{
			FileEnd:           state.fileEnd,
			NextLogicalID:     state.root.NextLogicalID,
			AllocationQuantum: state.root.PageSize,
		},
		lower, upper,
	)
	if err != nil {
		return err
	}
	cursor.AdoptSpliceScratch(s.scanSpliceScratch)
	bundle := compactPrimaryScanDecoderPool.Get()
	err = cursor.VisitInlineKeys(&bundle.decoder, fn)
	compactPrimaryScanDecoderPool.Put(bundle)
	s.scanSpliceScratch = cursor.ReleaseSpliceScratch()
	cursor.Close()
	return err
}

// RangePrefixRaw visits only live rows whose bytewise key starts with prefix,
// in the same lexical order as RangeRaw. The primary graph seeks directly to
// the prefix floor and stops at its lexical successor; it never filters a full
// table scan. Key and value lifetimes match RangeRaw.
func (s *Snapshot) RangePrefixRaw(
	prefix []byte,
	fn func(key, value []byte) error,
) error {
	if s == nil || s.collection == nil || s.state == nil {
		return ErrClosed
	}
	if fn == nil {
		return nil
	}
	if len(prefix) == 0 {
		return s.RangeRaw(fn)
	}
	return s.rangePrimaryGraph(nil, nil, prefix, fn)
}

// RangePrefixRawBuffer is RangePrefixRaw with caller-owned overflow storage.
// Reusing the returned slice keeps warmed prefix scans allocation-free.
func (s *Snapshot) RangePrefixRawBuffer(
	prefix, scratch []byte,
	fn func(key, value []byte) error,
) ([]byte, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return scratch, ErrClosed
	}
	if fn == nil {
		return scratch, nil
	}
	if len(prefix) == 0 {
		return s.RangeRawBuffer(scratch, fn)
	}
	return s.rangePrimaryGraphBuffer(nil, nil, prefix, scratch, fn)
}

// rangePrimaryGraph is the ordered-primary scan core. lower is inclusive,
// upper is exclusive, and a non-empty prefix additionally bounds the result.
func (s *Snapshot) rangePrimaryGraph(
	lower, upper, prefix []byte,
	fn func(key, value []byte) error,
) error {
	scratch, err := s.rangePrimaryGraphBuffer(
		lower, upper, prefix, s.overflowScanValue, fn,
	)
	s.overflowScanValue = scratch
	return err
}

// A full scan can use the captured router's immutable leaf order instead of
// pinning tablet and anchor pages alongside every leaf. Only the handles can
// change during a scan. A newer handle must be resolved at the pinned root.
type snapshotLeafSource struct{ snapshot *Snapshot }

func (src snapshotLeafSource) PrimaryLeaf(rank int) (storeio.PageLease, storeio.BucketID, error) {
	s := src.snapshot
	router := s.primaryRouter
	if rank >= router.Len() {
		return storeio.PageLease{}, 0, nil
	}
	route, ok := router.RouteAtRank(rank)
	if !ok {
		return storeio.PageLease{}, 0, storeio.ErrSegmentedTabletRouterCorrupt
	}
	if route.Ref.Generation > s.state.root.Generation {
		lease, err := s.collection.acquireRootedLeaf(s.state, router, route)
		return lease, route.Bucket, err
	}
	lease, err := router.AcquireLeaf(s.collection.cache, route)
	return lease, route.Bucket, err
}

func (s *Snapshot) rangePrimaryGraphBuffer(
	lower, upper, prefix, scratch []byte,
	fn func(key, value []byte) error,
) ([]byte, error) {
	if s.collection.isColumnar() {
		return s.collection.rangeColumnarPrimaryGraphBuffer(
			s.state, s.state.root.Generation, lower, upper, prefix, scratch, fn,
		)
	}
	if s.live != nil {
		return s.rangeLive(lower, upper, prefix, scratch, false, fn)
	}
	state := s.state
	catalogBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                state.root.StoreID,
		SelectedRootGeneration: state.root.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}
	leafBounds := storeio.CommonPrimaryLeafBounds{
		FileEnd:           state.fileEnd,
		NextLogicalID:     state.root.NextLogicalID,
		AllocationQuantum: state.root.PageSize,
	}
	var (
		cursor storeio.PrimaryGraphCursor
		err    error
	)
	if len(lower) == 0 && len(upper) == 0 && len(prefix) == 0 &&
		s.primaryRouter.Len() != 0 && s.primaryRouter.Generation() == state.root.Generation {
		err = storeio.InitPrimaryGraphCursorOver(&cursor, snapshotLeafSource{s}, 0, state.root.StoreID, nil)
	} else if len(prefix) != 0 {
		err = storeio.InitPrimaryGraphPrefixCursor(
			&cursor, s.collection.cache, state.root.PrimaryRoot,
			catalogBounds, leafBounds, prefix,
		)
	} else {
		err = storeio.InitPrimaryGraphCursor(
			&cursor, s.collection.cache, state.root.PrimaryRoot,
			catalogBounds, leafBounds, lower, upper,
		)
	}
	if err != nil {
		if errors.Is(err, storeio.ErrCommonPrimaryLeafCorrupt) {
			if isCol, colErr := s.collection.snapshotIsColumnar(s.state); colErr == nil && isCol {
				return s.collection.rangeColumnarPrimaryGraphBuffer(
					s.state, s.state.root.Generation, lower, upper, prefix, scratch, fn,
				)
			}
		}
		return scratch, err
	}
	// Seed the cursor's splice buffer from the Snapshot's retained scratch and
	// hand the grown buffer back when the scan ends, so compact VCS1 row
	// reconstruction reuses one allocation across every scan of this snapshot
	// rather than growing a fresh buffer per scan. Keep this separate from the
	// overflow-value scratch: the cursor's borrowed key may still reference the
	// splice buffer when the callback receives the resolved value.
	cursor.AdoptSpliceScratch(s.scanSpliceScratch)
	cursor.AccumulateInto(s.scanAccumulate)
	// The fused drain stops at each out-of-line row and returns its key and chain
	// head; the resolved value is reassembled into one reused buffer and delivered
	// to fn exactly like an inline value, then the drain is re-entered. Passing fn
	// straight through (no wrapper closure) keeps an inline scan allocation-free.
	var scanErr error
	bundle := compactPrimaryScanDecoderPool.Get()
	decoder := &bundle.decoder
	fast := &bundle.fast
	for scanErr == nil {
		key, ref, err := cursor.VisitInlineFast(decoder, fast, fn)
		if err != nil {
			scanErr = err
			break
		}
		if ref == (storeio.PageRef{}) {
			break
		}
		scratch, err = s.collection.appendPrimaryOverflowValue(
			scratch[:0], ref, leafBounds,
		)
		if err != nil {
			scanErr = err
			break
		}
		if err := fn(key, scratch); err != nil {
			scanErr = err
			break
		}
	}
	compactPrimaryScanDecoderPool.Put(bundle)
	s.scanSpliceScratch = cursor.ReleaseSpliceScratch()
	cursor.Close()
	return scratch, scanErr
}

func rawKeyWithinBounds(key, lower, upper []byte, lowerExclusive bool) bool {
	if len(lower) != 0 {
		order := bytes.Compare(key, lower)
		if order < 0 || order == 0 && lowerExclusive {
			return false
		}
	}
	return len(upper) == 0 || bytes.Compare(key, upper) < 0
}
