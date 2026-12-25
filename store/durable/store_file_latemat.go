package durable

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// ErrLateMatUnsupported is returned when a later leaf in a multi-leaf scan
// cannot be served by ExecuteLateMat after earlier leaves already delivered
// rows to visit. When zero rows have been delivered, ExecuteLateMat returns
// Handled=false and a nil error so callers can fall back seamlessly.
var ErrLateMatUnsupported = errors.New("vibedb: late materialization unsupported on leaf")

// DurableLateMatScratch holds reusable caller-owned state so Table.ExecuteLateMat,
// Snapshot.ExecuteLateMat, Table.ExecuteLateMatAgg, and Snapshot.ExecuteLateMatAgg
// perform zero heap allocations when warm.
type DurableLateMatScratch struct {
	Snap      Snapshot
	Cursor    storeio.PrimaryGraphCursor
	Fallback  []byte
	LateMat   storeio.LateMatScratch
	TableDict *storeio.TableDict
	// Proven-absent single-key cache stamped by (storeID, primaryRoot) for
	// immutable clean generations (zero false negatives, zero allocations).
	absentStore [16]byte
	absentRoot  storeio.PageRef
	absentCount int
	absentLen   [8]uint8
	absentKeys  [8][64]byte
}

// Close releases any snapshot or cursor resources currently retained by s.
// Retained buffers stay allocated for subsequent calls.
func (s *DurableLateMatScratch) Close() error {
	if s == nil {
		return nil
	}
	s.Cursor.Close()
	s.Cursor = storeio.PrimaryGraphCursor{}
	return s.Snap.Close()
}

// DurableLateMatResult summarizes a Table.ExecuteLateMat or
// Snapshot.ExecuteLateMat execution.
type DurableLateMatResult struct {
	Matched            int
	Leaves             int
	SkippedLeaves      int
	ShortCircuitLeaves int
	Handled            bool
}

// ExecuteLateMat runs query directly over clean compact .vjc leaves of c using
// reusable scratch storage, declining immediately (Handled=false, err=nil) when
// the table is columnar or primaryUnifiedOverlay has pending mutations.
//
// limit follows VisitColumnBlocks conventions: limit < 0 is unlimited,
// limit == 0 returns immediately with zero matches, and limit > 0 stops
// touching remaining .vjc leaves as soon as limit matching rows are found.
func (c *Table) ExecuteLateMat(
	query *storeio.LeafQuery,
	limit int,
	sc *DurableLateMatScratch,
	visit func(row int, vals [][]byte, missingMask uint64) error,
) (DurableLateMatResult, error) {
	if c == nil {
		return DurableLateMatResult{}, ErrClosed
	}
	if query == nil || sc == nil {
		return DurableLateMatResult{Handled: false}, nil
	}
	if c.isColumnar() || c.primaryUnifiedOverlay.hasPending() {
		return DurableLateMatResult{Handled: false}, nil
	}
	if limit == 0 {
		return DurableLateMatResult{Handled: true}, nil
	}
	if err := c.SnapshotInto(&sc.Snap); err != nil {
		return DurableLateMatResult{}, err
	}
	defer sc.Snap.Close()
	return sc.Snap.ExecuteLateMat(query, limit, sc, visit)
}

// ExecuteLateMat runs query directly over clean compact .vjc leaves pinned by s,
// walking pages through PageCache into CompactPrimaryStripeView.ExecuteLateMat.
//
// It cleanly declines (Handled=false, err=nil) without emitting rows when s is
// columnar, primaryUnifiedOverlay has pending mutations, the snapshot has
// unsealed overlay generations, or the first leaf cannot be served in
// compressed space (for example, overflow rows or unsupported shape/limits).
func (s *Snapshot) ExecuteLateMat(
	query *storeio.LeafQuery,
	limit int,
	sc *DurableLateMatScratch,
	visit func(row int, vals [][]byte, missingMask uint64) error,
) (DurableLateMatResult, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return DurableLateMatResult{}, ErrClosed
	}
	if s.live != nil {
		return DurableLateMatResult{}, nil
	}
	if query == nil || sc == nil {
		return DurableLateMatResult{Handled: false}, nil
	}
	if s.collection.isColumnar() || s.collection.primaryUnifiedOverlay.hasPending() {
		return DurableLateMatResult{Handled: false}, nil
	}
	root := &s.state.root
	if limit == 0 {
		return DurableLateMatResult{Handled: true}, nil
	}
	// Pre-check query capacity limits before pinning any leaf pages.
	if len(query.Preds) > 32 || len(query.OrPreds) > 32 || len(query.Project) > 64 {
		return DurableLateMatResult{Handled: false}, nil
	}
	// Fast exact skip when a required AND-key was already proven absent from
	// every leaf of this exact immutable (StoreID, PrimaryRoot) generation.
	if sc.absentStore != root.StoreID || sc.absentRoot != root.PrimaryRoot {
		sc.absentStore = root.StoreID
		sc.absentRoot = root.PrimaryRoot
		sc.absentCount = 0
	} else if sc.absentCount > 0 {
		for i := range query.Preds {
			p := &query.Preds[i]
			if p.Negate || !p.Op.RequiresPresence() || len(p.Key) == 0 || len(p.Key) > 64 {
				continue
			}
			for j := range sc.absentCount {
				if int(sc.absentLen[j]) == len(p.Key) && string(sc.absentKeys[j][:sc.absentLen[j]]) == string(p.Key) {
					return DurableLateMatResult{Handled: true}, nil
				}
			}
		}
	}
	leafBounds := storeio.CommonPrimaryLeafBounds{
		FileEnd:           s.state.fileEnd,
		NextLogicalID:     root.NextLogicalID,
		AllocationQuantum: root.PageSize,
	}
	cursor := &sc.Cursor
	if err := storeio.InitPrimaryGraphCursor(
		cursor, s.collection.cache, root.PrimaryRoot, s.catalogBounds(), leafBounds, nil, nil,
	); err != nil {
		return DurableLateMatResult{}, err
	}
	cursor.AdoptSpliceScratch(sc.Fallback)
	defer func() {
		sc.Fallback = cursor.ReleaseSpliceScratch()
		cursor.Close()
		*cursor = storeio.PrimaryGraphCursor{}
	}()

	var res DurableLateMatResult
	rem := limit
	for {
		_, view, ok := cursor.CurrentUnifiedLeaf()
		if !ok {
			if limit < 0 && res.Leaves > 0 && res.SkippedLeaves == res.Leaves &&
				len(query.Preds) == 1 && len(query.OrPreds) == 0 &&
				!query.Preds[0].Negate && query.Preds[0].Op.RequiresPresence() &&
				len(query.Preds[0].Key) > 0 && len(query.Preds[0].Key) <= 64 &&
				sc.absentCount < len(sc.absentKeys) {
				k := query.Preds[0].Key
				dup := false
				for j := range sc.absentCount {
					if int(sc.absentLen[j]) == len(k) && string(sc.absentKeys[j][:sc.absentLen[j]]) == string(k) {
						dup = true
						break
					}
				}
				if !dup {
					slot := sc.absentCount
					sc.absentLen[slot] = uint8(len(k))
					copy(sc.absentKeys[slot][:len(k)], k)
					sc.absentCount++
				}
			}
			res.Handled = true
			return res, nil
		}
		leafQuery := *query
		if limit > 0 {
			leafQuery.Limit = rem
		} else {
			leafQuery.Limit = 0
		}
		if sc.TableDict != nil {
			view = view.WithTableDict(sc.TableDict)
		}
		m, supported, err := view.ExecuteLateMat(&leafQuery, &sc.LateMat, visit)
		if err != nil {
			res.Leaves++
			res.Matched += m
			return res, err
		}
		if !supported {
			if res.Matched == 0 {
				return DurableLateMatResult{Handled: false}, nil
			}
			res.Leaves++
			res.Handled = false
			return res, ErrLateMatUnsupported
		}
		res.Leaves++
		res.Matched += m
		if sc.LateMat.SkippedByTemplate {
			res.SkippedLeaves++
		}
		if sc.LateMat.ShortCircuited {
			res.ShortCircuitLeaves++
		}
		if limit > 0 {
			rem -= m
			if rem <= 0 {
				res.Handled = true
				return res, nil
			}
		}
		if err := cursor.NextLeaf(); err != nil {
			return res, err
		}
	}
}

// ExecuteLateMatAgg evaluates query directly over clean compact .vjc leaves of c
// and accumulates COUNT/SUM/MIN/MAX aggregates into acc with zero row
// materialization and zero heap allocations warm.
// Callers must zero-initialize acc before starting a query.
func (c *Table) ExecuteLateMatAgg(
	query *storeio.LeafQuery,
	specs []storeio.LeafAggSpec,
	acc []storeio.LeafAggAcc,
	sc *DurableLateMatScratch,
) (DurableLateMatResult, error) {
	if c == nil {
		return DurableLateMatResult{}, ErrClosed
	}
	if sc == nil || len(specs) != len(acc) || len(specs) > 32 {
		return DurableLateMatResult{Handled: false}, nil
	}
	if c.isColumnar() || c.primaryUnifiedOverlay.hasPending() {
		return DurableLateMatResult{Handled: false}, nil
	}
	if err := c.SnapshotInto(&sc.Snap); err != nil {
		return DurableLateMatResult{}, err
	}
	defer sc.Snap.Close()
	return sc.Snap.ExecuteLateMatAgg(query, specs, acc, sc)
}

// ExecuteLateMatAgg evaluates query over clean compact .vjc leaves pinned by s
// and accumulates specs into acc directly over compressed streams.
// On unsupported leaf/column/overflow, restores acc and returns Handled=false.
func (s *Snapshot) ExecuteLateMatAgg(
	query *storeio.LeafQuery,
	specs []storeio.LeafAggSpec,
	acc []storeio.LeafAggAcc,
	sc *DurableLateMatScratch,
) (DurableLateMatResult, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return DurableLateMatResult{}, ErrClosed
	}
	if s.live != nil {
		return DurableLateMatResult{}, nil
	}
	if sc == nil || len(specs) != len(acc) || len(specs) > 32 {
		return DurableLateMatResult{Handled: false}, nil
	}
	if s.collection.isColumnar() || s.collection.primaryUnifiedOverlay.hasPending() {
		return DurableLateMatResult{Handled: false}, nil
	}
	if s.Len() >= LateMatParallelMinRows {
		if w := resolveLateMatWorkers(s, 0); w > 1 {
			return s.ExecuteLateMatAggWorkers(query, specs, acc, sc, w)
		}
	}
	return s.executeLateMatAggSerial(query, specs, acc, sc)
}

func (s *Snapshot) executeLateMatAggSerial(
	query *storeio.LeafQuery,
	specs []storeio.LeafAggSpec,
	acc []storeio.LeafAggAcc,
	sc *DurableLateMatScratch,
) (DurableLateMatResult, error) {
	var preds, orPreds []storeio.LeafPredicate
	if query != nil {
		if len(query.Preds) > 32 || len(query.OrPreds) > 32 {
			return DurableLateMatResult{Handled: false}, nil
		}
		preds = query.Preds
		orPreds = query.OrPreds
	}
	root := &s.state.root
	// Exact proven-absent key fast skip for immutable clean generations.
	if sc.absentStore != root.StoreID || sc.absentRoot != root.PrimaryRoot {
		sc.absentStore = root.StoreID
		sc.absentRoot = root.PrimaryRoot
		sc.absentCount = 0
	} else if sc.absentCount > 0 {
		for i := range preds {
			p := &preds[i]
			if p.Negate || !p.Op.RequiresPresence() || len(p.Key) == 0 || len(p.Key) > 64 {
				continue
			}
			for j := range sc.absentCount {
				if int(sc.absentLen[j]) == len(p.Key) && string(sc.absentKeys[j][:sc.absentLen[j]]) == string(p.Key) {
					return DurableLateMatResult{Handled: true}, nil
				}
			}
		}
	}

	leafBounds := storeio.CommonPrimaryLeafBounds{
		FileEnd:           s.state.fileEnd,
		NextLogicalID:     root.NextLogicalID,
		AllocationQuantum: root.PageSize,
	}
	cursor := &sc.Cursor
	if err := storeio.InitPrimaryGraphCursor(
		cursor, s.collection.cache, root.PrimaryRoot, s.catalogBounds(), leafBounds, nil, nil,
	); err != nil {
		return DurableLateMatResult{}, err
	}
	cursor.AdoptSpliceScratch(sc.Fallback)
	defer func() {
		sc.Fallback = cursor.ReleaseSpliceScratch()
		cursor.Close()
		*cursor = storeio.PrimaryGraphCursor{}
	}()

	var saved [32]storeio.LeafAggAcc
	copy(saved[:len(acc)], acc)

	var res DurableLateMatResult
	for {
		_, view, ok := cursor.CurrentUnifiedLeaf()
		if !ok {
			if res.Leaves > 0 && res.SkippedLeaves == res.Leaves &&
				len(preds) == 1 && len(orPreds) == 0 &&
				!preds[0].Negate && preds[0].Op.RequiresPresence() &&
				len(preds[0].Key) > 0 && len(preds[0].Key) <= 64 &&
				sc.absentCount < len(sc.absentKeys) {
				k := preds[0].Key
				dup := false
				for j := range sc.absentCount {
					if int(sc.absentLen[j]) == len(k) && string(sc.absentKeys[j][:sc.absentLen[j]]) == string(k) {
						dup = true
						break
					}
				}
				if !dup {
					slot := sc.absentCount
					sc.absentLen[slot] = uint8(len(k))
					copy(sc.absentKeys[slot][:len(k)], k)
					sc.absentCount++
				}
			}
			res.Handled = true
			return res, nil
		}
		if sc.TableDict != nil {
			view = view.WithTableDict(sc.TableDict)
		}
		m, supported, err := view.ExecuteLateMatAgg(query, specs, acc, &sc.LateMat)
		if err != nil {
			copy(acc, saved[:len(acc)])
			return DurableLateMatResult{Handled: false}, err
		}
		if !supported {
			copy(acc, saved[:len(acc)])
			return DurableLateMatResult{Handled: false}, nil
		}
		res.Leaves++
		res.Matched += m
		if sc.LateMat.SkippedByTemplate {
			res.SkippedLeaves++
		}
		if sc.LateMat.ShortCircuited {
			res.ShortCircuitLeaves++
		}
		if err := cursor.NextLeaf(); err != nil {
			copy(acc, saved[:len(acc)])
			return DurableLateMatResult{Handled: false}, err
		}
	}
}

// DurableGroupByScratch holds reusable caller-owned state so
// Table.ExecuteLateMatGroupBy and Snapshot.ExecuteLateMatGroupBy perform zero
// heap allocations when warm and zero Go map / GC overhead.
type DurableGroupByScratch struct {
	Snap      Snapshot
	Cursor    storeio.PrimaryGraphCursor
	Fallback  []byte
	TableDict *storeio.TableDict
	GroupBy   storeio.GroupByScratch
	// Proven-absent single-key cache stamped by (storeID, primaryRoot).
	absentStore [16]byte
	absentRoot  storeio.PageRef
	absentCount int
	absentLen   [8]uint8
	absentKeys  [8][64]byte
}

// Close releases retained snapshot/cursor handles while keeping buffer capacities.
func (s *DurableGroupByScratch) Close() error {
	if s == nil {
		return nil
	}
	s.Cursor.Close()
	s.Cursor = storeio.PrimaryGraphCursor{}
	return s.Snap.Close()
}

// ExecuteLateMatGroupBy runs a zero-decode hash-free GROUP BY directly over
// clean compact .vjc leaves of c, returning the finalized group rows borrowed
// from gs. Cleanly declines (Handled=false, err=nil) on columnar tables, dirty
// primaryUnifiedOverlay, overflow rows, high cardinality, or unsupported encodings.
func (c *Table) ExecuteLateMatGroupBy(
	query *storeio.LeafQuery,
	group storeio.LeafGroupKey,
	specs []storeio.LeafAggSpec,
	gs *DurableGroupByScratch,
) ([]storeio.LeafGroupRow, DurableLateMatResult, error) {
	if c == nil {
		return nil, DurableLateMatResult{}, ErrClosed
	}
	if gs == nil || len(specs) > storeio.MaxLateMatGroupAggs {
		return nil, DurableLateMatResult{Handled: false}, nil
	}
	if c.isColumnar() || c.primaryUnifiedOverlay.hasPending() {
		return nil, DurableLateMatResult{Handled: false}, nil
	}
	if err := c.SnapshotInto(&gs.Snap); err != nil {
		return nil, DurableLateMatResult{}, err
	}
	defer gs.Snap.Close()
	return gs.Snap.ExecuteLateMatGroupBy(query, group, specs, gs)
}

// ExecuteLateMatGroupBy runs a zero-decode hash-free GROUP BY directly over
// clean compact .vjc leaves pinned by s into gs.
func (s *Snapshot) ExecuteLateMatGroupBy(
	query *storeio.LeafQuery,
	group storeio.LeafGroupKey,
	specs []storeio.LeafAggSpec,
	gs *DurableGroupByScratch,
) ([]storeio.LeafGroupRow, DurableLateMatResult, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return nil, DurableLateMatResult{}, ErrClosed
	}
	if s.live != nil {
		return nil, DurableLateMatResult{}, nil
	}
	if gs == nil || len(specs) > storeio.MaxLateMatGroupAggs {
		return nil, DurableLateMatResult{Handled: false}, nil
	}
	if s.collection.isColumnar() || s.collection.primaryUnifiedOverlay.hasPending() {
		return nil, DurableLateMatResult{Handled: false}, nil
	}
	if s.Len() >= LateMatParallelMinRows {
		if w := resolveLateMatWorkers(s, 0); w > 1 {
			return s.ExecuteLateMatGroupByWorkers(query, group, specs, gs, w)
		}
	}
	return s.executeLateMatGroupBySerial(query, group, specs, gs)
}

func (s *Snapshot) executeLateMatGroupBySerial(
	query *storeio.LeafQuery,
	group storeio.LeafGroupKey,
	specs []storeio.LeafAggSpec,
	gs *DurableGroupByScratch,
) ([]storeio.LeafGroupRow, DurableLateMatResult, error) {
	var preds, orPreds []storeio.LeafPredicate
	if query != nil {
		if len(query.Preds) > 32 || len(query.OrPreds) > 32 {
			return nil, DurableLateMatResult{Handled: false}, nil
		}
		preds = query.Preds
		orPreds = query.OrPreds
	}
	gs.GroupBy.Reset(len(specs))
	root := &s.state.root
	if gs.absentStore != root.StoreID || gs.absentRoot != root.PrimaryRoot {
		gs.absentStore = root.StoreID
		gs.absentRoot = root.PrimaryRoot
		gs.absentCount = 0
	} else if gs.absentCount > 0 {
		for i := range preds {
			p := &preds[i]
			if p.Negate || !p.Op.RequiresPresence() || len(p.Key) == 0 || len(p.Key) > 64 {
				continue
			}
			for j := range gs.absentCount {
				if int(gs.absentLen[j]) == len(p.Key) && string(gs.absentKeys[j][:gs.absentLen[j]]) == string(p.Key) {
					return nil, DurableLateMatResult{Handled: true}, nil
				}
			}
		}
	}

	leafBounds := storeio.CommonPrimaryLeafBounds{
		FileEnd:           s.state.fileEnd,
		NextLogicalID:     root.NextLogicalID,
		AllocationQuantum: root.PageSize,
	}
	cursor := &gs.Cursor
	if err := storeio.InitPrimaryGraphCursor(
		cursor, s.collection.cache, root.PrimaryRoot, s.catalogBounds(), leafBounds, nil, nil,
	); err != nil {
		return nil, DurableLateMatResult{}, err
	}
	cursor.AdoptSpliceScratch(gs.Fallback)
	defer func() {
		gs.Fallback = cursor.ReleaseSpliceScratch()
		cursor.Close()
		*cursor = storeio.PrimaryGraphCursor{}
	}()

	var res DurableLateMatResult
	for {
		_, view, ok := cursor.CurrentUnifiedLeaf()
		if !ok {
			if res.Leaves > 0 && res.SkippedLeaves == res.Leaves &&
				len(preds) == 1 && len(orPreds) == 0 &&
				!preds[0].Negate && preds[0].Op.RequiresPresence() &&
				len(preds[0].Key) > 0 && len(preds[0].Key) <= 64 &&
				gs.absentCount < len(gs.absentKeys) {
				k := preds[0].Key
				dup := false
				for j := range gs.absentCount {
					if int(gs.absentLen[j]) == len(k) && string(gs.absentKeys[j][:gs.absentLen[j]]) == string(k) {
						dup = true
						break
					}
				}
				if !dup {
					slot := gs.absentCount
					gs.absentLen[slot] = uint8(len(k))
					copy(gs.absentKeys[slot][:len(k)], k)
					gs.absentCount++
				}
			}
			res.Handled = true
			return gs.GroupBy.Finalize(), res, nil
		}
		if gs.TableDict != nil {
			view = view.WithTableDict(gs.TableDict)
		}
		m, supported, err := view.ExecuteLateMatGroupBy(query, group, specs, &gs.GroupBy)
		if err != nil {
			gs.GroupBy.Reset(len(specs))
			return nil, DurableLateMatResult{Handled: false}, err
		}
		if !supported {
			gs.GroupBy.Reset(len(specs))
			return nil, DurableLateMatResult{Handled: false}, nil
		}
		res.Leaves++
		res.Matched += m
		if gs.GroupBy.LateMat.SkippedByTemplate {
			res.SkippedLeaves++
		}
		if gs.GroupBy.LateMat.ShortCircuited {
			res.ShortCircuitLeaves++
		}
		if err := cursor.NextLeaf(); err != nil {
			gs.GroupBy.Reset(len(specs))
			return nil, DurableLateMatResult{Handled: false}, err
		}
	}
}
