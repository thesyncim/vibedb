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

// DurableLateMatScratch holds reusable caller-owned state so Table.ExecuteLateMat
// and Snapshot.ExecuteLateMat perform zero heap allocations when warm.
type DurableLateMatScratch struct {
	Snap     Snapshot
	Cursor   storeio.PrimaryGraphCursor
	Fallback []byte
	LateMat  storeio.LateMatScratch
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
