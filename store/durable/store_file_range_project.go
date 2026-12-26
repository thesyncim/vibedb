package durable

import (
	"bytes"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// FieldBlock holds the wanted fields of consecutive rows of one leaf.
type FieldBlock = storeio.MaskProjectScratch

// FieldRangeVisitor takes the rows of [Table.ProjectRangeFields] in key order.
// What it gets is borrowed until it returns; false ends the read.
type FieldRangeVisitor interface {
	// VisitFieldBlock takes the rows [first, last) of block, field i of row r
	// being block.Value(i, r). A value whose kind is raw is the JSON of a
	// document, an array, a number with a fraction or an exponent, or a string
	// with escapes.
	VisitFieldBlock(block *FieldBlock, first, last int) bool
	// VisitFields takes one row.
	VisitFields(fields []PointFieldValue) bool
}

// FieldRangeScratch is the reusable state of ProjectRangeFields.
type FieldRangeScratch struct {
	block   FieldBlock
	ranks   []int
	records []uint32
	fields  []PointFieldValue
}

// ProjectRangeFields passes the fields named keys of up to limit rows in
// [lower, upper) to visit, straight from the columns of the leaves and from the
// rows that wait for a fold, all as of one moment. A negative limit is none.
//
// It takes no lock and no lease, so a fold may move rows while it runs. It then
// returns false, as it does for rows that the columns cannot answer, and what
// visit got is void: try again a few times, and then ask a snapshot.
func (c *Table) ProjectRangeFields(
	lower, upper []byte, limit int, keys []string, s *FieldRangeScratch, visit FieldRangeVisitor,
) bool {
	if len(lower) == 0 || len(upper) == 0 || limit == 0 || bytes.Compare(lower, upper) >= 0 {
		return len(lower) != 0 && len(upper) != 0
	}
	view, epoch, ok := c.enterReadEpoch()
	if !ok {
		return false
	}
	defer epoch.Exit()
	state, generation := view.state, view.generation
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return true
	}
	overlay := c.overlayAt(state.root.Generation)
	var folds uint64
	if overlay != nil {
		folds = overlay.folds.Load()
	}
	router := c.primaryRouter.Load()
	if c.rcuEpochs.Diverted() || router == nil || router.BoundsGeneration() > generation {
		return false
	}
	route, ok := router.Route(lower)
	firstLeaf := true
	for more := true; more; {
		if !ok || route.Ref.Generation > generation {
			return false
		}
		if limit, more, ok = c.projectRangeLeaf(
			router, route, overlay, state, generation, lower, upper, limit, keys, firstLeaf, s, visit,
		); !ok {
			return false
		}
		if more {
			route, ok = router.RouteAtRank(route.Rank() + 1)
			firstLeaf = false
		}
	}
	return overlay == nil || overlay.folds.Load() == folds
}

// projectRangeLeaf is ProjectRangeFields for one leaf. It returns what is left
// of limit and whether the next leaf may have more rows.
func (c *Table) projectRangeLeaf(
	router *storeio.ResidentPrimaryRouter, route storeio.ResidentPrimaryRoute,
	overlay *primaryUnifiedOverlay, state *fileStoreState, generation uint64,
	lower, upper []byte, limit int, keys []string, firstLeaf bool, s *FieldRangeScratch, visit FieldRangeVisitor,
) (left int, more, ok bool) {
	var err error
	s.records, err = overlay.appendLatestBucketRecordsUnordered(s.records, route.Bucket, generation)
	if err != nil {
		return limit, false, false
	}
	lease, err := router.AcquireLeaf(c.cache, route)
	if err != nil {
		return limit, false, false
	}
	defer lease.Release()
	if storeio.PrimaryLeafClassPayload(lease.Payload()) == storeio.CommonPrimaryLeafColumnar {
		return limit, false, false
	}
	stripe, ok := lease.CompactPrimaryStripe(state.root.StoreID, route.Bucket)
	if !ok {
		return limit, false, false
	}
	fence, more := router.UpperFence(route)
	more = more && bytes.Compare(fence, upper) < 0

	// On leaves after the first, every key exceeds the previous fence (> lower),
	// so first is 0. When more is true, fence < upper bounds the whole leaf.
	first := 0
	if firstLeaf {
		first = stripe.FirstRankFrom(lower)
	}
	last := stripe.Len()
	if !more {
		last = stripe.FirstRankFrom(upper)
	}
	if len(s.records) == 0 {
		if first >= last {
			return limit, more && limit != 0, true
		}
		if limit >= 0 && last-first > limit {
			last = first + limit
		}
		n := last - first
		if cap(s.ranks) < n {
			s.ranks = make([]int, n)
		} else {
			s.ranks = s.ranks[:n]
		}
		for i := range s.ranks {
			s.ranks[i] = first + i
		}
		s.block.KeepRaw = true
		rows, projected, err := stripe.ExtractRowColumns(s.ranks, keys, &s.block)
		if err != nil || !projected || rows != n {
			return limit, false, false
		}
		if limit >= 0 {
			limit -= rows
		}
		if !visit.VisitFieldBlock(&s.block, 0, rows) {
			return limit, false, false
		}
		return limit, more && limit != 0, true
	}

	// The rows of the leaf in range, without those that a waiting record
	// replaces or deletes.
	n := max(last-first, 0)
	if cap(s.ranks) < n {
		s.ranks = make([]int, n)
	} else {
		s.ranks = s.ranks[:n]
	}
	for i := range s.ranks {
		s.ranks[i] = first + i
	}
	puts, gone := s.records[:0], false
	for _, index := range s.records {
		key := overlay.recordKey(index)
		if bytes.Compare(key, lower) < 0 || bytes.Compare(key, upper) >= 0 {
			continue
		}
		if rank, found := stripe.FindKey(key); found {
			s.ranks[rank-first], gone = -1, true
		}
		if overlay.records[index].kind == primaryUnifiedOverlayPut {
			puts = append(puts, index)
		}
	}
	if gone {
		kept := s.ranks[:0]
		for _, rank := range s.ranks {
			if rank >= 0 {
				kept = append(kept, rank)
			}
		}
		s.ranks = kept
	}
	if len(puts) > 1 {
		np, err := overlay.sortLatestBucketRecordsSlice(puts)
		if err != nil {
			return limit, false, false
		}
		puts = puts[:np]
	}
	if limit >= 0 && len(s.ranks) > limit {
		s.ranks = s.ranks[:limit]
	}
	if len(s.ranks) == 0 && len(puts) == 0 {
		return limit, more && limit != 0, true
	}
	s.block.KeepRaw = true
	rows, projected, err := stripe.ExtractRowColumns(s.ranks, keys, &s.block)
	if err != nil || !projected || rows != len(s.ranks) {
		return limit, false, false
	}
	next := 0
	for _, index := range puts {
		at := next
		if next < rows {
			if pos := stripe.FirstRankFrom(overlay.recordKey(index)); pos > first {
				for at < rows && s.ranks[at] < pos {
					at++
				}
			}
		}
		if limit >= 0 {
			at = min(at, next+limit)
			limit -= at - next
		}
		if at > next && !visit.VisitFieldBlock(&s.block, next, at) {
			return limit, false, false
		}
		if next = at; limit == 0 {
			return 0, false, true
		}
		if cap(s.fields) < len(keys) {
			s.fields = make([]PointFieldValue, len(keys))
		}
		s.fields = s.fields[:len(keys)]
		if !storeio.ProjectRow(overlay.recordValue(index), keys, s.fields, true) || !visit.VisitFields(s.fields) {
			return limit, false, false
		}
		if limit > 0 {
			limit--
		}
	}
	if limit >= 0 {
		rows = min(rows, next+limit)
		limit -= rows - next
	}
	if rows > next && !visit.VisitFieldBlock(&s.block, next, rows) {
		return limit, false, false
	}
	return limit, more && limit != 0, true
}

// recordKey is the key of a record that appendLatestBucketRecordsUnordered
// returned.
func (o *primaryUnifiedOverlay) recordKey(index uint32) []byte {
	r := &o.records[index]
	return o.arena[r.keyOffset : r.keyOffset+uint32(r.keyLen)]
}

// recordValue is the document of such a record.
func (o *primaryUnifiedOverlay) recordValue(index uint32) []byte {
	r := &o.records[index]
	return o.arena[r.valueOff : r.valueOff+r.valueLen]
}
