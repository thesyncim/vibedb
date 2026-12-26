package durable

import (
	"slices"

	"github.com/thesyncim/vibedb/internal/cores"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
)

// ingestAheadMaxBytes bounds the rows read ahead for one round of leaves.
const ingestAheadMaxBytes = 4 << 20

// ingestAhead holds the source rows of the next leaves. Leaves that can take
// their rows as a merge of stored columns are encoded from it, on several
// cores when there are enough of them. The rows of the others are read again
// through ingestAdvance.
type ingestAhead struct {
	arena  []byte
	rows   []ingestAheadRow
	at     int // rows[at:] follow the head
	active bool

	// The source row that follows the last one read ahead.
	nextKey, nextValue []byte
	nextRemove, nextOK bool
	unchecked          bool // the rows are as the source gave them

	leaves []ingestAheadLeaf
	leaf   int // the next of leaves to place
}

type ingestAheadRow struct {
	key, keyEnd, valueEnd int
	remove                bool
}

// ingestAheadLeaf is one leaf with source rows in its range, and what merging
// them into its columns gave.
type ingestAheadLeaf struct {
	index    int // among the tablet's leaves
	leaf     structuralLeaf
	from, to int  // its rows
	partial  bool // the source has more rows for it
	outcome  ingestOutcome

	image                       []byte
	maxKey                      []byte
	overflow                    []storeio.PageRef // chains that lost their row
	inserted, replaced, deleted uint64
}

type ingestOutcome uint8

const (
	ingestNeedsRows ingestOutcome = iota // its rows have to be merged one by one
	ingestUnchanged
	ingestEmptied
	ingestMerged
)

// reset drops the rows and keeps the buffers.
func (a *ingestAhead) reset() {
	a.arena, a.rows, a.at, a.active = a.arena[:0], a.rows[:0], 0, false
	a.leaves, a.leaf = a.leaves[:0], 0
	a.nextKey, a.nextValue, a.nextRemove, a.nextOK = nil, nil, false, false
}

// oversized reports whether the buffers are too large to keep.
func (a *ingestAhead) oversized() bool {
	return cap(a.arena) > ingestAheadMaxBytes || cap(a.rows) > 8*storeio.CompactPrimaryStripeMaxRows
}

func (a *ingestAhead) key(row int) []byte {
	r := &a.rows[row]
	return a.arena[r.key:r.keyEnd:r.keyEnd]
}

func (a *ingestAhead) value(row int) []byte {
	r := &a.rows[row]
	return a.arena[r.keyEnd:r.valueEnd:r.valueEnd]
}

// addLeaf appends a leaf whose rows start at the end of a.rows.
func (a *ingestAhead) addLeaf(index int, leaf structuralLeaf) *ingestAheadLeaf {
	if len(a.leaves) == cap(a.leaves) {
		a.leaves = append(a.leaves, ingestAheadLeaf{})
	} else {
		a.leaves = a.leaves[:len(a.leaves)+1]
	}
	l := &a.leaves[len(a.leaves)-1]
	*l = ingestAheadLeaf{
		index: index, leaf: leaf, from: len(a.rows),
		image: l.image[:0], maxKey: l.maxKey[:0], overflow: l.overflow[:0],
	}
	return l
}

// aheadRow moves the head to the next row read ahead, or back to the source.
func (ws *ingestWorkspace) aheadRow() {
	a := &ws.ahead
	if a.at == len(a.rows) {
		ws.headKey, ws.headValue, ws.headRemove, ws.headOK = a.nextKey, a.nextValue, a.nextRemove, a.nextOK
		ws.headUnchecked = a.unchecked && !a.nextRemove
		a.active = false
		return
	}
	ws.headKey, ws.headValue = a.key(a.at), a.value(a.at)
	ws.headRemove, ws.headOK = a.rows[a.at].remove, true
	ws.headUnchecked = a.unchecked && !ws.headRemove
	a.at++
}

// ingestReadAhead reads the rows of the leaves from current[at] on and merges
// them into the leaves' columns. It does nothing for tables whose leaves need
// their rows.
func (c *Table) ingestReadAhead(
	ws *ingestWorkspace, current []structuralLeaf, at int, tabletUpper []byte,
) error {
	a := &ws.ahead
	if a.active || ws.pendingSpans() != 0 || ws.siblingOn || c.primaryExactActive() ||
		primarySlotGeometryMaintained(ws.state.root) ||
		!c.primaryUnifiedBuilder.MergesColumns() {
		return nil
	}
	a.reset()
	workers := cores.Count()
	most := max(1, min(workers*primaryFoldLeavesPerWorker, ingestLeavesPerGeneration-ws.leaves))
	for whole := true; whole && at < len(current) && len(a.leaves) < most && ws.headBefore(tabletUpper); at++ {
		upper := tabletUpper
		if at+1 < len(current) {
			upper = current[at+1].fence
		}
		if !ws.headBefore(upper) {
			continue
		}
		l := a.addLeaf(at, current[at])
		for ws.headBefore(upper) {
			if len(a.rows)-l.from == storeio.CompactPrimaryStripeMaxRows || len(a.arena) >= ingestAheadMaxBytes ||
				!ws.headRemove && !c.primaryOverflowValueIsInline(len(ws.headValue)) {
				l.partial, whole = true, false
				break
			}
			row := ingestAheadRow{key: len(a.arena), remove: ws.headRemove}
			a.arena = append(a.arena, ws.headKey...)
			row.keyEnd = len(a.arena)
			if !ws.headRemove {
				a.arena = append(a.arena, ws.headValue...)
			}
			row.valueEnd = len(a.arena)
			a.rows = append(a.rows, row)
			if err := c.ingestAdvance(ws, true); err != nil {
				return err
			}
		}
		l.to = len(a.rows)
	}
	if len(a.rows) == 0 {
		a.reset()
		return nil
	}
	a.nextKey, a.nextValue, a.nextRemove, a.nextOK = ws.headKey, ws.headValue, ws.headRemove, ws.headOK
	a.active, a.unchecked = true, !c.options.OpaqueValues && !ws.canonical
	ws.aheadRow()

	if ws.crew == nil && len(a.leaves) > 1 && workers > 1 {
		var err error
		if ws.crew, err = c.startPrimaryCrew(workers); err != nil {
			return err
		}
	}
	if ws.crew == nil || len(a.leaves) == 1 {
		lane := primaryFoldLane{
			page: c.primaryLeafScratch, builder: c.primaryUnifiedBuilder,
			changes: ws.changes[:0], index: c.schemaIndexScratch[:0], documents: c.primaryUnifiedCanonical[:0],
		}
		for i := range a.leaves {
			c.ingestMergeColumns(ws, &lane, &a.leaves[i])
		}
		clear(lane.changes)
		ws.changes = lane.changes[:0]
		c.schemaIndexScratch, c.primaryUnifiedCanonical = lane.index, lane.documents[:0]
		return nil
	}
	ws.crew.each(len(a.leaves), func(lane *primaryFoldLane, i int) {
		c.ingestMergeColumns(ws, lane, &a.leaves[i])
	})
	return nil
}

// ingestCheckAhead is ingestCheckHead for a goroutine that merges a leaf. ok is
// false when the document is for the writer to check, which also reports what
// is wrong with it. The document it returns is valid until the lane's next
// leaf.
func (c *Table) ingestCheckAhead(lane *primaryFoldLane, value []byte) (canonical []byte, ok bool) {
	if value[0] != '{' {
		return nil, false
	}
	if schema := c.options.Table.Schema; schema != nil {
		if cap(lane.index) < len(value)+2 {
			lane.index = make([]vibejson.IndexEntry, 0, 2*len(value)+64)
		}
		index, err := vibejson.BuildIndexOptions(value, lane.index[:0], c.options.Table.IndexOptions)
		if err != nil || schema.ValidateIndex(index) != nil {
			return nil, false
		}
	}
	depth := c.options.Table.IndexOptions.MaxDepth
	if depth <= 0 || depth > asciiCanonMaxDepth {
		depth = asciiCanonMaxDepth
	}
	start := len(lane.documents)
	lane.documents = slices.Grow(lane.documents, len(value))
	out, canon, ok := tryCanonicalizeASCIIObject(lane.documents[start:start:cap(lane.documents)], value, depth)
	if !ok {
		return nil, false
	}
	if canon {
		return value, true
	}
	if len(out) > c.options.MaxDocumentBytes || !c.primaryOverflowValueIsInline(len(out)) ||
		len(out) > cap(lane.documents)-start {
		return nil, false
	}
	lane.documents = lane.documents[:start+len(out)]
	return out, true
}

// ingestMergeColumns merges l's rows into its leaf's stored columns, so rows
// that don't change are neither rendered nor parsed. It only reads ws. A leaf
// it can't merge, or fails to, keeps its outcome: the writer merges its rows
// and reports what is wrong.
func (c *Table) ingestMergeColumns(ws *ingestWorkspace, lane *primaryFoldLane, l *ingestAheadLeaf) {
	if l.partial {
		return
	}
	lease, err := c.cache.Acquire(l.leaf.ref)
	if err != nil {
		return
	}
	defer lease.Release()
	stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(lease.Header(), lease.Payload(), c.storeID, l.leaf.bucket)
	if !ok || stripe.Len() == 0 || !storeio.CanMergeCompactPrimaryStripe(&stripe, lane.builder) {
		return
	}
	a := &ws.ahead
	lane.changes, lane.documents = lane.changes[:0], lane.documents[:0]
	for row := l.from; row < l.to; row++ {
		key, remove := a.key(row), a.rows[row].remove
		rank, found := stripe.FindKey(key)
		if !found && remove {
			continue
		}
		change := storeio.CompactPrimaryChange{Key: key, Remove: remove}
		if !remove {
			value := a.value(row)
			if a.unchecked {
				if value, ok = c.ingestCheckAhead(lane, value); !ok {
					return
				}
			}
			change.Value.Inline = value
		}
		lane.changes = append(lane.changes, change)
		if !found {
			l.inserted++
			continue
		}
		if ref, overflow := stripe.OverflowRef(rank); overflow {
			l.overflow = append(l.overflow, ref)
		}
		if remove {
			l.deleted++
			continue
		}
		l.replaced++
	}
	rows := stripe.Len() + int(l.inserted) - int(l.deleted)
	switch {
	case len(lane.changes) == 0:
		if l.maxKey, ok = stripe.AppendKey(l.maxKey, stripe.Len()-1); ok {
			l.outcome = ingestUnchanged
		}
		return
	case rows == 0:
		l.outcome = ingestEmptied
		return
	case l.inserted != 0 && rows > ws.rows:
		return // a leaf that grows is cut to the table's leaf size
	}
	header := storeio.CommonPrimaryLeafHeader{StoreID: c.storeID, Generation: ws.generation, Bucket: l.leaf.bucket}
	if l.inserted == 0 && l.deleted == 0 {
		image, n, patched, err := storeio.TryPatchCompactLeafInPlace(lane.page, header, &stripe, lane.changes, lane.builder)
		if err != nil {
			return
		}
		if patched && n == rows {
			if l.maxKey, ok = stripe.AppendKey(l.maxKey, rows-1); ok {
				l.image, l.outcome = append(l.image, image...), ingestMerged
			}
			return
		}
	}
	image, n, err := storeio.MergeCompactPrimaryStripe(
		lane.page, header, &stripe, lane.changes, storeio.CompactPrimaryStripeMaxRows, lane.builder,
	)
	if err != nil || n != rows {
		return
	}
	l.image, l.outcome = append(l.image, image...), ingestMerged
	l.maxKey = append(l.maxKey, lane.builder.MergedKey(rows-1)...)
}

// ingestPlaceAhead puts the leaf current[at] in the tablet if its merge is
// ready.
func (c *Table) ingestPlaceAhead(ws *ingestWorkspace, at int) (placed bool, err error) {
	a := &ws.ahead
	if a.leaf == len(a.leaves) || a.leaves[a.leaf].index != at {
		return false, nil
	}
	l := &a.leaves[a.leaf]
	a.leaf++
	if l.outcome == ingestNeedsRows {
		return false, nil
	}
	a.at = l.to
	ws.aheadRow()
	ws.nextFence, ws.firstOut = nil, false
	leaf := l.leaf.routerLeaf()
	if l.outcome != ingestUnchanged {
		bounds := storeio.CommonPrimaryLeafBounds{
			FileEnd: ws.state.fileEnd, NextLogicalID: ws.state.root.NextLogicalID,
			AllocationQuantum: uint32(c.options.PageSize),
		}
		for _, head := range l.overflow {
			if ws.overflow, err = c.collectPrimaryOverflowExtents(ws.overflow[:0], head, bounds); err != nil {
				return false, err
			}
			ws.retired = append(ws.retired, ws.overflow...)
		}
		ws.retired = append(ws.retired, l.leaf.ref)
		ws.stats.LeavesRewritten++
		ws.stats.Inserted += l.inserted
		ws.stats.Replaced += l.replaced
		ws.stats.Deleted += l.deleted
		ws.delta += int64(l.inserted) - int64(l.deleted)
	}
	switch l.outcome {
	case ingestEmptied:
		ws.used[l.leaf.localID>>6] &^= 1 << (l.leaf.localID & 63)
		return true, nil
	case ingestMerged:
		if leaf.Ref, err = c.stageStructuralLeaf(ws.tx, l.leaf.bucket, l.image); err != nil {
			return false, err
		}
		leaf.Zone = storeio.BucketZone{}
		ws.leaves++
		ws.stats.LeavesWritten++
	}
	ws.final = append(ws.final, leaf)
	ws.prevMax = append(ws.prevMax[:0], l.maxKey...)
	return true, nil
}
