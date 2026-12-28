package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// ingestLeaf merges the source rows below upper into leaf. It reports stop
// when the step's leaf budget ran out inside the leaf's range.
func (c *Table) ingestLeaf(
	ws *ingestWorkspace, leaf structuralLeaf, tabletFirst bool, upper []byte,
) (stop bool, err error) {
	lease, err := c.cache.Acquire(leaf.ref)
	if err != nil {
		return false, err
	}
	stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
		lease.Header(), lease.Payload(), c.storeID, leaf.bucket,
	)
	if !ok {
		lease.Release()
		return false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	rows := stripe.Len()
	var maxKey []byte
	if rows != 0 {
		maxKey, ok = stripe.AppendKey(ws.maxKey[:0], rows-1)
		ws.maxKey = maxKey
		if !ok {
			lease.Release()
			return false, storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	// Rows carried from the previous step always lie past this leaf's last
	// key. A full leaf whose range only receives rows past its last key is
	// kept, and the rows start new leaves after it.
	carried := ws.pendingSpans() != 0
	full := rows*2 >= ws.rows ||
		leaf.ref.Length >= ingestFullLeafBytes
	if carried || rows != 0 && full && bytes.Compare(ws.headKey, maxKey) > 0 {
		lease.Release()
		ws.final = append(ws.final, leaf.routerLeaf())
		ws.prevMax = append(ws.prevMax[:0], maxKey...)
		ws.nextFence, ws.firstOut = nil, false
		return c.ingestAppendRange(ws, upper)
	}
	bounds := storeio.CommonPrimaryLeafBounds{
		FileEnd: ws.state.fileEnd, NextLogicalID: ws.state.root.NextLogicalID,
		AllocationQuantum: uint32(c.options.PageSize),
	}
	if c.primaryExactActive() {
		// The leaf's postings leave with it; the first output leaf, which
		// takes over its identity, contributes the new ones.
		if err := c.captureStructuralOldLocked(leaf.bucket, lease.Page(), bounds); err != nil {
			lease.Release()
			return false, err
		}
		c.recordStructuralRemovedBucketLocked(leaf.bucket)
	}
	old, err := stripe.RenderRecordsWithScratch(c.primaryLeafMutationScratch)
	lease.Release()
	if err != nil {
		return false, err
	}
	if len(old) != 0 {
		ws.hasBulkShape = false
	}
	ws.stats.LeavesRewritten++
	ws.retired = append(ws.retired, leaf.ref)
	// The first output leaf takes over the leaf's identity and fence.
	ws.used[leaf.localID>>6] &^= 1 << (leaf.localID & 63)
	ws.nextFence, ws.firstOut = leaf.fence, true
	if tabletFirst {
		ws.nextFence = nil
	}
	oi := 0
	for {
		in := ws.headBefore(upper)
		if oi < len(old) && (!in || bytes.Compare(old[oi].Key, ws.headKey) < 0) {
			if err := ws.appendRow(old[oi].Key, old[oi].Value); err != nil {
				return false, err
			}
			oi++
		} else if !in {
			break
		} else {
			replaced := oi < len(old) && bytes.Equal(old[oi].Key, ws.headKey)
			if replaced {
				if old[oi].Value.IsOverflow() {
					refs, err := c.collectPrimaryOverflowExtents(
						ws.overflow[:0], old[oi].Value.Overflow, bounds,
					)
					if err != nil {
						return false, err
					}
					ws.overflow = refs
					ws.retired = append(ws.retired, refs...)
				}
				oi++
			}
			switch {
			case ws.headRemove && replaced:
				ws.stats.Deleted++
				ws.delta--
			case ws.headRemove:
			default:
				if replaced {
					ws.stats.Replaced++
				} else {
					ws.stats.Inserted++
					ws.delta++
				}
				if err := c.ingestAppendHead(ws); err != nil {
					return false, err
				}
			}
			if err := c.ingestAdvance(ws, true); err != nil {
				return false, err
			}
		}
		if err := c.ingestCut(ws, false); err != nil {
			return false, err
		}
		if ws.leaves >= ingestLeavesPerGeneration && !ws.ahead.active && ws.headBefore(upper) {
			if oi < len(old) {
				// Rows of this leaf remain: close the window, then keep
				// them as one leaf. They fit, being a subset of one leaf.
				if err := c.ingestCut(ws, true); err != nil {
					return false, err
				}
				next := old[oi].Key
				if bytes.Compare(ws.headKey, next) < 0 {
					next = ws.headKey
				}
				if err := ws.setFence(next); err != nil {
					return false, err
				}
				for ; oi < len(old); oi++ {
					if err := ws.appendRow(old[oi].Key, old[oi].Value); err != nil {
						return false, err
					}
				}
				if err := c.ingestCut(ws, true); err != nil {
					return false, err
				}
				// The remainder's range must route the next row to it.
				return true, nil
			}
			// Only source rows remain past this leaf's old rows. The window
			// may still hold old rows, so write it out; the next step starts
			// after the leaf just written.
			return true, c.ingestCut(ws, true)
		}
	}
	if n := ws.pendingSpans(); n > 0 && n <= ws.rows {
		// The full merged leaf fits inside one target window: probe its exact
		// row count first instead of bisecting from the previous leaf's hint.
		ws.hint = n
	}
	return false, c.ingestCut(ws, true)
}

// ingestAppendRange writes source rows below upper as new leaves after the
// current position.
func (c *Table) ingestAppendRange(ws *ingestWorkspace, upper []byte) (bool, error) {
	for ws.headBefore(upper) {
		if ws.headRemove {
			// Deleting a key past the leaf's last key changes nothing.
		} else {
			ws.stats.Inserted++
			ws.delta++
			if err := c.ingestAppendHead(ws); err != nil {
				return false, err
			}
		}
		if err := c.ingestAdvance(ws, true); err != nil {
			return false, err
		}
		if err := c.ingestCut(ws, false); err != nil {
			return false, err
		}
		if ws.leaves >= ingestLeavesPerGeneration && !ws.ahead.active && ws.headBefore(upper) {
			return true, nil
		}
	}
	if n := ws.pendingSpans(); n > 0 && n <= ws.rows {
		// The full merged leaf fits inside one target window: probe its exact
		// row count first instead of bisecting from the previous leaf's hint.
		ws.hint = n
	}
	return false, c.ingestCut(ws, true)
}

// ingestAppendHead appends the head row to the window, staging its overflow
// chain when it does not fit inline.
func (c *Table) ingestAppendHead(ws *ingestWorkspace) error {
	if err := c.ingestCheckHead(ws); err != nil {
		return err
	}
	if c.primaryOverflowValueIsInline(len(ws.headValue)) {
		if ws.hasBulkShape {
			if len(ws.bulkHeadLens) == ws.bulkHoles {
				if ws.holeHead > 0 && len(ws.bulkHoleLens)+ws.bulkHoles > cap(ws.bulkHoleLens) {
					ws.compactWindow()
				}
				ws.bulkHoleLens = append(ws.bulkHoleLens, ws.bulkHeadLens...)
			} else {
				ws.hasBulkShape = false
			}
		}
		return ws.appendRow(ws.headKey, storeio.CommonPrimaryLeafValue{Inline: ws.headValue})
	}
	ws.hasBulkShape = false
	head, err := c.stagePrimaryOverflowChain(ws.tx, ws.headValue, ws.generation)
	if err != nil {
		return err
	}
	return ws.appendRow(ws.headKey, storeio.CommonPrimaryLeafValue{Overflow: head})
}

func (ws *ingestWorkspace) pendingSpans() int {
	return len(ws.spans) - ws.spanHead
}

func (ws *ingestWorkspace) firstSpan() ingestRowSpan {
	return ws.spans[ws.spanHead]
}

func (ws *ingestWorkspace) compactWindow() {
	if ws.spanHead == 0 && ws.arenaHead == 0 && ws.holeHead == 0 {
		return
	}
	if ws.spanHead >= len(ws.spans) {
		ws.spans, ws.arena = ws.spans[:0], ws.arena[:0]
		ws.bulkHoleLens = ws.bulkHoleLens[:0]
		ws.spanHead, ws.arenaHead, ws.holeHead = 0, 0, 0
		return
	}
	base := ws.arenaHead
	if base > 0 {
		copy(ws.arena, ws.arena[base:])
		ws.arena = ws.arena[:len(ws.arena)-base]
	}
	if ws.spanHead > 0 {
		copy(ws.spans, ws.spans[ws.spanHead:])
		ws.spans = ws.spans[:len(ws.spans)-ws.spanHead]
	}
	if base > 0 {
		for i := range ws.spans {
			s := &ws.spans[i]
			s.keyStart -= base
			s.keyEnd -= base
			s.valueStart -= base
			s.valueEnd -= base
		}
	}
	if ws.holeHead > 0 {
		if ws.holeHead >= len(ws.bulkHoleLens) {
			ws.bulkHoleLens = ws.bulkHoleLens[:0]
		} else {
			copy(ws.bulkHoleLens, ws.bulkHoleLens[ws.holeHead:])
			ws.bulkHoleLens = ws.bulkHoleLens[:len(ws.bulkHoleLens)-ws.holeHead]
		}
	}
	ws.spanHead, ws.arenaHead, ws.holeHead = 0, 0, 0
}

func (ws *ingestWorkspace) appendRow(key []byte, value storeio.CommonPrimaryLeafValue) error {
	if (ws.arenaHead > 0 && len(ws.arena)+len(key)+len(value.Inline) > cap(ws.arena)) ||
		(ws.spanHead > 0 && len(ws.spans) == cap(ws.spans)) {
		ws.compactWindow()
	}
	span := ingestRowSpan{keyStart: len(ws.arena)}
	ws.arena = append(ws.arena, key...)
	span.keyEnd = len(ws.arena)
	span.valueStart = span.keyEnd
	ws.arena = append(ws.arena, value.Inline...)
	span.valueEnd = len(ws.arena)
	span.overflow = value.Overflow
	ws.spans = append(ws.spans, span)
	return nil
}

// setFence fixes the fence of the next output leaf as the shortest separator
// between the previous leaf's last key and next.
func (ws *ingestWorkspace) setFence(next []byte) error {
	at := len(ws.fences)
	if cap(ws.fences)-at < len(next) {
		return storeio.ErrInvalidWrite
	}
	fence, err := storeio.ShortestPrimaryFence(ws.fences[at:at+len(next)], ws.prevMax, next)
	if err != nil {
		return err
	}
	ws.fences = ws.fences[:at+len(fence)]
	ws.nextFence, ws.firstOut = fence, false
	return nil
}

// windowBytes is the raw size of the pending rows.
func (ws *ingestWorkspace) windowBytes() int {
	return (len(ws.arena) - ws.arenaHead) + (len(ws.spans)-ws.spanHead)*storeio.PageRefSize
}

// ingestCut emits full leaves from the window, or every pending row when
// final is set.
func (c *Table) ingestCut(ws *ingestWorkspace, final bool) error {
	for ws.pendingSpans() != 0 {
		spans := ws.spans[ws.spanHead:]
		if !final && len(spans) < ws.rows &&
			(ws.windowBytes() < 4*storeio.CommonPrimaryLeafMaxExtentBytes || len(spans) < ws.probeAt) {
			return nil
		}
		if !final && ws.rows <= storeio.CommonPrimaryLeafWideSlots && len(spans) < ws.rows*2 &&
			ws.windowBytes() < 8*storeio.CommonPrimaryLeafMaxExtentBytes {
			// Hold up to two target leaves so a single overflow row splits
			// evenly instead of emitting a tiny trailing splinter leaf.
			return nil
		}
		window := min(len(spans), ws.rows)
		hint := ws.hint
		if final && ws.rows <= storeio.CommonPrimaryLeafWideSlots &&
			len(spans) > ws.rows && len(spans) <= ws.rows*2 {
			// Split a 1-to-2 leaf remainder evenly so incremental random-PK
			// merges keep B-tree fill balanced at 50%-100% instead of creating
			// (ws.rows, 1) splinter leaves.
			window = len(spans) / 2
			hint = window
		}
		if cap(ws.records) < window {
			ws.records = make([]storeio.CommonPrimaryLeafRecord, window)
		} else {
			ws.records = ws.records[:window]
		}
		arena := ws.arena
		records := ws.records
		for i := range window {
			s := spans[i]
			var inline []byte
			if s.overflow == (storeio.PageRef{}) {
				inline = arena[s.valueStart:s.valueEnd:s.valueEnd]
			}
			records[i] = storeio.CommonPrimaryLeafRecord{
				Key: arena[s.keyStart:s.keyEnd:s.keyEnd],
				Value: storeio.CommonPrimaryLeafValue{
					Inline:   inline,
					Overflow: s.overflow,
				},
				Slot: uint8(i),
			}
		}
		holes := ws.bulkHoleLens[ws.holeHead:]
		if ws.hasBulkShape && len(holes) >= window*ws.bulkHoles {
			c.primaryUnifiedBuilder.SetBulkFixedSchema(ws.bulkHoles, ws.bulkStaticBytes, ws.bulkSegLens, holes)
		} else {
			c.primaryUnifiedBuilder.SetBulkFixedSchema(0, 0, nil, nil)
		}
		n, payload, err := storeio.FitCompactPrimaryStripePrefix(ws.records, c.primaryUnifiedBuilder, hint)
		c.primaryUnifiedBuilder.SetBulkFixedSchema(0, 0, nil, nil)
		if err != nil {
			return err
		}
		if n == window && !final && window < ws.rows {
			// Everything fits: wait for more rows unless the window is
			// already as large as a leaf can be.
			if ws.windowBytes() < 16*storeio.CommonPrimaryLeafMaxExtentBytes {
				// Probe again only once the window has grown by half, so
				// a compressible run costs O(rows) probes, not O(rows^2).
				ws.probeAt = window + window/2
				return nil
			}
		}
		// The fit's payload belongs only to its exact prefix. A shorter
		// retry must encode its own rows.
		for {
			err := c.ingestEmit(ws, records[:n], payload, records[0].Key, records[n-1].Key)
			payload = nil
			if err == nil {
				break
			}
			// The probe measured the prefix inside a larger window; the
			// final encode of the prefix alone can differ by a row.
			if !errors.Is(err, storeio.ErrCommonPrimaryLeafFull) || n < 2 {
				return err
			}
			n--
		}
		ws.hint, ws.probeAt = n, 0
		ws.shift(n)
	}
	return nil
}

// shift drops the first n pending rows in O(1) by advancing cursor heads.
// Backing buffers are compacted lazily only when an append would otherwise grow.
func (ws *ingestWorkspace) shift(n int) {
	if n <= 0 {
		return
	}
	rem := len(ws.spans) - ws.spanHead - n
	if rem <= 0 {
		ws.spans, ws.arena = ws.spans[:0], ws.arena[:0]
		ws.bulkHoleLens = ws.bulkHoleLens[:0]
		ws.spanHead, ws.arenaHead, ws.holeHead = 0, 0, 0
		return
	}
	ws.spanHead += n
	ws.arenaHead = ws.spans[ws.spanHead].keyStart
	if ws.hasBulkShape {
		off := ws.holeHead + n*ws.bulkHoles
		if off >= len(ws.bulkHoleLens) {
			ws.bulkHoleLens = ws.bulkHoleLens[:0]
			ws.holeHead = 0
		} else {
			ws.holeHead = off
		}
	}
}

// ingestEmit places one leaf in the tablet or in its new right sibling.
// Typed input supplies an encoded payload and key bounds without materializing
// rows. Sorted input can also reuse the final probe's encoded payload.
func (c *Table) ingestEmit(
	ws *ingestWorkspace, rows []storeio.CommonPrimaryLeafRecord, payload, first, last []byte,
) error {
	if ws.nextFence == nil && !ws.firstOut {
		if err := ws.setFence(first); err != nil {
			return err
		}
	}
	fence := ws.nextFence
	inTablet := len(ws.final) + ws.keep
	var tablet uint32
	var local uint16
	switch {
	case !ws.siblingOn && ws.hasRoom(inTablet):
		id, ok := ws.freeLocal()
		if !ok {
			if rows == nil {
				return ErrPrimaryMacroSplitRequired
			}
			return errIngestTabletFull{from: ws.cur + 1}
		}
		tablet, local = ws.tabletID, id
	case ws.keep != 0 && !ws.siblingOn:
		// Leaves remain right of the splice: move them out first.
		return errIngestTabletFull{from: ws.cur + 1}
	default:
		if !ws.siblingOn {
			if c.primaryNextTabletID >= storeio.TabletLocalIdentityTabletCount {
				c.primaryMacroSplitRequired.Add(1)
				return ErrPrimaryMacroSplitRequired
			}
			if len(fence) == 0 {
				// A sibling needs a floor inside this tablet's range.
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			ws.siblingOn, ws.siblingID = true, c.primaryNextTabletID
			ws.siblingFlr, fence = fence, nil
		}
		tablet, local = ws.siblingID, uint16(len(ws.sibling))
	}
	bucketU, ok := storeio.MakeTabletLocalIdentityBucket(tablet, uint32(local))
	if !ok {
		return ErrPrimaryMacroSplitRequired
	}
	ref, err := c.ingestEncode(ws, storeio.BucketID(bucketU), rows, payload)
	if err != nil {
		if !ws.siblingOn {
			ws.used[local>>6] &^= 1 << (local & 63)
		}
		return err
	}
	leaf := storeio.SegmentedTabletRouterLeaf{LocalID: local, Fence: fence, Ref: ref}
	if ws.siblingOn {
		ws.sibling = append(ws.sibling, leaf)
	} else {
		ws.final = append(ws.final, leaf)
	}
	ws.leaves++
	ws.stats.LeavesWritten++
	ws.prevMax = append(ws.prevMax[:0], last...)
	ws.nextFence, ws.firstOut = nil, false
	return nil
}

func (ws *ingestWorkspace) freeLocal() (uint16, bool) {
	for w := range ws.used {
		if free := ^ws.used[w]; free != 0 {
			b := bits.TrailingZeros64(free)
			ws.used[w] |= uint64(1) << b
			return uint16(w*64 + b), true
		}
	}
	return 0, false
}

// ingestEncode stages a fitted payload or encodes rows when no payload is
// available. If both are nil, the output is an empty leaf.
func (c *Table) ingestEncode(
	ws *ingestWorkspace, bucket storeio.BucketID,
	rows []storeio.CommonPrimaryLeafRecord, payload []byte,
) (storeio.PageRef, error) {
	if payload != nil {
		need := storeio.PageHeaderSize + len(payload) + storeio.PageTrailerSize
		extent := storeio.CompactPrimaryStripeExtentClass(need)
		if extent > storeio.CommonPrimaryLeafMaxExtentBytes {
			return storeio.PageRef{}, storeio.ErrCommonPrimaryLeafFull
		}
		logicalID, ok := storeio.CommonPrimaryLeafLogicalID(bucket)
		if !ok {
			return storeio.PageRef{}, storeio.ErrCommonPrimaryLeafCorrupt
		}
		page, err := ws.tx.Allocate(storeio.PagePrimaryLeaf, uint32(extent), logicalID)
		if err != nil {
			return storeio.PageRef{}, err
		}
		image, err := storeio.EncodeCompactPrimaryStripeImage(page.Bytes(),
			storeio.CommonPrimaryLeafHeader{StoreID: c.storeID, Generation: ws.generation, Bucket: bucket},
			payload)
		if err != nil {
			return storeio.PageRef{}, err
		}
		if err := c.accumulateStructuralLeafLocked(bucket, image, storeio.CommonPrimaryLeafBounds{
			FileEnd: ws.tx.FileEnd(), NextLogicalID: ws.tx.NextLogicalID(),
			AllocationQuantum: uint32(c.options.PageSize),
		}); err != nil {
			return storeio.PageRef{}, err
		}
		if err := page.Stage(); err != nil {
			return storeio.PageRef{}, err
		}
		return page.Ref(), nil
	}
	ref, err := c.encodeStructuralLeafExact(ws.tx, ws.generation, bucket, rows, true)
	if err != nil && !errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
		return storeio.PageRef{}, fmt.Errorf("vibedb: ingest leaf: %w", err)
	}
	return ref, err
}

// ingestMoveTabletSuffix moves the leaves of the next key's tablet from
// index from onward into new right sibling tablets, a bounded step at a time
// from the right end. Pages are copied under their new identity; rows are
// not decoded.
func (c *Table) ingestMoveTabletSuffix(ws *ingestWorkspace, from int) error {
	if from < 1 {
		from = 1
	}
	moved := false
	for {
		state := c.state.Load()
		if state == nil {
			return ErrClosed
		}
		first := ws.headKey
		if ws.pendingSpans() != 0 {
			s := ws.firstSpan()
			first = ws.arena[s.keyStart:s.keyEnd]
		}
		route, err := c.currentPrimaryResidentRoute(state, first)
		if err != nil {
			return err
		}
		var path filePrimaryMutationPath
		if err := c.acquirePrimaryRoutingPath(&path, state, first, route); err != nil {
			return err
		}
		current, err := c.enumeratePathTabletLeaves(&path)
		if err != nil {
			path.Release()
			return err
		}
		if path.directLeaf {
			path.Release()
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		if len(current) <= from {
			// Nothing right of the splice to move: the step cannot fail
			// for lack of room again, so a second failure is corruption.
			path.Release()
			if moved {
				return nil
			}
			return fmt.Errorf("%w: ingest tablet of %d leaves has nothing to move from %d",
				storeio.ErrSegmentedTabletRouterCorrupt, len(current), from)
		}
		if c.primaryNextTabletID >= storeio.TabletLocalIdentityTabletCount {
			path.Release()
			c.primaryMacroSplitRequired.Add(1)
			return ErrPrimaryMacroSplitRequired
		}
		moveAt := max(from, len(current)-ingestMoveLeavesPerGeneration)
		siblingID := c.primaryNextTabletID
		generation := state.root.Generation + 1
		err = c.commitPrimaryStructural(state, &path, structuralIngest,
			func(tx *storeio.WriteTransaction) (
				[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
				*primaryLocalizedLeafSplit, error,
			) {
				ws.final, ws.sibling, ws.retired = ws.final[:0], ws.sibling[:0], ws.retired[:0]
				for i := 0; i < moveAt; i++ {
					ws.final = append(ws.final, current[i].routerLeaf())
				}
				for rank, source := range current[moveAt:] {
					bucketU, ok := storeio.MakeTabletLocalIdentityBucket(siblingID, uint32(rank))
					logicalID, lok := storeio.CommonPrimaryLeafLogicalID(storeio.BucketID(bucketU))
					if !ok || !lok {
						return nil, nil, nil, ErrPrimaryMacroSplitRequired
					}
					lease, err := c.cache.Acquire(source.ref)
					if err != nil {
						return nil, nil, nil, err
					}
					bounds := storeio.CommonPrimaryLeafBounds{
						FileEnd: tx.FileEnd(), NextLogicalID: tx.NextLogicalID(),
						AllocationQuantum: uint32(c.options.PageSize),
					}
					if c.primaryExactActive() {
						// Postings name the bucket: they move with the leaf.
						if err := c.captureStructuralOldLocked(source.bucket, lease.Page(), bounds); err != nil {
							lease.Release()
							return nil, nil, nil, err
						}
						c.recordStructuralRemovedBucketLocked(source.bucket)
						c.structuralExactOldReady = true
					}
					page, err := tx.Allocate(storeio.PagePrimaryLeaf, source.ref.Length, logicalID)
					if err == nil {
						_, err = storeio.RebucketCompactPrimaryLeaf(
							page.Bytes(), lease.Page(), generation, storeio.BucketID(bucketU),
						)
					}
					lease.Release()
					if err == nil {
						err = c.accumulateStructuralLeafLocked(storeio.BucketID(bucketU), page.Bytes(), bounds)
					}
					if err == nil {
						err = page.Stage()
					}
					if err != nil {
						return nil, nil, nil, err
					}
					var fence []byte
					if rank != 0 {
						fence = source.fence
					}
					ws.sibling = append(ws.sibling, storeio.SegmentedTabletRouterLeaf{
						LocalID: uint16(rank), Fence: fence, Ref: page.Ref(), Zone: source.zone,
					})
					ws.retired = append(ws.retired, source.ref)
					ws.stats.LeavesMoved++
				}
				return ws.final, ws.retired, &primaryLocalizedLeafSplit{
					macro: &primaryMacroTabletSplit{
						tabletID: siblingID, floor: current[moveAt].fence, leaves: ws.sibling,
					},
				}, nil
			})
		path.Release()
		if err != nil {
			return err
		}
		ws.stats.Generations++
		moved = true
		if moveAt == from {
			return nil
		}
	}
}
