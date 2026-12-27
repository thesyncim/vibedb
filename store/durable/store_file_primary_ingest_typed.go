package durable

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// ingestTyped loads a strictly ascending typed column stream directly into an
// empty table as standard single-shape VCS1 compact primary leaves, bypassing
// per-row JSON formatting, arena copies, and schema reparsing.
func (c *Table) ingestTyped(src *CopyTypedIngestSource) (stats IngestStats, err error) {
	if src.RowCount <= 0 {
		return IngestStats{}, nil
	}
	if len(src.QuotedKeys) == 0 || src.Window == nil || src.KeyAt == nil {
		return IngestStats{}, storeio.ErrInvalidWrite
	}
	if err := c.rejectCheckpointGroupOwner(); err != nil {
		return IngestStats{}, err
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if err := c.ingestSupportedLocked(); err != nil {
		return IngestStats{}, err
	}
	if failure := c.PersistenceError(); failure != nil {
		return IngestStats{}, failure
	}
	if c.primaryExactActive() {
		return IngestStats{}, ErrIngestUnsupported
	}
	if err := c.flushPendingForStructural(); err != nil {
		return IngestStats{}, err
	}
	if !c.IsEmpty() {
		return IngestStats{}, ErrIngestUnsupported
	}
	ws := getIngestWorkspace()
	winCols := ws.typedWin[:0]
	defer func() {
		ws.typedWin = winCols[:0]
		putIngestWorkspace(ws)
	}()
	ws.stats = IngestStats{}
	ws.hint = 0
	ws.limit, ws.keep = ingestTabletLeafLimit, 0
	ws.rows = storeio.CompactPrimaryStripeMaxRows
	if primarySlotGeometryMaintained(c.state.Load().root) {
		ws.rows = storeio.CommonPrimaryLeafWideSlots
	}
	ws.prevMax = ws.prevMax[:0]
	ws.lastKey = ws.lastKey[:0]

	enc := &ws.typedEnc
	if err := enc.Reset(src.QuotedKeys); err != nil {
		return IngestStats{}, err
	}

	var firstKeyBuf, lastKeyBuf, savedPrevMax []byte

	c.ingestDeferFlush = c.redoOwned
	defer func() {
		c.ingestDeferFlush = false
		if c.redoOwned && ws.stats.Generations != 0 {
			err = errors.Join(err, c.flushPublishedPhysicalLocked())
		}
	}()

	pos := 0
	firstLeafOverall := true
	flushed := false
	for pos < src.RowCount {
		savedPos := pos
		savedStats := ws.stats
		savedPrevMax = append(savedPrevMax[:0], ws.prevMax...)
		savedFirstOverall := firstLeafOverall

		state := c.state.Load()
		if state == nil {
			return ws.stats, ErrClosed
		}
		firstKeyBuf = src.KeyAt(firstKeyBuf[:0], pos)
		if len(firstKeyBuf) == 0 || len(firstKeyBuf) > c.options.MaxKeyBytes ||
			len(firstKeyBuf) > storeio.CommonPrimaryLeafMaxKeyBytes {
			return ws.stats, ErrKeyTooLarge
		}
		if pos > 0 && bytes.Compare(ws.prevMax, firstKeyBuf) >= 0 {
			return ws.stats, ErrIngestOrder
		}
		route, err := c.currentPrimaryResidentRoute(state, firstKeyBuf)
		if err != nil {
			return ws.stats, err
		}
		var path filePrimaryMutationPath
		if err := c.acquirePrimaryRoutingPath(&path, state, firstKeyBuf, route); err != nil {
			return ws.stats, err
		}
		current, err := c.enumeratePathTabletLeaves(&path)
		if err != nil {
			path.Release()
			return ws.stats, err
		}
		start := structuralIndexOfBucket(current, route.Bucket)
		if start < 0 {
			path.Release()
			return ws.stats, storeio.ErrSegmentedTabletRouterCorrupt
		}
		tabletID, _, _ := storeio.SplitTabletLocalIdentityBucket(uint32(route.Bucket))
		ws.state, ws.tabletID = state, tabletID

		stepRows := 0
		commitErr := c.commitPrimaryStructural(
			state, &path, structuralIngest,
			func(tx *storeio.WriteTransaction) (
				[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
				*primaryLocalizedLeafSplit, error,
			) {
				ws.tx = tx
				defer func() { ws.tx = nil }()
				ws.final, ws.sibling, ws.retired = ws.final[:0], ws.sibling[:0], ws.retired[:0]
				if cap(ws.fences) < (ingestLeavesPerGeneration+8)*storeio.CommonPrimaryLeafMaxKeyBytes {
					ws.fences = make([]byte, 0, (ingestLeavesPerGeneration+8)*storeio.CommonPrimaryLeafMaxKeyBytes)
				}
				ws.fences = ws.fences[:0]
				ws.siblingOn, ws.siblingFlr = false, nil
				ws.leaves, ws.delta = 0, 0
				ws.generation = state.root.Generation + 1
				clear(ws.used[:])
				for i := range current {
					id := current[i].localID
					ws.used[id>>6] |= 1 << (id & 63)
				}
				for i := 0; i < start; i++ {
					ws.final = append(ws.final, current[i].routerLeaf())
				}
				if firstLeafOverall {
					// First output leaf replaces the initial empty leaf identity.
					ws.retired = append(ws.retired, current[start].ref)
					ws.used[current[start].localID>>6] &^= 1 << (current[start].localID & 63)
					ws.nextFence, ws.firstOut = nil, true
					ws.stats.LeavesRewritten++
					start++
				} else {
					// Append past the existing full rightmost leaf.
					ws.final = append(ws.final, current[start].routerLeaf())
					ws.nextFence, ws.firstOut = nil, false
				}
				c.structuralExactOldReady = false
				for pos < src.RowCount && ws.leaves < ingestLeavesPerGeneration {
					rem := src.RowCount - pos
					maxWin := min(rem, ws.rows)
					winCols = src.Window(pos, maxWin, winCols)
					basePos := pos
					n, payload, extent, fitErr := enc.FitLeaf(
						func(dst []byte, relIdx int) []byte {
							return src.KeyAt(dst, basePos+relIdx)
						},
						winCols, 0, rem, ws.rows,
					)
					if fitErr != nil {
						return nil, nil, nil, fitErr
					}
					firstKeyBuf = src.KeyAt(firstKeyBuf[:0], pos)
					lastKeyBuf = src.KeyAt(lastKeyBuf[:0], pos+n-1)
					if len(firstKeyBuf) == 0 || len(lastKeyBuf) > c.options.MaxKeyBytes ||
						len(lastKeyBuf) > storeio.CommonPrimaryLeafMaxKeyBytes {
						return nil, nil, nil, ErrKeyTooLarge
					}
					if !firstLeafOverall && bytes.Compare(ws.prevMax, firstKeyBuf) >= 0 {
						return nil, nil, nil, ErrIngestOrder
					}
					if ws.nextFence == nil && !ws.firstOut {
						if err := ws.setFence(firstKeyBuf); err != nil {
							return nil, nil, nil, err
						}
					}
					fence := ws.nextFence
					inTablet := len(ws.final)
					var tablet uint32
					var local uint16
					switch {
					case !ws.siblingOn && ws.hasRoom(inTablet):
						id, ok := ws.freeLocal()
						if !ok {
							return nil, nil, nil, ErrPrimaryMacroSplitRequired
						}
						tablet, local = ws.tabletID, id
					default:
						if !ws.siblingOn {
							if c.primaryNextTabletID >= storeio.TabletLocalIdentityTabletCount {
								c.primaryMacroSplitRequired.Add(1)
								return nil, nil, nil, ErrPrimaryMacroSplitRequired
							}
							if len(fence) == 0 {
								return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
							}
							ws.siblingOn, ws.siblingID = true, c.primaryNextTabletID
							ws.siblingFlr, fence = fence, nil
						}
						tablet, local = ws.siblingID, uint16(len(ws.sibling))
					}
					bucketU, ok := storeio.MakeTabletLocalIdentityBucket(tablet, uint32(local))
					if !ok {
						return nil, nil, nil, ErrPrimaryMacroSplitRequired
					}
					bucket := storeio.BucketID(bucketU)
					logicalID, ok := storeio.CommonPrimaryLeafLogicalID(bucket)
					if !ok {
						return nil, nil, nil, storeio.ErrCommonPrimaryLeafCorrupt
					}
					page, allocErr := tx.Allocate(storeio.PagePrimaryLeaf, uint32(extent), logicalID)
					if allocErr != nil {
						return nil, nil, nil, allocErr
					}
					// Stage image using pre-faulted pooled buffer when needed, then copy into page buffer.
					header := storeio.CommonPrimaryLeafHeader{StoreID: c.storeID, Generation: ws.generation, Bucket: bucket}
					image, imgErr := storeio.EncodeCompactPrimaryStripeImage(page.Bytes(), header, payload)
					if imgErr != nil {
						return nil, nil, nil, imgErr
					}
					if err := c.accumulateStructuralLeafLocked(bucket, image, storeio.CommonPrimaryLeafBounds{
						FileEnd: tx.FileEnd(), NextLogicalID: tx.NextLogicalID(),
						AllocationQuantum: uint32(c.options.PageSize),
					}); err != nil {
						return nil, nil, nil, err
					}
					if err := page.Stage(); err != nil {
						return nil, nil, nil, err
					}
					leaf := storeio.SegmentedTabletRouterLeaf{LocalID: local, Fence: fence, Ref: page.Ref()}
					if ws.siblingOn {
						ws.sibling = append(ws.sibling, leaf)
					} else {
						ws.final = append(ws.final, leaf)
					}
					ws.leaves++
					ws.stats.LeavesWritten++
					ws.stats.Rows += uint64(n)
					ws.stats.Inserted += uint64(n)
					ws.delta += int64(n)
					stepRows += n
					pos += n
					ws.prevMax = append(ws.prevMax[:0], lastKeyBuf...)
					ws.nextFence, ws.firstOut = nil, false
					firstLeafOverall = false
				}
				ws.final[0].Fence = nil
				if path.directLeaf && ws.siblingOn {
					return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
				}
				c.structuralCountDelta = int64(stepRows)
				var split *primaryLocalizedLeafSplit
				if ws.siblingOn {
					split = &primaryLocalizedLeafSplit{macro: &primaryMacroTabletSplit{
						tabletID: ws.siblingID, floor: ws.siblingFlr, leaves: ws.sibling,
					}}
				}
				return ws.final, ws.retired, split, nil
			},
		)
		path.Release()
		if commitErr != nil {
			pos = savedPos
			ws.stats = savedStats
			ws.prevMax = append(ws.prevMax[:0], savedPrevMax...)
			firstLeafOverall = savedFirstOverall
			pressure := errors.Is(commitErr, storeio.ErrCheckpointRequired) && c.redoOwned && !flushed
			anchors := errors.Is(commitErr, ErrPrimaryMacroSplitRequired) && ws.limit > 8
			if pressure {
				if err := c.flushPublishedPhysicalLocked(); err != nil {
					return ws.stats, err
				}
				flushed = true
				continue
			}
			if anchors {
				ws.limit = ws.limit * 7 / 8
				continue
			}
			return ws.stats, fmt.Errorf("ingest typed step: %w", commitErr)
		}
		flushed = false
		ws.stats.Generations++
	}
	return ws.stats, nil
}
