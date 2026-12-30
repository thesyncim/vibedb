package durable

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

// CopyBulkIngestTyped loads a strictly ascending typed column stream directly
// into an empty table as standard single-shape VCS1 compact primary leaves.
// It returns ErrIngestUnsupported when c is non-empty, has active secondary
// indexes, or cannot use sorted ingest.
func (c *Table) CopyBulkIngestTyped(src *CopyTypedIngestSource) (stats IngestStats, err error) {
	if c == nil || src == nil {
		return IngestStats{}, ErrClosed
	}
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
	if err := c.prepareIngestLocked(true); err != nil {
		return IngestStats{}, err
	}
	ws := ingestWorkspacePool.Get()
	ws.reset(nil)
	winCols := ws.typedWin[:0]
	defer func() {
		ws.typedWin = winCols[:0]
		ingestWorkspacePool.Put(ws)
	}()
	if primarySlotGeometryMaintained(c.state.Load().root) {
		ws.rows = storeio.CommonPrimaryLeafWideSlots
	}
	ws.prevMax = ws.prevMax[:0]

	enc := &ws.typedEnc
	if err := enc.Reset(src.QuotedKeys); err != nil {
		return IngestStats{}, err
	}

	var firstKeyBuf, lastKeyBuf, savedPrevMax []byte

	checkKey := func(first, last []byte, pos int) error {
		if len(first) == 0 || len(last) > c.options.MaxKeyBytes ||
			len(last) > storeio.CommonPrimaryLeafMaxKeyBytes {
			return ErrKeyTooLarge
		}
		if pos > 0 && bytes.Compare(ws.prevMax, first) >= 0 {
			return ErrIngestOrder
		}
		return nil
	}

	deferFlush := c.redoOwned || c.syncDeferral.Deferred()
	c.ingestDeferFlush = deferFlush
	defer c.finishIngestLocked(ws, &err)

	pos := 0
	flushed := false
	for pos < src.RowCount {
		savedPos := pos
		savedStats := ws.stats
		savedPrevMax = append(savedPrevMax[:0], ws.prevMax...)

		state := c.state.Load()
		if state == nil {
			return ws.stats, ErrClosed
		}
		firstKeyBuf = src.KeyAt(firstKeyBuf[:0], pos)
		if err := checkKey(firstKeyBuf, firstKeyBuf, pos); err != nil {
			return ws.stats, err
		}
		var path filePrimaryMutationPath
		current, start, err := c.acquireIngestPath(ws, &path, state, firstKeyBuf)
		if err != nil {
			return ws.stats, err
		}
		commitErr := c.commitPrimaryStructural(
			state, &path, structuralIngest,
			func(tx *storeio.WriteTransaction) (
				[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
				*primaryLocalizedLeafSplit, error,
			) {
				ws.beginStep(tx, current, start)
				defer func() { ws.tx = nil }()
				if pos == 0 {
					// First output leaf replaces the initial empty leaf identity.
					ws.retired = append(ws.retired, current[start].ref)
					ws.used[current[start].localID>>6] &^= 1 << (current[start].localID & 63)
					ws.nextFence, ws.firstOut = nil, true
					ws.stats.LeavesRewritten++
				} else {
					// Append past the existing full rightmost leaf.
					ws.final = append(ws.final, structuralRouterLeaf(current[start]))
					ws.nextFence, ws.firstOut = nil, false
				}
				c.structuralExactOldReady = false
				for pos < src.RowCount && ws.leaves < ingestLeavesPerGeneration {
					rem := src.RowCount - pos
					maxWin := min(rem, ws.rows)
					winCols = src.Window(pos, maxWin, winCols)
					basePos := pos
					n, payload, _, fitErr := enc.FitLeaf(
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
					if err := checkKey(firstKeyBuf, lastKeyBuf, pos); err != nil {
						return nil, nil, nil, err
					}
					if err := c.ingestEmit(ws, nil, payload, firstKeyBuf, lastKeyBuf); err != nil {
						return nil, nil, nil, err
					}
					ws.stats.Rows += uint64(n)
					ws.stats.Inserted += uint64(n)
					ws.delta += int64(n)
					pos += n
				}
				return c.finishIngestStep(ws, path.directLeaf)
			},
		)
		path.Release()
		if commitErr != nil {
			pos = savedPos
			ws.stats = savedStats
			ws.prevMax = append(ws.prevMax[:0], savedPrevMax...)
			pressure := (errors.Is(commitErr, storeio.ErrCheckpointRequired) || errors.Is(commitErr, storeio.ErrPageCachePinned)) && deferFlush && !flushed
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
