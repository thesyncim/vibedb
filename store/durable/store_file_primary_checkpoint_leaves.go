package durable

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func (cut *primaryCheckpointCut) stageLeaves(pair []primaryTailSplitFoldLeaf) ([]primaryTailSplitFoldLeaf, error) {
	c := cut.table
	layout, err := storeio.MutableStoreLayout(uint32(c.options.PageSize))
	if err != nil {
		return nil, err
	}
	if c.primaryTailSplit != nil {
		return c.stagePrimaryTailSplitCheckpointLocked(cut.tx, cut.base, cut.visible, cut.generation, pair)
	}
	if len(c.primaryPendingParents) == 0 {
		return nil, nil
	}
	return nil, cut.foldPendingLeaves(layout.DataStart)
}

func (cut *primaryCheckpointCut) foldPendingLeaves(dataStart uint64) (err error) {
	c, tx, base, visible, generation := cut.table, cut.tx, cut.base, cut.visible, cut.generation
	// Allocate the checkpointed leaves in ascending lexical rank so consecutive
	// ranks claim consecutive reusable extents. The nearest-fit placement below
	// only preserves order if the requests arrive in order: an out-of-order high
	// rank would otherwise take a low reusable slot a lower rank wanted. The
	// subsequent parent loops group by page reference and are order independent,
	// so this reordering is confined to placement quality.
	slices.SortFunc(c.primaryPendingParents, func(a, b filePrimaryPendingParent) int {
		return cmp.Compare(a.leafRoute.Bucket, b.leafRoute.Bucket)
	})

	// Native compact VCS1 work is CPU-only until a sealed image exists. Run that
	// qualification and encoding in small foreground waves, then consume every
	// result in the same lexical order as before. AllocateNear, Stage, retirement,
	// parent rewrites, and publication therefore remain strictly serial.
	nativeContexts := 0
	if !cut.part {
		nativeContexts = c.primaryNativeFoldActiveContexts(
			len(c.primaryPendingParents),
		)
	}
	if nativeContexts != 0 {
		// Results borrow the overlay arena. Drop their live slice prefixes after
		// workers have stopped, including every error/abort path.
		defer c.resetPrimaryNativeFoldResults(nativeContexts)
	}
	if nativeContexts > 1 {
		c.startPrimaryNativeFoldWorkers(nativeContexts)
		defer c.stopPrimaryNativeFoldWorkers(nativeContexts)
	}
	lane := primaryFoldLane{
		page: c.primaryLeafScratch, rows: c.primaryLeafMutationScratch,
		builder: c.primaryUnifiedBuilder,
		changes: c.batchPrimaryChanges, replacements: c.batchPrimaryReplacements,
	}
	defer func() {
		c.batchPrimaryChanges, c.batchPrimaryReplacements = lane.changes, lane.replacements
	}()
	var crew *primaryFoldCrew
	var folded []primaryFoldSlot
	if nativeContexts == 0 {
		if crew, err = c.startPrimaryFoldCrew(base, visible, generation); err != nil {
			return err
		}
		if crew != nil {
			defer crew.finish()
		}
	}
	waveWidth := max(1, nativeContexts)
	for index := range c.primaryPendingParents {
		waveIndex := index % waveWidth
		if nativeContexts != 0 && waveIndex == 0 {
			waveCount := min(
				waveWidth, len(c.primaryPendingParents)-index,
			)
			c.preparePrimaryNativeFoldWave(
				index, waveCount, base, generation,
			)
		}
		pending := &c.primaryPendingParents[index]
		var prepared *primaryNativeFoldContext
		if nativeContexts != 0 {
			prepared = &c.primaryNativeFoldContexts[waveIndex]
			if prepared.retrySerial {
				// Every worker in this wave has joined and released its lease.
				// Retry the native certificate once on the coordinator so a
				// transient parallel cache pin cannot select a different extent
				// or force the expensive full planner nondeterministically.
				c.preparePrimaryNativeFold(
					prepared, pending, base, generation,
				)
			}
			if prepared.err != nil {
				return prepared.err
			}
			if prepared.native {
				leaf := primaryFoldedLeaf{image: prepared.image}
				if err := c.stageFoldedPrimaryLeaf(tx, base, pending, dataStart, &leaf); err != nil {
					return err
				}
				continue
			}
		}
		if crew != nil {
			if len(folded) == 0 {
				folded = crew.encode(c.primaryPendingParents[index:])
			}
			leaf := &folded[0]
			folded = folded[1:]
			if leaf.ok {
				if stageErr := c.stageFoldedPrimaryLeaf(
					tx, base, pending, dataStart, &leaf.primaryFoldedLeaf,
				); stageErr != nil {
					return stageErr
				}
				continue
			}
		}
		if err := cut.foldSerial(&lane, pending, dataStart); err != nil {
			return err
		}
	}
	return nil
}

func (cut *primaryCheckpointCut) foldSerial(lane *primaryFoldLane, pending *filePrimaryPendingParent, dataStart uint64) error {
	c, tx, base, visible, generation := cut.table, cut.tx, cut.base, cut.visible, cut.generation
	lease, acquireErr := c.cache.Acquire(
		pending.volatileRef,
	)
	if acquireErr != nil {
		return acquireErr
	}
	header := lease.Header()
	if storeio.PrimaryLeafClassPayload(lease.Payload()) ==
		storeio.CommonPrimaryLeafCompact {
		stripe, ok := storeio.AdmittedCachedCompactPrimaryStripePage(
			header, lease.Page(), c.storeID, pending.leafRoute.Bucket,
		)
		if !ok {
			pageBytes := len(lease.Page())
			lease.Release()
			return fmt.Errorf(
				"%w: checkpoint compact bucket=%d ref=%+v header=%+v bytes=%d",
				storeio.ErrCommonPrimaryLeafCorrupt,
				pending.leafRoute.Bucket, pending.volatileRef,
				header, pageBytes,
			)
		}
		leaf, encodeErr := c.encodeFoldedPrimaryLeaf(
			lane, tx, base, visible, pending.volatileRef, lease.Page(), &stripe,
			pending.leafRoute.Bucket, generation,
		)
		if encodeErr == nil {
			encodeErr = c.stageFoldedPrimaryLeaf(tx, base, pending, dataStart, &leaf)
		}
		if encodeErr == nil && leaf.rows == 0 && leaf.was > 0 &&
			c.primaryEmptyCount < primaryLeafEmptyReclaimBudgetPerFold {
			slot := c.primaryEmptyCount
			if key, ok := stripe.AppendKey(c.primaryEmptyKeys[slot][:0], 0); ok && len(key) > 0 {
				c.primaryEmptyKeys[slot] = key
				c.primaryEmptyCount++
			}
		}
		lease.Release()
		return encodeErr
	}
	// Draw the checkpointed leaf toward its sorted-rank target rather than its
	// last physical offset, so churn pulls each leaf back into lexical order
	// instead of scattering it. See primaryLeafPlacementHint.
	page, allocateErr := tx.AllocateNear(
		storeio.PagePrimaryLeaf, header.PageSize,
		pending.volatileRef.LogicalID,
		primaryLeafPlacementHint(pending.leafRoute.Bucket, dataStart),
	)
	if allocateErr != nil {
		lease.Release()
		return allocateErr
	}
	header.Generation = generation
	var initErr error
	if storeio.PrimaryLeafClassPayload(lease.Payload()) == storeio.CommonPrimaryLeafColumnar {
		initErr = storeio.RestampColumnarPrimaryLeafPage(
			page.Bytes(), lease.Page(), generation, pending.leafRoute.Bucket,
		)
	} else {
		var payload []byte
		payload, initErr = storeio.InitPage(
			page.Bytes(), header,
		)
		if initErr == nil {
			copy(payload, lease.Payload())
			// A leaf carrying a volatile overflow head must have its chain minted
			// durable in this checkpoint transaction and its head patched to the
			// durable one in place before the leaf seals; a head the base already
			// made durable is carried forward untouched. Reading the volatile chain
			// resolves against the visible bounds it was minted under.
			view := storeio.AdmittedCommonPrimaryLeaf(
				lease.Page(), c.storeID, pending.leafRoute.Bucket,
				c.primaryLeafBounds(visible),
			)
			if view.HasOverflowRows() {
				initErr = view.RewriteOverflowRefs(
					payload, func(head storeio.PageRef) (storeio.PageRef, error) {
						if head.Offset < base.fileEnd {
							return head, nil
						}
						// The volatile chain is superseded by the durable one minted
						// here; restaging records its extents so their memory-only
						// frames drop once this checkpoint publishes.
						return c.restagePrimaryOverflowChain(
							tx, head, c.primaryLeafBounds(visible), generation,
						)
					},
				)
			}
			if initErr == nil {
				_, initErr = storeio.SealPage(page.Bytes())
			}
		}
	}
	lease.Release()
	if initErr != nil {
		return initErr
	}
	if stageErr := page.Stage(); stageErr != nil {
		return stageErr
	}
	pending.checkpointLeaf = page.Ref()
	return c.appendPrimaryRetirement(base, pending.leafRoute.Ref)
}
