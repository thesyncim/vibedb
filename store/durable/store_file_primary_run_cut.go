package durable

import (
	"bytes"
	"errors"

	"github.com/thesyncim/vibedb/internal/cores"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// runCut is a leaf with a run and the leaves that its rows turn into, encoded
// from its columns.
type runCut struct {
	key        []byte // of a waiting row
	route      storeio.ResidentPrimaryRoute
	lease      storeio.PageLease
	stripe     storeio.CompactPrimaryStripeView
	header     storeio.CommonPrimaryLeafHeader
	changes    []storeio.CompactPrimaryChange
	rows       int // after the changes
	appends    bool
	perLeaf    int // rows of each new leaf
	planned    bool
	parts      []runPart
	floors     [][]byte
	floorArena []byte
}

type runPart struct {
	image       []byte
	first, last []byte // its keys
	from, to    int
	state       runPartState
}

type runPartState uint8

const (
	runPartWaits runPartState = iota
	runPartEncoded
	runPartFull
	runPartFailed
)

const (
	// runsAtOnce bounds the images held before their leaves are committed.
	runsAtOnce = 16
	// runCutAttempts is how often a run is cut into smaller leaves before its
	// rows are rendered to see what fits.
	runCutAttempts = 4
)

// flushWaitingRunsLocked cuts the leaves that hold runs, and then folds the
// rows that wait for other leaves. Only the root after that fold reaches the
// file.
func (c *Table) flushWaitingRunsLocked() error {
	overlay := c.overlay()
	if c.packedLogicalCutPending() {
		if err := c.expandSyncCutLocked(); err != nil {
			return err
		}
	}
	deferRecycle := c.syncJournalLane() && c.checkpointGroup.Load() == nil &&
		!c.journalReplaying && !c.journalBypass && c.journalEnabled()
	c.deferTopologyRecycle = deferRecycle
	defer func() { c.deferTopologyRecycle = false }()

	c.runsFlushing = deferRecycle
	defer func() { c.runsFlushing = false }()
	if err := c.cutWaitingRunsLocked(); err != nil {
		return err
	}

	if overlay.bucketCount.Load() > 0 {
		// commitPrimaryStructural advanced both base and state to G+1. Advance
		// only the unpublished logical view to G+2 so materializePrimaryParents
		// satisfies visible > base while folding the remaining overlay buckets
		// (deferTopologyRecycle keeps the recovery journal intact until G+2).
		after := c.state.Load()
		nextGen := after.root.Generation + 1
		if nextGen == 0 || nextGen >= uint64(1)<<48 {
			return storeio.ErrGenerationOrder
		}
		nextRoot := after.root
		nextRoot.Generation = nextGen
		nextState := c.nextFileState(nextRoot, after.fileEnd, after.freeHead)
		c.snapshotGate.Lock()
		c.beginReaderFence()
		if curRouter := c.primaryRouter.Load(); curRouter != nil {
			curRouter.AdvanceGeneration(nextGen)
		}
		c.pageValidator.update(nextState)
		c.declareSameRows(nextGen)
		c.publishFileState(nextState)
		c.endReaderFence()
		c.snapshotGate.Unlock()
		if err := c.flushPendingForStructural(); err != nil {
			return err
		}
	} else if deferRecycle {
		if err := c.flushPublishedPhysicalLocked(); err != nil {
			return err
		}
	}
	c.deferTopologyRecycle = false
	if deferRecycle {
		durableGen := c.committer.DurableGeneration()
		if durableGen > c.journal.BaseGeneration() {
			if err := c.completePhysicalDurabilityLocked(durableGen); err != nil && !errors.Is(err, storeio.ErrGenerationOrder) {
				return err
			}
		}
	}
	return nil
}

// cutWaitingRunsLocked splits each leaf that holds a run into the leaves its
// rows need. The rows of other leaves keep waiting, so the caller must not let the
// new root reach the file before their fold.
func (c *Table) cutWaitingRunsLocked() error {
	overlay := c.overlay()
	runs := overlay.runs.buckets[:overlay.runs.count]
	overlay.runs.count = 0
	for len(runs) != 0 {
		n := min(len(runs), runsAtOnce)
		if err := c.cutRunsLocked(runs[:n]); err != nil {
			return err
		}
		runs = runs[n:]
	}
	return nil
}

func (c *Table) cutRunsLocked(buckets []storeio.BucketID) error {
	if c.runCuts == nil {
		c.runCuts = make([]runCut, runsAtOnce)
	}
	cuts := c.runCuts[:0]
	defer func() {
		for i := range cuts {
			cuts[i].release()
		}
	}()
	state, router := c.state.Load(), c.primaryRouter.Load()
	if state == nil || router == nil {
		return ErrClosed
	}
	for _, bucket := range buckets {
		key := c.overlay().pendingBucketKey(bucket)
		if key == nil {
			continue
		}
		cuts = cuts[:len(cuts)+1]
		if err := c.openRunCut(&cuts[len(cuts)-1], state, router, key); err != nil {
			return err
		}
	}
	if err := c.encodeRunCuts(cuts, state.root.Generation); err != nil {
		return err
	}
	for i := range cuts {
		cuts[i].lease.Release()
	}
	for i := range cuts {
		cut := &cuts[i]
		key, planned := cut.key, cut.planned
		if planned && len(cut.parts) == 1 {
			continue // The rows fit one leaf, so the fold needs no help.
		}
		if !planned {
			cut = nil
		}
		if err := c.prepareTopology(nil, key, cut); err != nil {
			return err
		}
	}
	return nil
}

// openRunCut notes the leaf of key and its waiting rows. The cut stays
// unplanned when its columns can't be merged.
func (c *Table) openRunCut(
	cut *runCut, state *fileStoreState, router *storeio.ResidentPrimaryRouter, key []byte,
) (err error) {
	cut.key, cut.planned, cut.parts, cut.perLeaf = key, false, cut.parts[:0], 0
	if cut.route, err = c.currentPrimaryResidentRoute(state, key); err != nil {
		return err
	}
	if cut.lease, err = router.AcquireLeaf(c.cache, cut.route); err != nil {
		return err
	}
	bucket := cut.route.Bucket
	var ok bool
	if cut.stripe, ok = cut.lease.CompactPrimaryStripe(c.storeID, bucket); !ok {
		return storeio.ErrCommonPrimaryLeafCorrupt
	}
	stripe := &cut.stripe
	cut.header = stripe.Header()
	if stripe.Len() < storeio.CommonPrimaryLeafWideSlots || stripe.HasOverflowRows() ||
		!storeio.CanMergeCompactPrimaryStripe(stripe, c.primaryUnifiedBuilder) {
		return nil
	}
	if cut.changes, err = c.overlay().appendBucketChanges(cut.changes[:0], bucket, state.root.Generation); err != nil {
		return err
	}
	bytesPer := max(1, stripe.EncodedPayloadBytes()/stripe.Len())
	cut.perLeaf = max(2, min(storeio.CompactPrimaryStripeMaxRows, runPayload/bytesPer))
	_, inserted := c.overlay().pendingBucketDeltas(bucket)
	cut.rows = stripe.Len() + inserted
	if cut.rows <= 0 || len(cut.changes) == 0 {
		cut.perLeaf = 0
		return nil
	}
	last, ok := stripe.AppendKey(c.runKeyScratch[:0], stripe.Len()-1)
	if !ok {
		return storeio.ErrCommonPrimaryLeafCorrupt
	}
	c.runKeyScratch = last
	cut.appends = bytes.Compare(cut.changes[0].Key, last) > 0
	cut.plan()
	return nil
}

// plan divides the rows. Rows that go on after the leaf fill the next leaves.
// Rows between its rows are followed by more of them, so each leaf gets some
// room.
func (cut *runCut) plan() {
	leaves := (cut.rows + cut.perLeaf - 1) / cut.perLeaf
	if leaves > 1 && !cut.appends {
		leaves = (4*cut.rows + 3*cut.perLeaf - 1) / (3 * cut.perLeaf)
	}
	parts := cut.parts[:0]
	for i := range leaves {
		if len(parts) == cap(parts) {
			parts = append(parts, runPart{})
		} else {
			parts = parts[:len(parts)+1]
		}
		part := &parts[len(parts)-1]
		part.state = runPartWaits
		part.from, part.to = i*cut.rows/leaves, (i+1)*cut.rows/leaves
		if cut.appends {
			part.from, part.to = i*cut.perLeaf, min((i+1)*cut.perLeaf, cut.rows)
		}
	}
	cut.parts, cut.planned = parts, true
}

func (cut *runCut) release() {
	cut.lease.Release()
	clear(cut.changes)
	cut.key, cut.stripe, cut.changes = nil, storeio.CompactPrimaryStripeView{}, cut.changes[:0]
	clear(cut.floors)
	cut.floorArena = cut.floorArena[:0]
}

// encodeRunCuts encodes the leaves of all cuts, on several cores when there are
// enough of them.
func (c *Table) encodeRunCuts(cuts []runCut, generation uint64) error {
	type place struct{ cut, part int }
	var placeStack [64]place
	places := placeStack[:0]
	if need := 3 * len(cuts); need > cap(places) {
		places = make([]place, 0, need)
	}
	for attempt := range runCutAttempts {
		places = places[:0]
		for i := range cuts {
			cut := &cuts[i]
			if cut.perLeaf == 0 || cut.planned && attempt != 0 {
				continue
			}
			if attempt != 0 {
				cut.perLeaf = max(2, cut.perLeaf*3/4)
				cut.plan()
			}
			for part := range cut.parts {
				places = append(places, place{i, part})
			}
		}
		if len(places) == 0 {
			break
		}
		crew, err := c.startPrimaryCrew(max(1, min(cores.Count(), len(places))))
		if err != nil {
			return err
		}
		crew.each(len(places), func(lane *primaryFoldLane, i int) {
			cut := &cuts[places[i].cut]
			cut.encode(lane, &cut.parts[places[i].part], generation)
		})
		crew.finish()
		for i := range cuts {
			cut := &cuts[i]
			for part := range cut.parts {
				switch cut.parts[part].state {
				case runPartFull:
					cut.planned = false
				case runPartFailed:
					cut.planned, cut.perLeaf = false, 0
				}
			}
		}
	}
	for i := range cuts {
		if cut := &cuts[i]; cut.planned && len(cut.parts) > 1 {
			if err := cut.setFloors(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (cut *runCut) encode(lane *primaryFoldLane, part *runPart, generation uint64) {
	header := cut.header
	header.Generation = generation
	image, rows, err := storeio.MergeCompactPrimaryStripePart(
		lane.page, header, &cut.stripe, cut.changes, part.from, part.to, lane.builder,
	)
	switch {
	case errors.Is(err, storeio.ErrCommonPrimaryLeafFull):
		part.state = runPartFull
		return
	case err != nil || rows != part.to-part.from:
		// The writer renders the rows and reports what is wrong.
		part.state = runPartFailed
		return
	}
	part.image = append(part.image[:0], image...)
	part.first = append(part.first[:0], lane.builder.MergedKey(0)...)
	part.last = append(part.last[:0], lane.builder.MergedKey(rows-1)...)
	part.state = runPartEncoded
}

// setFloors derives the fence of each leaf but the first, which keeps that of
// the leaf it replaces.
func (cut *runCut) setFloors() error {
	total := 0
	for i := 1; i < len(cut.parts); i++ {
		total += len(cut.parts[i].first)
	}
	if cap(cut.floorArena) < total {
		cut.floorArena = make([]byte, total)
	} else {
		cut.floorArena = cut.floorArena[:total]
	}
	arena := cut.floorArena[:0]
	cut.floors = append(cut.floors[:0], nil)
	for i := 1; i < len(cut.parts); i++ {
		first := cut.parts[i].first
		start := len(arena)
		arena = arena[:start+len(first)]
		dst := arena[start : start+len(first) : start+len(first)]
		floor, err := storeio.ShortestPrimaryFence(dst, cut.parts[i-1].last, first)
		if err != nil {
			return err
		}
		cut.floors = append(cut.floors, floor)
	}
	return nil
}

// seal copies the leaf at rank to dst under its new place.
func (cut *runCut) seal(dst []byte, rank int, generation uint64, bucket storeio.BucketID) ([]byte, error) {
	header := cut.header
	header.Generation, header.Bucket = generation, bucket
	return storeio.MoveCompactPrimaryStripe(dst, header, cut.parts[rank].image)
}
