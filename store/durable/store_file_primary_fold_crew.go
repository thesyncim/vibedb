package durable

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/cores"
	"github.com/thesyncim/vibemem/memlife"
)

// primaryFoldLeavesPerWorker is how many leaves a crew encodes per worker
// before the writer places them. More leaves share the work more evenly and
// hold more images.
const primaryFoldLeavesPerWorker = 4

type ingestAppendDocSpan struct {
	s, e     int
	fromWave bool
}

// primaryFoldLane is what encoding one checkpoint leaf needs. The writer's lane
// is the table's own scratch.
type primaryFoldLane struct {
	page         []byte
	rows         *storeio.PrimaryLeafMutationScratch
	builder      *storeio.UnifiedPrimaryLeafBuilder
	stripe       storeio.CompactPrimaryStripeView
	changes      []storeio.CompactPrimaryChange
	replacements []storeio.CommonPrimaryUnifiedReplacement
	index        []vibejson.IndexEntry
	documents    []byte // the canonical forms of the rows of one leaf

	appendRecords []storeio.CommonPrimaryLeafRecord
	appendSpans   []ingestAppendDocSpan
}

// A checkpoint encodes directly into its result slot. Run cuts and ingest
// instead borrow a temporary page until they copy out their image. The lane
// retains one such page only if it has served either of those operations.
func (lane *primaryFoldLane) workPage() []byte {
	if lane.page == nil {
		lane.page = make([]byte, storeio.CommonPrimaryLeafMaxExtentBytes)
	}
	return lane.page
}

// Only the fallback that renders complete rows needs a mutation workspace.
// The writer supplies its own. Each helper grows its own on first fallback.
func (lane *primaryFoldLane) rowScratch() *storeio.PrimaryLeafMutationScratch {
	if lane.rows == nil {
		lane.rows = storeio.NewPrimaryLeafMutationScratch(storeio.CommonPrimaryLeafMaxExtentBytes)
	}
	return lane.rows
}

// primaryFoldedLeaf is a leaf's checkpoint image.
type primaryFoldedLeaf struct {
	image    []byte
	firstKey []byte // only needed when the leaf shrank and still has rows
	rows     int
	was      int // rows before the checkpoint
}

// primaryFoldCrew encodes the leaves of one checkpoint or bulk write on several
// cores while the writer waits. Encoding is most of a checkpoint's time and reads only
// what the writer has already stopped changing. The writer places the images,
// in the same order as it would without a crew.
//
// Crews belong to the process, so a table that is not in a checkpoint holds no
// memory for one, and a crew's goroutines end with its checkpoint.
type primaryFoldCrew struct {
	lanes   []primaryFoldLane
	workers int
	leaves  []primaryFoldSlot
	start   func()
	work    chan int // positive lane index, zero to stop
	wave    sync.WaitGroup
	next    atomic.Int32
	count   int
	task    func(lane *primaryFoldLane, leaf int)

	table         *Table
	base, visible *fileStoreState
	pending       []filePrimaryPendingParent
	generation    uint64
}

type primaryFoldSlot struct {
	primaryFoldedLeaf
	// ok is false for a leaf that only the writer can encode: one that needs new
	// overflow pages, or that failed. The writer then encodes it from the start,
	// so its error is the same as without a crew.
	ok bool
}

const maxCachedPrimaryFoldCrews = 2

type primaryFoldCrewCache struct {
	mu    sync.Mutex
	crews []*primaryFoldCrew
}

func (c *primaryFoldCrewCache) get(workers int) *primaryFoldCrew {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.crews) == 0 {
		return nil
	}
	best := 0
	bestLen := len(c.crews[0].lanes)
	for i := 1; i < len(c.crews); i++ {
		n := len(c.crews[i].lanes)
		if bestLen >= workers {
			if n >= workers && n < bestLen {
				best, bestLen = i, n
			}
		} else if n > bestLen {
			best, bestLen = i, n
		}
	}
	crew := c.crews[best]
	last := len(c.crews) - 1
	c.crews[best] = c.crews[last]
	c.crews[last] = nil
	c.crews = c.crews[:last]
	return crew
}

func (c *primaryFoldCrewCache) put(crew *primaryFoldCrew) {
	if crew == nil {
		return
	}
	c.mu.Lock()
	if len(c.crews) < maxCachedPrimaryFoldCrews {
		c.crews = append(c.crews, crew)
	}
	c.mu.Unlock()
}

var primaryFoldCrews primaryFoldCrewCache

// startPrimaryFoldCrew returns a crew for a checkpoint of the pending leaves,
// or nil when the writer should encode them alone.
func (c *Table) startPrimaryFoldCrew(base, visible *fileStoreState, generation uint64) (*primaryFoldCrew, error) {
	workers := min(cores.Count(), len(c.primaryPendingParents))
	if workers < 2 || c.isColumnar() {
		return nil, nil
	}
	crew, err := c.startPrimaryCrew(workers)
	if err != nil {
		return nil, err
	}
	crew.table, crew.base, crew.visible, crew.generation = c, base, visible, generation
	return crew, nil
}

// startPrimaryCrew returns a crew that encodes c's leaves.
func (c *Table) startPrimaryCrew(workers int) (*primaryFoldCrew, error) {
	crew := primaryFoldCrews.get(workers)
	if crew == nil {
		crew = &primaryFoldCrew{}
		crew.start = crew.run
	}
	if old := len(crew.lanes); old < workers {
		crew.lanes = slices.Grow(crew.lanes, workers-old)[:workers]
		for i := old; i < workers; i++ {
			crew.lanes[i].builder = storeio.NewUnifiedPrimaryLeafBuilder()
		}
	}
	if cap(crew.work) < workers {
		crew.work = make(chan int, workers)
	}
	for i := range crew.lanes[:workers] {
		if err := crew.lanes[i].configure(c); err != nil {
			for j := range i + 1 {
				crew.lanes[j].detach()
			}
			primaryFoldCrews.put(crew)
			return nil, err
		}
	}
	crew.workers = workers
	for i := 1; i < workers; i++ {
		go crew.start()
	}
	return crew, nil
}

func (lane *primaryFoldLane) configure(c *Table) error {
	b := lane.builder
	b.SetTypedDocument(c.renderTypedDocument)
	if err := b.SetOpaqueValues(c.options.OpaqueValues); err != nil {
		return err
	}
	if len(c.options.skipIndexes) == 0 {
		return nil
	}
	return b.SetCompactPrimarySummaries(c.options.skipIndexes)
}

// detach runs before a crew can be used by another table, including when
// configuration fails before the helpers start. A nil summary list is valid
// for every builder and removes its immutable catalog references.
func (lane *primaryFoldLane) detach() {
	lane.builder.SetTypedDocument(nil)
	lane.builder.SetBulkFSSTHints(false)
	lane.builder.SetBulkCanonical(false)
	if !lane.builder.MergesColumns() {
		_ = lane.builder.SetCompactPrimarySummaries(nil)
	}
	lane.stripe = storeio.CompactPrimaryStripeView{}
	lane.releaseChanges()
	clear(lane.appendRecords[:cap(lane.appendRecords)])
	lane.appendRecords = lane.appendRecords[:0]
	lane.appendSpans = lane.appendSpans[:0]
}

func (lane *primaryFoldLane) releaseChanges() {
	// A full leaf can replace all its keys in one wave. Never retain
	// unbounded tombstone histories, or stale views in a shorter wave.
	lane.changes = memlife.ResetSlice(lane.changes[:cap(lane.changes)], 2*storeio.CompactPrimaryStripeMaxRows)
	// The serial lane reuses the table's unindexed batch replacements too.
	lane.replacements = memlife.ResetSlice(lane.replacements[:cap(lane.replacements)], 2*storeio.CompactPrimaryStripeMaxRows)
}

// encode lends the writer one wave of results until the next encode or finish.
// The writer holds the table lock and stages each image in order, copying it
// into the transaction before advancing. Serial fallback can overwrite only
// slot zero, which by then was declined or has already been consumed. Slot one
// uses the mutation workspace's separate page, never its rendering heap.
// Overflow restaging has its own buffers. Later slots need private images.
func (crew *primaryFoldCrew) encode(pending []filePrimaryPendingParent) []primaryFoldSlot {
	crew.releaseWriterPages()
	n := min(len(pending), crew.workers*primaryFoldLeavesPerWorker)
	if n == 0 {
		return nil
	}
	if old := len(crew.leaves); old < n {
		crew.leaves = slices.Grow(crew.leaves, n-old)[:n]
	}
	leaves := crew.leaves[:n:n]
	const extent = storeio.CommonPrimaryLeafMaxExtentBytes
	if page := crew.table.primaryLeafScratch; len(page) >= extent {
		leaves[0].image = page[:extent:extent]
	}
	if page := crew.table.primaryLeafMutationScratch.PageScratch(); n > 1 && len(page) >= extent {
		leaves[1].image = page[:extent:extent]
	}
	crew.pending = pending[:n:n]
	crew.each(n, nil)
	crew.pending = nil
	return leaves
}

// End both borrows even on a shorter final wave or failed placement. The
// process-wide cache must never retain a table's memory after writer unlock.
func (crew *primaryFoldCrew) releaseWriterPages() {
	for i := range min(2, len(crew.leaves)) {
		crew.leaves[i].image = nil
	}
}

// Assign the first leaf of each active lane by position. Short waves must
// use only the configured prefix. Stable assignments also keep a recurring
// leaf shape on the same builder, even when different helpers wake first.
// Any lane that finishes can claim another leaf from the remaining tail.
func (crew *primaryFoldCrew) each(count int, task func(lane *primaryFoldLane, leaf int)) {
	if count == 0 {
		return
	}
	crew.count, crew.task = count, task
	active := min(crew.workers, count)
	crew.next.Store(int32(active))
	crew.wave.Add(active - 1)
	for i := 1; i < active; i++ {
		crew.work <- i
	}
	crew.encodeWave(0)
	crew.wave.Wait()
	crew.task = nil
}

func (crew *primaryFoldCrew) run() {
	for lane := <-crew.work; lane != 0; lane = <-crew.work {
		crew.encodeWave(lane)
		crew.wave.Done()
	}
	crew.wave.Done()
}

func (crew *primaryFoldCrew) encodeWave(first int) {
	lane := &crew.lanes[first]
	for i := first; i < crew.count; i = int(crew.next.Add(1)) - 1 {
		if crew.task != nil {
			crew.task(lane, i)
		} else {
			crew.leaves[i].ok = crew.encodeLeaf(lane, &crew.pending[i], &crew.leaves[i].primaryFoldedLeaf)
		}
		if crew.count <= crew.workers {
			return
		}
	}
}

func (crew *primaryFoldCrew) encodeLeaf(
	lane *primaryFoldLane, pending *filePrimaryPendingParent, dst *primaryFoldedLeaf,
) bool {
	dst.firstKey = dst.firstKey[:0]
	dst.rows, dst.was = 0, 0
	c := crew.table
	lease, err := c.cache.Acquire(pending.volatileRef)
	if err != nil {
		return false
	}
	defer lease.Release()
	if storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafCompact {
		return false
	}
	var ok bool
	lane.stripe, ok = storeio.AdmittedCachedCompactPrimaryStripePage(
		lease.Header(), lease.Page(), c.storeID, pending.leafRoute.Bucket,
	)
	if !ok {
		lane.stripe = storeio.CompactPrimaryStripeView{}
		return false
	}
	// Copy the image and first key before detaching the planner. The
	// cache page stays pinned until no lane or builder can refer to it.
	defer func() {
		lane.builder.ClearBorrowed()
		lane.stripe = storeio.CompactPrimaryStripeView{}
	}()
	if cap(dst.image) < storeio.CommonPrimaryLeafMaxExtentBytes {
		dst.image = make([]byte, storeio.CommonPrimaryLeafMaxExtentBytes)
	}
	origPage := lane.page
	lane.page = dst.image[:storeio.CommonPrimaryLeafMaxExtentBytes]
	leaf, err := c.encodeFoldedPrimaryLeaf(
		lane, nil, crew.base, crew.visible, pending.volatileRef, lease.Page(), &lane.stripe,
		pending.leafRoute.Bucket, crew.generation,
	)
	lane.page = origPage
	// A new lane plans its first actual leaf in full. Subsequent folds
	// may retain codecs, including across crew restarts. Periodic searches
	// still run so a changing distribution can choose a smaller encoding.
	if err == nil && leaf.rows > 0 && c.overlay().pendingBucket(pending.leafRoute.Bucket) {
		lane.builder.SetKeepCodecs(true)
	}
	if err != nil || leaf.rows == 0 && leaf.was > 0 {
		// The writer notes the keys of emptied leaves from their pages.
		return false
	}
	if sameBackingArray(leaf.image, dst.image) {
		dst.image = leaf.image
	} else {
		dst.image = append(dst.image[:0], leaf.image...)
	}
	if leaf.rows > 0 && leaf.rows < leaf.was {
		dst.firstKey = append(dst.firstKey, leaf.firstKey...)
	}
	dst.rows, dst.was = leaf.rows, leaf.was
	return true
}

func sameBackingArray(a, b []byte) bool {
	return len(a) > 0 && cap(a) > 0 && cap(a) <= cap(b) &&
		&a[:cap(a)][cap(a)-1] == &b[:cap(b)][cap(b)-1]
}

// finish ends the crew's goroutines and gives its memory back.
func (crew *primaryFoldCrew) finish() {
	crew.wave.Add(crew.workers - 1)
	for range crew.workers - 1 {
		crew.work <- 0
	}
	crew.wave.Wait()
	for i := range crew.lanes[:crew.workers] {
		crew.lanes[i].detach()
	}
	crew.releaseWriterPages()
	crew.table, crew.base, crew.visible, crew.pending = nil, nil, nil, nil
	primaryFoldCrews.put(crew)
}

// errPrimaryFoldNeedsWriter reports a leaf that needs new overflow pages.
var errPrimaryFoldNeedsWriter = errors.New("vibedb: leaf needs the checkpoint's writer")

// encodeFoldedPrimaryLeaf builds a checkpoint's image of one leaf from its page
// and its waiting overlay rows. The result borrows lane until its next use. tx
// takes the leaf's new overflow pages; without one, a leaf that needs them is
// errPrimaryFoldNeedsWriter.
func (c *Table) encodeFoldedPrimaryLeaf(
	lane *primaryFoldLane, tx *storeio.WriteTransaction,
	base, visible *fileStoreState, source storeio.PageRef, page []byte,
	stripe *storeio.CompactPrimaryStripeView, bucket storeio.BucketID, generation uint64,
) (primaryFoldedLeaf, error) {
	image, rows, firstKey, merged, err := c.foldPrimaryColumns(
		lane, base, visible, source, page, stripe, bucket, generation,
	)
	if merged || err != nil {
		return primaryFoldedLeaf{image: image, firstKey: firstKey, rows: rows, was: stripe.Len()}, err
	}
	records, err := stripe.RenderRecordsWithScratch(lane.rowScratch())
	if err != nil {
		return primaryFoldedLeaf{}, fmt.Errorf(
			"render compact checkpoint bucket=%d rows=%d: %w", bucket, stripe.Len(), err,
		)
	}
	if c.overlay().pendingBucket(bucket) {
		// applyBucket can substitute borrowed overlay slices into the row
		// workspace. Clear those headers after encoding on every return.
		// The first key itself remains borrowed until the caller copies it.
		defer clear(records[:cap(records)])
		_, waiting := c.overlay().pendingBucketDeltas(bucket)
		records = slices.Grow(records, max(waiting, 0))
		records, err = c.overlay().applyBucket(records, bucket, visible.root.Generation)
		if err != nil {
			return primaryFoldedLeaf{}, fmt.Errorf(
				"apply compact checkpoint overlay bucket=%d base_rows=%d: %w", bucket, stripe.Len(), err,
			)
		}
		if !primarySlotGeometryMaintained(visible.root) &&
			(stripe.Len() >= storeio.CommonPrimaryLeafWideSlots || c.overlay().bucketMultiSlot(bucket)) {
			// Overlay inserts on an unindexed >=256-row leaf carry
			// overlay-local 8-bit slots that are independent of
			// base posting slots. Clear slots before re-encoding so
			// a folded <=256-row unindexed leaf uses canonical rank
			// slots without duplicate-slot collisions.
			for row := range records {
				records[row].Slot = 0
			}
		}
	}
	for row := range records {
		head := records[row].Value.Overflow
		if !records[row].Value.IsOverflow() || head.Offset < base.fileEnd {
			continue
		}
		if tx == nil {
			return primaryFoldedLeaf{}, errPrimaryFoldNeedsWriter
		}
		records[row].Value.Overflow, err = c.restagePrimaryOverflowChain(
			tx, head, c.primaryLeafBounds(visible), generation,
		)
		if err != nil {
			return primaryFoldedLeaf{}, err
		}
	}
	header := stripe.Header()
	header.Generation = generation
	lane.builder.SetBaseFSSTHint(stripe)
	image, err = storeio.EncodeBestCompactPrimaryStripe(lane.page, header, c.storeID, records, lane.builder)
	lane.builder.SetBaseFSSTHint(nil)
	if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
		if tx == nil {
			return primaryFoldedLeaf{}, errPrimaryFoldNeedsWriter
		}
		image, err = c.encodeFullLeafWithOverflow(lane, tx, header, records, generation)
	}
	if err != nil {
		return primaryFoldedLeaf{}, fmt.Errorf(
			"encode compact checkpoint bucket=%d rows=%d: %w", bucket, len(records), err,
		)
	}
	leaf := primaryFoldedLeaf{image: image, rows: len(records), was: stripe.Len()}
	if len(records) > 0 {
		leaf.firstKey = records[0].Key
	}
	return leaf, nil
}
