package durable

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibemem/memlife"
)

// Sorted ingest.
//
// IngestSorted applies a strictly ascending run of puts and deletes to an
// existing table bottom-up, the way a B-tree bulk merge does (InnoDB sorted
// index builds, PostgreSQL nbtsort, LMDB MDB_APPEND), but into a live graph:
//
//   - The run is merged with the graph leaf by leaf. A leaf whose key range
//     receives no row is kept by reference. A leaf that does is decoded once,
//     merged with its rows, and cut into full leaves; every output leaf is
//     encoded once (its size is probed a few times near the previous leaf's
//     row count, as the bulk planner does).
//   - Rows past the last key of a full leaf, such as an append, start new
//     leaves after it and never rewrite it.
//   - Output leaves are spliced into their tablet. When a tablet runs out of
//     leaf identities or anchor space, the overflow goes into new sibling
//     tablets; when the tablet still has leaves to the right of the splice,
//     those leaves are first moved to new tablets by rewriting only their page
//     header (RebucketCompactPrimaryLeaf), never their rows.
//
// Each step publishes one structural generation through the same commit that
// leaf splits use, so routing, catalog, resident router and retirement follow
// the engine's ordinary rules: a retired page becomes reusable only after a
// durable root no longer references it. Inside a redo-owned window those
// generations are not flushed one by one; IngestSorted makes the last of them
// durable before it returns, and the caller's redo log covers a crash in
// between: every published generation holds a prefix of the run, and replay
// is an upsert.
//
// Exact (secondary and unique) indexes are maintained in the same generation
// as the leaves: a step captures the old contribution of every leaf it
// rewrites or moves and the new one of every leaf it writes, and the
// structural commit splices the sorted difference into the term leaves
// (store_file_primary_ingest_index.go). An indexed table keeps 256-slot leaf
// geometry, so its output leaves hold at most 256 rows. Uniqueness is the
// caller's contract: the run's final image must satisfy every unique index,
// as a staged commit's validated write set does; intermediate generations of
// one call may hold a value on two keys while it moves between them.
//
// Tables with full-text indexes, columnar tables and opaque checkpoint group
// members are refused with ErrIngestUnsupported; their callers use Update.

// IngestSource yields the mutations of a sorted run in strictly ascending key
// order. key and value are borrowed only until the next call.
//
// Mark records the source position such that, after Rewind, Next returns the
// row it returned last (or reports the end again if it last reported the
// end). IngestSorted marks at the start of each publication step and rewinds
// when a step must be redone with a different tablet layout.
type IngestSource interface {
	Next() (key, value []byte, remove, ok bool, err error)
	Mark()
	Rewind() error
}

// IngestStats counts what one IngestSorted call did.
type IngestStats struct {
	// Rows is the number of mutations read.
	Rows uint64
	// Inserted, Replaced and Deleted classify them against the table.
	Inserted, Replaced, Deleted uint64
	// LeavesWritten counts encoded output leaves, LeavesRewritten the input
	// leaves they replaced, and LeavesMoved leaves moved between tablets.
	LeavesWritten, LeavesRewritten, LeavesMoved uint64
	// Generations counts structural publications.
	Generations uint64
}

var (
	// ErrIngestUnsupported reports a table IngestSorted cannot build into.
	ErrIngestUnsupported = errors.New("vibedb: table does not support sorted ingest")
	// ErrIngestOrder reports a source whose keys are not strictly ascending.
	ErrIngestOrder = errors.New("vibedb: sorted ingest keys must be strictly ascending")
)

// Step bounds. Variables so tests can force many steps, carried windows and
// tablet splits on small inputs.
var (
	// ingestLeavesPerGeneration bounds the leaves one publication writes, so
	// the committer stages at most 16 MiB of leaves per generation.
	ingestLeavesPerGeneration = 256
	// ingestMoveLeavesPerGeneration bounds one tablet-suffix move step.
	ingestMoveLeavesPerGeneration = 256
	// ingestTabletLeafLimit is the starting leaf limit per tablet.
	ingestTabletLeafLimit = storeio.TabletLocalIdentityLocalCount
	// ingestTabletFillLeaves is where rows added past a tablet's last leaf start
	// the next tablet. The free half lets every leaf split once in place, before
	// leaves have to move to another tablet.
	ingestTabletFillLeaves = storeio.TabletLocalIdentityLocalCount / 2
)

const (
	// ingestFullLeafBytes: a leaf at least this large is full enough that rows
	// beyond its last key start a new leaf instead of rewriting it.
	ingestFullLeafBytes = 32 << 10
	// ingestIndexedFillRows targets 75% fill (192 of 256 slots) when bulk
	// ingesting into a table with stable posting slots, leaving B-tree
	// headroom so post-load inserts avoid immediate structural split barriers.
	ingestIndexedFillRows = storeio.CommonPrimaryLeafWideSlots * 3 / 4
)

// errIngestTabletFull aborts a step whose splice needs more leaves than its
// tablet holds while leaves remain to the right of the splice.
type errIngestTabletFull struct{ from int }

func (e errIngestTabletFull) Error() string { return "vibedb: ingest tablet full" }

// ingestRowSpan locates one pending row's bytes in the workspace arena.
type ingestRowSpan struct {
	keyStart, keyEnd     int
	valueStart, valueEnd int
	overflow             storeio.PageRef
}

// ingestWorkspace is the writer-owned state of IngestSorted. Every buffer is
// reused across steps and calls, so steady-state ingest allocates nothing per
// row.
type ingestWorkspace struct {
	src       IngestSource
	stats     IngestStats
	canonical bool

	hasBulkShape      bool
	bulkHoles         int
	bulkStaticBytes   int
	bulkSegLens       []uint16
	bulkHeadLens      []uint16
	bulkHoleLens      []uint16
	bulkHoleSrc       interface{ BulkRowHoleLens() []uint16 }
	savedBulkShape    bool
	savedBulkHoleLens []uint16

	// head is the next unconsumed source row, borrowed from the source.
	headKey, headValue []byte
	headUnchecked      bool // headValue is still as the source gave it
	headRemove, headOK bool
	// lastKey is the previous source key, for the order check.
	lastKey []byte
	srcDone bool

	// Saved at the start of each step, restored when the step is redone.
	savedStats             IngestStats
	savedSpans             []ingestRowSpan
	savedArena             []byte
	savedHeadOK, savedDone bool
	savedLastKey           []byte
	maxKey                 []byte

	// Pending output rows: the cutter window. Spans[spanHead:] index arena[arenaHead:].
	spans     []ingestRowSpan
	arena     []byte
	spanHead  int
	arenaHead int
	holeHead  int
	records   []storeio.CommonPrimaryLeafRecord
	hint      int
	// rows is the most rows one output leaf holds: 256 when the table keeps
	// stable posting slots.
	rows int

	// Per step.
	final      []storeio.SegmentedTabletRouterLeaf
	sibling    []storeio.SegmentedTabletRouterLeaf
	retired    []storeio.PageRef
	overflow   []storeio.PageRef
	fences     []byte
	used       [storeio.TabletLocalIdentityLocalCount / 64]uint64
	tabletID   uint32
	siblingID  uint32
	siblingOn  bool
	siblingFlr []byte
	keep       int // leaves of the source tablet kept after the splice
	cur        int // index of the source leaf being merged
	probeAt    int // pending rows before the next fit probe
	leaves     int // leaves written this step
	delta      int64
	prevMax    []byte // last key of the leaf before the next output leaf
	nextFence  []byte // fence the next output leaf must carry, if set
	firstOut   bool
	limit      int // leaf limit per tablet (lowered when anchors overflow)
	generation uint64
	state      *fileStoreState
	tx         *storeio.WriteTransaction
	ahead      ingestAhead
	appendWave ingestAppendWave
	crew       *primaryFoldCrew // started by the first round of several leaves
	changes    []storeio.CompactPrimaryChange
	typedEnc   storeio.CompactPrimaryTypedIngestEncoder
	typedWin   []storeio.TypedIngestColumn
}

// hasRoom reports whether a tablet of the given leaves takes another one.
func (ws *ingestWorkspace) hasRoom(leaves int) bool {
	return leaves < ws.limit && (ws.keep != 0 || leaves < ingestTabletFillLeaves)
}

// CanIngestSorted reports whether IngestSorted can build into the table.
func (c *Table) CanIngestSorted() bool {
	if c == nil {
		return false
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	return c.ingestSupportedLocked() == nil
}

func (c *Table) ingestSupportedLocked() error {
	if c.closed || c.committer == nil {
		return ErrClosed
	}
	state := c.state.Load()
	if state == nil {
		return ErrClosed
	}
	switch {
	case c.isColumnar(), c.checkpointGroup.Load() != nil,
		state.root.Options&storeio.StateOptionTinIndexes != 0,
		c.options.PageSize != 4096,
		c.options.MaxPageSize < storeio.CommonPrimaryLeafMaxExtentBytes:
		return ErrIngestUnsupported
	}
	return nil
}

// Typed input can only populate a new, unindexed table. Check for indexes
// before flushing and check emptiness against the resulting physical graph.
func (c *Table) prepareIngestLocked(typed bool) error {
	if err := c.ingestSupportedLocked(); err != nil {
		return err
	}
	if err := c.PersistenceError(); err != nil {
		return err
	}
	if typed && c.primaryExactActive() {
		return ErrIngestUnsupported
	}
	if err := c.flushPendingForStructural(); err != nil {
		return err
	}
	if typed && !c.IsEmpty() {
		return ErrIngestUnsupported
	}
	return nil
}

// Even a failed run may have published a prefix covered by the caller's redo log.
func (c *Table) finishIngestLocked(ws *ingestWorkspace, result *error) {
	c.ingestDeferFlush = false
	if (c.redoOwned || c.syncDeferral.Deferred()) && ws.stats.Generations != 0 {
		*result = errors.Join(*result, c.flushPublishedPhysicalLocked())
	}
}

// IngestSorted applies src to the table bottom-up. See the comment at the top
// of this file. On error the table holds a prefix of src, at a published
// generation, and the caller must replay the run from its own redo position.
func (c *Table) IngestSorted(src IngestSource) (stats IngestStats, err error) {
	if c == nil || src == nil {
		return IngestStats{}, ErrClosed
	}
	if err := c.rejectCheckpointGroupOwner(); err != nil {
		return IngestStats{}, err
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if err := c.prepareIngestLocked(false); err != nil {
		return IngestStats{}, err
	}
	ws := ingestWorkspacePool.Get()
	ws.reset(src)
	root := c.state.Load().root
	if primarySlotGeometryMaintained(root) {
		ws.rows = ingestIndexedFillRows
	} else if root.DocumentCount != 0 && ws.rows > storeio.CommonPrimaryLeafWideSlots {
		// Incremental merges into a non-empty unindexed table cap rewritten
		// leaves at 256 rows instead of 4,096 so small random-PK commits do
		// not re-encode whole 4 KiB-row stripes on every merge. Empty-table
		// initial loads keep CompactPrimaryStripeMaxRows for peak density.
		ws.rows = storeio.CommonPrimaryLeafWideSlots
	}
	if c.primaryExactActive() {
		if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
			ingestWorkspacePool.Put(ws)
			return IngestStats{}, err
		}
	}
	defer func() {
		if ws.crew != nil {
			ws.crew.finish()
			ws.crew = nil
		}
		ingestWorkspacePool.Put(ws)
		if c.primaryUnifiedBuilder != nil {
			if !c.syncDeferral.Deferred() {
				c.primaryUnifiedBuilder.SetBulkFSSTHints(false)
			}
			c.primaryUnifiedBuilder.SetBulkCanonical(false)
			c.primaryUnifiedBuilder.SetBulkFixedSchema(0, 0, nil, nil)
		}
	}()
	if c.primaryUnifiedBuilder != nil {
		c.primaryUnifiedBuilder.SetBulkFSSTHints(true)
		c.primaryUnifiedBuilder.SetBulkCanonical(ws.canonical)
	}
	if err := c.ingestAdvance(ws, true); err != nil {
		return ws.stats, err
	}
	deferFlush := c.redoOwned || c.syncDeferral.Deferred()
	c.ingestDeferFlush = deferFlush
	defer c.finishIngestLocked(ws, &err)
	flushed := false
	lastMarkedDurable := c.committer.DurableGeneration()
	lastRequestedGen := lastMarkedDurable
	for ws.headOK || ws.pendingSpans() != 0 {
		if deferFlush && ws.stats.Generations > 0 && c.cache != nil {
			if dg := c.committer.DurableGeneration(); dg > lastMarkedDurable {
				if err := c.completePhysicalDurabilityLocked(dg); err != nil {
					return ws.stats, err
				}
				lastMarkedDurable = dg
			}
			dirty, capacity := c.cache.DirtyWindow()
			stepBytes := uint64(ingestLeavesPerGeneration) * uint64(storeio.CommonPrimaryLeafMaxExtentBytes)
			if capacity > 0 && dirty >= capacity/2 && lastRequestedGen <= lastMarkedDurable {
				if pub := c.committer.PublishedGeneration(); pub > lastRequestedGen {
					lastRequestedGen = c.committer.RequestCheckpoint()
				}
			}
			if capacity > 0 && (dirty+stepBytes > capacity*9/10 || c.committer.NeedsFrameCheckpointFor(c.options.maxTransactionPages)) {
				if err := c.flushPublishedPhysicalLocked(); err != nil {
					return ws.stats, err
				}
				lastMarkedDurable = c.committer.DurableGeneration()
				lastRequestedGen = lastMarkedDurable
				flushed = true
			}
		}
		ws.save()
		err := c.ingestStep(ws)
		if err == nil {
			flushed = false
			continue
		}
		var full errIngestTabletFull
		pressure := (errors.Is(err, storeio.ErrCheckpointRequired) || errors.Is(err, storeio.ErrPageCachePinned)) && deferFlush && !flushed
		anchors := (errors.Is(err, ErrPrimaryMacroSplitRequired) ||
			errors.Is(err, storeio.ErrSegmentedTabletRouterNoSpace)) && ws.limit > 8
		if !errors.As(err, &full) && !pressure && !anchors {
			return ws.stats, fmt.Errorf("ingest step (flushed %v): %w", flushed, err)
		}
		if err := c.ingestRestore(ws); err != nil {
			return ws.stats, err
		}
		switch {
		case pressure:
			// The committer holds every unflushed generation of the window;
			// make them durable and redo the step.
			if err := c.flushPublishedPhysicalLocked(); err != nil {
				return ws.stats, err
			}
			flushed = true
		case anchors:
			// The tablet's anchors cannot hold that many leaves: redo the
			// step with a lower per-tablet limit.
			ws.limit = ws.limit * 7 / 8
		default:
			err := c.ingestMoveTabletSuffix(ws, full.from)
			if (errors.Is(err, storeio.ErrCheckpointRequired) || errors.Is(err, storeio.ErrPageCachePinned)) && deferFlush {
				// Each move is its own generation and re-reads the tablet,
				// so after relief it simply resumes.
				if err = c.flushPublishedPhysicalLocked(); err == nil {
					err = c.ingestMoveTabletSuffix(ws, full.from)
				}
			}
			if err != nil {
				return ws.stats, fmt.Errorf("ingest move: %w", err)
			}
		}
	}
	c.maybePreGrowAdaptiveJournalLocked()
	return ws.stats, nil
}

// save records the step's starting point: the carried window, the head and
// the source position.
func (ws *ingestWorkspace) save() {
	ws.savedStats = ws.stats
	liveSpans := ws.spans[ws.spanHead:]
	if ws.arenaHead == 0 {
		ws.savedSpans = append(ws.savedSpans[:0], liveSpans...)
		ws.savedArena = append(ws.savedArena[:0], ws.arena...)
	} else {
		base := ws.arenaHead
		if cap(ws.savedSpans) < len(liveSpans) {
			ws.savedSpans = make([]ingestRowSpan, len(liveSpans))
		} else {
			ws.savedSpans = ws.savedSpans[:len(liveSpans)]
		}
		for i, s := range liveSpans {
			ws.savedSpans[i] = ingestRowSpan{
				keyStart:   s.keyStart - base,
				keyEnd:     s.keyEnd - base,
				valueStart: s.valueStart - base,
				valueEnd:   s.valueEnd - base,
				overflow:   s.overflow,
			}
		}
		ws.savedArena = append(ws.savedArena[:0], ws.arena[base:]...)
	}
	ws.savedHeadOK, ws.savedDone = ws.headOK, ws.srcDone
	ws.savedLastKey = append(ws.savedLastKey[:0], ws.lastKey...)
	ws.savedBulkShape = ws.hasBulkShape
	ws.savedBulkHoleLens = append(ws.savedBulkHoleLens[:0], ws.bulkHoleLens[ws.holeHead:]...)
	ws.src.Mark()
}

// ingestRestore rewinds an aborted step to its starting point.
func (c *Table) ingestRestore(ws *ingestWorkspace) error {
	ws.stats, ws.probeAt = ws.savedStats, 0
	ws.ahead.reset()
	ws.spans = append(ws.spans[:0], ws.savedSpans...)
	ws.arena = append(ws.arena[:0], ws.savedArena...)
	ws.spanHead, ws.arenaHead, ws.holeHead = 0, 0, 0
	ws.lastKey = append(ws.lastKey[:0], ws.savedLastKey...)
	ws.hasBulkShape = ws.savedBulkShape
	ws.bulkHoleLens = append(ws.bulkHoleLens[:0], ws.savedBulkHoleLens...)
	if err := ws.src.Rewind(); err != nil {
		return err
	}
	ws.headOK, ws.srcDone = false, false
	if !ws.savedHeadOK {
		ws.srcDone = ws.savedDone
		return nil
	}
	return c.ingestAdvance(ws, false)
}

var ingestWorkspacePool = memlife.NewPool(nil, (*ingestWorkspace).recycle)

const (
	ingestPoolMaxArenaBytes = 256 << 10
	ingestPoolMaxSpans      = 1024
)

func (ws *ingestWorkspace) recycle() bool {
	if ws.ahead.oversized() || cap(ws.arena) > ingestPoolMaxArenaBytes || cap(ws.savedArena) > ingestPoolMaxArenaBytes ||
		cap(ws.spans) > ingestPoolMaxSpans || cap(ws.savedSpans) > ingestPoolMaxSpans {
		return false
	}
	ws.ahead.reset()
	ws.appendWave.reset(ingestAppendMaxBytes)
	// Ahead leaves borrow router fences even after a shorter final round.
	ws.ahead.leaves = memlife.ResetSlice(ws.ahead.leaves[:cap(ws.ahead.leaves)], ingestPoolMaxSpans)
	*ws = ingestWorkspace{
		ahead:             ws.ahead,
		appendWave:        ws.appendWave,
		records:           memlife.ResetSlice(ws.records[:cap(ws.records)], ingestPoolMaxSpans),
		final:             memlife.ResetSlice(ws.final[:cap(ws.final)], ingestPoolMaxSpans),
		sibling:           memlife.ResetSlice(ws.sibling[:cap(ws.sibling)], ingestPoolMaxSpans),
		retired:           memlife.ReuseCap(ws.retired, ingestPoolMaxSpans),
		overflow:          memlife.ReuseCap(ws.overflow, ingestPoolMaxSpans),
		typedWin:          memlife.ResetSlice(ws.typedWin[:cap(ws.typedWin)], MaxTypedTupleColumns),
		changes:           memlife.ResetSlice(ws.changes[:cap(ws.changes)], ingestPoolMaxSpans),
		spans:             memlife.ReuseCap(ws.spans, ingestPoolMaxSpans),
		savedSpans:        memlife.ReuseCap(ws.savedSpans, ingestPoolMaxSpans),
		arena:             memlife.ReuseBytes(ws.arena, ingestPoolMaxArenaBytes),
		savedArena:        memlife.ReuseBytes(ws.savedArena, ingestPoolMaxArenaBytes),
		lastKey:           memlife.ReuseBytes(ws.lastKey, storeio.CommonPrimaryLeafMaxKeyBytes),
		savedLastKey:      memlife.ReuseBytes(ws.savedLastKey, storeio.CommonPrimaryLeafMaxKeyBytes),
		prevMax:           memlife.ReuseBytes(ws.prevMax, storeio.CommonPrimaryLeafMaxKeyBytes),
		maxKey:            memlife.ReuseBytes(ws.maxKey, storeio.CommonPrimaryLeafMaxKeyBytes),
		fences:            memlife.ReuseBytes(ws.fences, ingestPoolMaxArenaBytes),
		bulkHoleLens:      memlife.ReuseCap(ws.bulkHoleLens, ingestPoolMaxArenaBytes/2),
		savedBulkHoleLens: memlife.ReuseCap(ws.savedBulkHoleLens, ingestPoolMaxArenaBytes/2),
	}
	return true
}

func (ws *ingestWorkspace) reset(src IngestSource) {
	ws.src, ws.stats = src, IngestStats{}
	if cs, ok := src.(interface{ PrevalidatedCanonical() bool }); ok {
		ws.canonical = cs.PrevalidatedCanonical()
	} else {
		ws.canonical = false
	}
	ws.hasBulkShape = false
	ws.bulkHoles = 0
	ws.bulkStaticBytes = 0
	ws.bulkSegLens = nil
	ws.bulkHeadLens = nil
	ws.bulkHoleSrc = nil
	ws.bulkHoleLens = ws.bulkHoleLens[:0]
	if fs, ok := src.(interface {
		BulkFixedSchema() (holes int, segLens []uint16, ok bool)
		BulkRowHoleLens() []uint16
	}); ok {
		if holes, segLens, fok := fs.BulkFixedSchema(); fok && holes > 0 && len(segLens) == holes+1 {
			staticBytes := 0
			for _, l := range segLens {
				staticBytes += int(l)
			}
			ws.hasBulkShape = true
			ws.bulkHoles = holes
			ws.bulkStaticBytes = staticBytes
			ws.bulkSegLens = segLens
			ws.bulkHoleSrc = fs
		}
	}
	ws.ahead.reset()
	ws.appendWave.reset(ingestAppendMaxBytes)
	ws.headOK, ws.srcDone = false, false
	ws.lastKey = ws.lastKey[:0]
	ws.spans, ws.arena = ws.spans[:0], ws.arena[:0]
	ws.spanHead, ws.arenaHead, ws.holeHead = 0, 0, 0
	ws.hint = 0
	ws.limit, ws.keep = ingestTabletLeafLimit, 0
	ws.rows = storeio.CompactPrimaryStripeMaxRows
}

// ingestCheckHead validates and canonicalizes the head's document. Rows read
// ahead for a merge are checked by the goroutine that merges them instead.
func (c *Table) ingestCheckHead(ws *ingestWorkspace) error {
	if !ws.headUnchecked {
		return nil
	}
	if err := c.validatePrimarySchema(ws.headValue); err != nil {
		return err
	}
	value, err := c.canonicalPrimaryMutationValue(ws.headValue)
	if err != nil {
		return err
	}
	if len(value) > c.options.MaxDocumentBytes {
		return ErrDocumentTooLarge
	}
	ws.headValue, ws.headUnchecked = value, false
	return nil
}

// ingestAdvance reads the next source row into head.
func (c *Table) ingestAdvance(ws *ingestWorkspace, count bool) error {
	if ws.ahead.active {
		ws.aheadRow()
		return nil
	}
	ws.headOK = false
	if ws.srcDone {
		return nil
	}
	key, value, remove, ok, err := ws.src.Next()
	if err != nil {
		return err
	}
	if !ok {
		ws.srcDone = true
		return nil
	}
	if len(key) == 0 || len(key) > c.options.MaxKeyBytes ||
		len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return ErrKeyTooLarge
	}
	if count {
		if ws.stats.Rows != 0 && bytes.Compare(ws.lastKey, key) >= 0 {
			return ErrIngestOrder
		}
		ws.lastKey = append(ws.lastKey[:0], key...)
		ws.stats.Rows++
	}
	unchecked := false
	if !remove {
		if len(value) == 0 || len(value) > c.options.MaxDocumentBytes {
			return ErrDocumentTooLarge
		}
		if !c.options.OpaqueValues && !ws.canonical {
			unchecked = true
		}
	}
	ws.headKey, ws.headValue, ws.headRemove, ws.headOK = key, value, remove, true
	ws.headUnchecked = unchecked
	if ws.hasBulkShape {
		ws.bulkHeadLens = ws.bulkHoleSrc.BulkRowHoleLens()
	}
	return nil
}

// headBefore reports whether the next source row sorts below upper (nil means
// unbounded).
func (ws *ingestWorkspace) headBefore(upper []byte) bool {
	return ws.headOK && (upper == nil || bytes.Compare(ws.headKey, upper) < 0)
}

func (ws *ingestWorkspace) nextKey() []byte {
	if ws.pendingSpans() != 0 {
		s := ws.firstSpan()
		return ws.arena[s.keyStart:s.keyEnd]
	}
	return ws.headKey
}

// acquireIngestTabletPath resolves first, acquires the routing path, and
// enumerates its tablet leaves, leaving the path pinned on success.
func (c *Table) acquireIngestTabletPath(
	path *filePrimaryMutationPath, state *fileStoreState, first []byte,
) ([]structuralLeaf, storeio.ResidentPrimaryRoute, error) {
	route, err := c.currentPrimaryResidentRoute(state, first)
	if err != nil {
		return nil, storeio.ResidentPrimaryRoute{}, err
	}
	if err := c.acquirePrimaryRoutingPath(path, state, first, route); err != nil {
		return nil, storeio.ResidentPrimaryRoute{}, err
	}
	current, err := c.enumeratePathTabletLeaves(path)
	if err != nil {
		path.Release()
		return nil, storeio.ResidentPrimaryRoute{}, err
	}
	return current, route, nil
}

// acquireIngestPath leaves the path pinned on success. A retry resolves
// the key again because the tablet layout may have changed.
func (c *Table) acquireIngestPath(
	ws *ingestWorkspace, path *filePrimaryMutationPath, state *fileStoreState, first []byte,
) ([]structuralLeaf, int, error) {
	current, route, err := c.acquireIngestTabletPath(path, state, first)
	if err != nil {
		return nil, 0, err
	}
	start := structuralIndexOfBucket(current, route.Bucket)
	if start < 0 {
		path.Release()
		return nil, 0, storeio.ErrSegmentedTabletRouterCorrupt
	}
	ws.tabletID, _, _ = storeio.SplitTabletLocalIdentityBucket(uint32(route.Bucket))
	ws.state = state
	return current, start, nil
}

func (ws *ingestWorkspace) beginStep(tx *storeio.WriteTransaction, current []structuralLeaf, start int) {
	ws.tx = tx
	ws.final, ws.sibling, ws.retired = ws.final[:0], ws.sibling[:0], ws.retired[:0]
	ws.fences = ws.fences[:0]
	if cap(ws.fences) < (ingestLeavesPerGeneration+8)*storeio.CommonPrimaryLeafMaxKeyBytes {
		ws.fences = make([]byte, 0, (ingestLeavesPerGeneration+8)*storeio.CommonPrimaryLeafMaxKeyBytes)
	}
	ws.siblingOn, ws.siblingFlr = false, nil
	ws.leaves, ws.delta = 0, 0
	ws.generation = ws.state.root.Generation + 1
	clear(ws.used[:])
	for i := range current {
		id := current[i].localID
		ws.used[id>>6] |= 1 << (id & 63)
	}
	for i := 0; i < start; i++ {
		ws.final = append(ws.final, structuralRouterLeaf(current[i]))
	}
}

func (c *Table) finishIngestStep(ws *ingestWorkspace, direct bool) (
	[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef, *primaryLocalizedLeafSplit, error,
) {
	ws.final[0].Fence = nil
	if direct && ws.siblingOn {
		return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
	}
	c.structuralCountDelta = ws.delta
	var split *primaryLocalizedLeafSplit
	if ws.siblingOn {
		split = &primaryLocalizedLeafSplit{macro: &primaryMacroTabletSplit{
			tabletID: ws.siblingID, floor: ws.siblingFlr, leaves: ws.sibling,
		}}
	}
	return ws.final, ws.retired, split, nil
}

// ingestStep publishes one structural generation over the tablet that routes
// the next pending key.
func (c *Table) ingestStep(ws *ingestWorkspace) error {
	state := c.state.Load()
	if state == nil {
		return ErrClosed
	}
	first := ws.nextKey()
	var path filePrimaryMutationPath
	current, start, err := c.acquireIngestPath(ws, &path, state, first)
	if err != nil {
		return err
	}
	defer path.Release()
	router := c.primaryRouter.Load()
	lastRoute, ok := router.ResolveBucketID(current[len(current)-1].bucket)
	if !ok {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	tabletUpper, _ := router.UpperFence(lastRoute)
	before := ws.stats
	commitErr := c.commitPrimaryStructural(
		state, &path, structuralIngest,
		func(tx *storeio.WriteTransaction) (
			[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
			*primaryLocalizedLeafSplit, error,
		) {
			ws.beginStep(tx, current, start)
			defer func() { ws.tx = nil }()
			// Every bucket this step rewrites captures its old
			// contribution; every other bucket it writes is new.
			c.structuralExactOldReady = c.primaryExactActive()
			if err := c.ingestStage(ws, current, start, tabletUpper); err != nil {
				return nil, nil, nil, err
			}
			return c.finishIngestStep(ws, path.directLeaf)
		},
	)
	if commitErr != nil {
		// The source rows a failed step consumed are gone from the source:
		// the caller must replay from its redo position.
		ws.stats = before
		return commitErr
	}
	ws.stats.Generations++
	return nil
}

// ingestStage runs inside the step's write transaction. It walks the tablet
// from leaf start, merges the source into it and builds the tablet's final
// leaf list (and an optional new right sibling).
func (c *Table) ingestStage(
	ws *ingestWorkspace, current []structuralLeaf, start int,
	tabletUpper []byte,
) error {
	j := start
	for ; j < len(current); j++ {
		upper := tabletUpper
		if j+1 < len(current) {
			upper = current[j+1].fence
		}
		ws.keep, ws.cur = len(current)-j-1, j
		pendingHere := ws.pendingSpans() != 0 && j == start
		if !pendingHere && !ws.headBefore(upper) {
			if j == start {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			if !ws.headBefore(tabletUpper) {
				break // nothing more for this tablet
			}
			ws.final = append(ws.final, structuralRouterLeaf(current[j]))
			continue
		}
		if j > start && ws.leaves >= ingestLeavesPerGeneration && !ws.ahead.active {
			break
		}
		if err := c.ingestReadAhead(ws, current, j, tabletUpper); err != nil {
			return err
		}
		if placed, err := c.ingestPlaceAhead(ws, j); err != nil {
			return err
		} else if placed {
			continue
		}
		stop, err := c.ingestLeaf(ws, current[j], j == 0, upper)
		if err != nil {
			return err
		}
		if stop {
			j++
			break
		}
	}
	for ; j < len(current); j++ {
		ws.final = append(ws.final, structuralRouterLeaf(current[j]))
	}
	if len(ws.final) == 0 {
		// Every row of the tablet was deleted. A tablet keeps one leaf: an
		// empty leaf under the first identity it held.
		ref, err := c.ingestEncode(ws, current[0].bucket, nil, nil)
		if err != nil {
			return err
		}
		ws.final = append(ws.final, storeio.SegmentedTabletRouterLeaf{
			LocalID: current[0].localID, Ref: ref,
		})
	}
	return nil
}
