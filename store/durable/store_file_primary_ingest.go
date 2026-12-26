package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math/bits"
	"sync"

	"github.com/thesyncim/vibedb/internal/storeio"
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
	// payload is the fit's encoding of the next leaf's payloadRows rows,
	// valid until the builder is used again.
	payload     []byte
	payloadRows int
	leaves      int // leaves written this step
	delta       int64
	prevMax     []byte // last key of the leaf before the next output leaf
	nextFence   []byte // fence the next output leaf must carry, if set
	firstOut    bool
	limit       int // leaf limit per tablet (lowered when anchors overflow)
	generation  uint64
	state       *fileStoreState
	tx          *storeio.WriteTransaction
	ahead       ingestAhead
	crew        *primaryFoldCrew // started by the first round of several leaves
	changes     []storeio.CompactPrimaryChange
	typedEnc    storeio.CompactPrimaryTypedIngestEncoder
	typedWin    []storeio.TypedIngestColumn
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
	if err := c.ingestSupportedLocked(); err != nil {
		return IngestStats{}, err
	}
	if failure := c.PersistenceError(); failure != nil {
		return IngestStats{}, failure
	}
	// Start from a graph that holds every acknowledged mutation as real pages.
	if err := c.flushPendingForStructural(); err != nil {
		return IngestStats{}, err
	}
	ws := getIngestWorkspace()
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
			return IngestStats{}, err
		}
	}
	defer func() {
		if ws.crew != nil {
			ws.crew.finish()
			ws.crew = nil
		}
		putIngestWorkspace(ws)
		if c.primaryUnifiedBuilder != nil {
			c.primaryUnifiedBuilder.SetBulkFSSTHints(false)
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
	c.ingestDeferFlush = c.redoOwned
	defer func() {
		c.ingestDeferFlush = false
		if c.redoOwned && ws.stats.Generations != 0 {
			err = errors.Join(err, c.flushPublishedPhysicalLocked())
		}
	}()
	flushed := false
	for ws.headOK || ws.pendingSpans() != 0 {
		ws.save()
		err := c.ingestStep(ws)
		if err == nil {
			flushed = false
			continue
		}
		var full errIngestTabletFull
		pressure := errors.Is(err, storeio.ErrCheckpointRequired) && c.redoOwned && !flushed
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
			if errors.Is(err, storeio.ErrCheckpointRequired) && c.redoOwned {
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

var ingestWorkspacePool sync.Pool

const (
	ingestPoolMaxArenaBytes = 256 << 10
	ingestPoolMaxSpans      = 1024
)

func getIngestWorkspace() *ingestWorkspace {
	if p, ok := ingestWorkspacePool.Get().(*ingestWorkspace); ok {
		return p
	}
	return &ingestWorkspace{}
}

func putIngestWorkspace(ws *ingestWorkspace) {
	if ws == nil {
		return
	}
	if cap(ws.arena) > ingestPoolMaxArenaBytes ||
		cap(ws.savedArena) > ingestPoolMaxArenaBytes ||
		ws.ahead.oversized() ||
		cap(ws.spans) > ingestPoolMaxSpans ||
		cap(ws.savedSpans) > ingestPoolMaxSpans {
		// Drop oversized workspaces so GC reclaims peak ingest buffers when idle.
		return
	}
	ws.src = nil
	ws.ahead.reset()
	ws.state = nil
	ws.tx = nil
	ws.payload = nil
	ws.nextFence = nil
	ws.siblingFlr = nil
	ws.headKey = nil
	ws.headValue = nil
	ws.bulkSegLens = nil
	ws.bulkHeadLens = nil
	ws.bulkHoleSrc = nil
	clear(ws.records)
	ws.records = ws.records[:0]
	clear(ws.final)
	ws.final = ws.final[:0]
	clear(ws.sibling)
	ws.sibling = ws.sibling[:0]
	clear(ws.retired)
	ws.retired = ws.retired[:0]
	clear(ws.overflow)
	ws.overflow = ws.overflow[:0]
	clear(ws.typedWin)
	ws.typedWin = ws.typedWin[:0]
	ws.spans = ws.spans[:0]
	ws.savedSpans = ws.savedSpans[:0]
	ws.arena = ws.arena[:0]
	ws.savedArena = ws.savedArena[:0]
	ws.spanHead, ws.arenaHead, ws.holeHead = 0, 0, 0
	ws.fences = ws.fences[:0]
	ws.bulkHoleLens = ws.bulkHoleLens[:0]
	ws.savedBulkHoleLens = ws.savedBulkHoleLens[:0]
	ingestWorkspacePool.Put(ws)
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
	ws.headOK, ws.srcDone = false, false
	ws.lastKey = ws.lastKey[:0]
	ws.spans, ws.arena = ws.spans[:0], ws.arena[:0]
	ws.spanHead, ws.arenaHead, ws.holeHead = 0, 0, 0
	ws.hint = 0
	ws.limit, ws.keep = ingestTabletLeafLimit, 0
	ws.rows = storeio.CompactPrimaryStripeMaxRows
}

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

// ingestStep publishes one structural generation over the tablet that routes
// the next pending key.
func (c *Table) ingestStep(ws *ingestWorkspace) error {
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
	defer path.Release()
	current, err := c.enumeratePathTabletLeaves(&path)
	if err != nil {
		return err
	}
	start := structuralIndexOfBucket(current, route.Bucket)
	if start < 0 {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	router := c.primaryRouter.Load()
	lastRoute, ok := router.ResolveBucketID(current[len(current)-1].bucket)
	if !ok {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	tabletUpper, _ := router.UpperFence(lastRoute)
	tabletID, _, _ := storeio.SplitTabletLocalIdentityBucket(uint32(route.Bucket))
	ws.state, ws.tabletID = state, tabletID
	before := ws.stats
	commitErr := c.commitPrimaryStructural(
		state, &path, structuralIngest,
		func(tx *storeio.WriteTransaction) (
			[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
			*primaryLocalizedLeafSplit, error,
		) {
			ws.tx = tx
			defer func() { ws.tx = nil }()
			// Every bucket this step rewrites captures its old
			// contribution; every other bucket it writes is new.
			c.structuralExactOldReady = c.primaryExactActive()
			if err := c.ingestStage(ws, path.directLeaf, current, start, tabletUpper); err != nil {
				return nil, nil, nil, err
			}
			c.structuralCountDelta = ws.delta
			var split *primaryLocalizedLeafSplit
			if ws.siblingOn {
				split = &primaryLocalizedLeafSplit{macro: &primaryMacroTabletSplit{
					tabletID: ws.siblingID, floor: ws.siblingFlr, leaves: ws.sibling,
				}}
			}
			return ws.final, ws.retired, split, nil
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
	ws *ingestWorkspace, direct bool, current []structuralLeaf, start int,
	tabletUpper []byte,
) error {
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
		ws.final = append(ws.final, current[i].routerLeaf())
	}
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
			ws.final = append(ws.final, current[j].routerLeaf())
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
		ws.final = append(ws.final, current[j].routerLeaf())
	}
	if len(ws.final) == 0 {
		// Every row of the tablet was deleted. A tablet keeps one leaf: an
		// empty leaf under the first identity it held.
		ref, err := c.ingestEncode(ws, current[0].bucket, nil)
		if err != nil {
			return err
		}
		ws.final = append(ws.final, storeio.SegmentedTabletRouterLeaf{
			LocalID: current[0].localID, Ref: ref,
		})
	}
	ws.final[0].Fence = nil
	if direct && ws.siblingOn {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	return nil
}

func (l structuralLeaf) routerLeaf() storeio.SegmentedTabletRouterLeaf {
	return storeio.SegmentedTabletRouterLeaf{
		LocalID: l.localID, Fence: l.fence, Ref: l.ref, Zone: l.zone,
	}
}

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
		if payload != nil {
			// The fit's last encode is this leaf: seal it directly instead of
			// encoding the same rows a second time. ws.records[:n] already
			// carries canonical Slot=uint8(i) for narrow leaves.
			ws.payload, ws.payloadRows = payload, n
		}
		for {
			err := c.ingestEmit(ws, ws.records[:n])
			ws.payload = nil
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

// ingestEmit encodes rows as one leaf and places it in the tablet or the
// step's new right sibling.
func (c *Table) ingestEmit(ws *ingestWorkspace, rows []storeio.CommonPrimaryLeafRecord) error {
	if ws.nextFence == nil && !ws.firstOut {
		if err := ws.setFence(rows[0].Key); err != nil {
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
	ref, err := c.ingestEncode(ws, storeio.BucketID(bucketU), rows)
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
	ws.prevMax = append(ws.prevMax[:0], rows[len(rows)-1].Key...)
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

// ingestEncode encodes rows (nil for an empty leaf) under bucket and stages
// the page.
func (c *Table) ingestEncode(ws *ingestWorkspace, bucket storeio.BucketID, rows []storeio.CommonPrimaryLeafRecord) (storeio.PageRef, error) {
	if ws.payload != nil && len(rows) == ws.payloadRows {
		need := storeio.PageHeaderSize + len(ws.payload) + storeio.PageTrailerSize
		extent := storeio.CompactPrimaryStripeExtentClass(need)
		if extent > storeio.CommonPrimaryLeafMaxExtentBytes {
			ws.payload = nil
			return storeio.PageRef{}, storeio.ErrCommonPrimaryLeafFull
		}
		logicalID, ok := storeio.CommonPrimaryLeafLogicalID(bucket)
		if !ok {
			ws.payload = nil
			return storeio.PageRef{}, storeio.ErrCommonPrimaryLeafCorrupt
		}
		page, err := ws.tx.Allocate(storeio.PagePrimaryLeaf, uint32(extent), logicalID)
		if err != nil {
			ws.payload = nil
			return storeio.PageRef{}, err
		}
		image, err := storeio.EncodeCompactPrimaryStripeImage(page.Bytes(),
			storeio.CommonPrimaryLeafHeader{StoreID: c.storeID, Generation: ws.generation, Bucket: bucket},
			ws.payload)
		ws.payload = nil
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
