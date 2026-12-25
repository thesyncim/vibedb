package durable

import "github.com/thesyncim/vibedb/internal/storeio"

// Package-test seams for forcing the two otherwise nanosecond-scale load
// boundaries. Production leaves them nil.
var (
	fileLogicalViewAfterStateLoadHook func()
	fileLogicalViewAfterCutLoadHook   func()
	fileLogicalCutBeforeResetHook     func(*fileStoreState)
)

const (
	fileLogicalCutGenerationBits = 48
	fileLogicalCutGenerationMask = uint64(1)<<fileLogicalCutGenerationBits - 1
	fileLogicalCutMinDelta       = -1 << 15
	fileLogicalCutMaxDelta       = 1<<15 - 1
)

// fileLogicalView binds one immutable physical state pointer to the packed
// logical publication word observed with it. Keeping the raw word lets epoch
// entry recheck the exact cut after claiming its slot, not merely an equivalent
// generation/count pair.
type fileLogicalView struct {
	state         *fileStoreState
	cut           uint64
	generation    uint64
	documentCount uint64
	delta         int
}

// retentionGeneration is a conservative lower bound on physical generations
// the view may dereference. It is intentionally distinct from generation while
// a packed overlay suffix is pending: generation filters logical overlay
// records, whereas this older generation must remain pinned against reuse. It
// is a reclamation floor, not a SafeFrom proof for any particular newer page.
func (v fileLogicalView) retentionGeneration() uint64 {
	if v.state == nil {
		return 0
	}
	return v.state.retentionGeneration()
}

// retentionGeneration is the generation of the checkpoint whose pages the
// state names. An indexed buffered table publishes a state for every write,
// over the leaves of its last checkpoint, and the next checkpoint retires
// those leaves as of the last one, not as of the newest state that names them.
func (s *fileStoreState) retentionGeneration() uint64 {
	if primary := s.root.PrimaryRoot.Generation; primary != 0 {
		return min(primary, s.root.Generation)
	}
	return s.root.Generation
}

func packFileLogicalCut(generation uint64, delta int) (uint64, bool) {
	if generation == 0 || generation > fileLogicalCutGenerationMask ||
		delta < fileLogicalCutMinDelta || delta > fileLogicalCutMaxDelta {
		return 0, false
	}
	return generation | uint64(uint16(int16(delta)))<<fileLogicalCutGenerationBits, true
}

func fileLogicalCutGeneration(cut uint64) uint64 {
	return cut & fileLogicalCutGenerationMask
}

func fileLogicalCutDelta(cut uint64) int {
	return int(int16(uint16(cut >> fileLogicalCutGenerationBits)))
}

func fileLogicalDocumentCount(base uint64, delta int) (uint64, bool) {
	if delta < 0 {
		magnitude := uint64(-int64(delta))
		if magnitude > base {
			return 0, false
		}
		return base - magnitude, true
	}
	magnitude := uint64(delta)
	if magnitude > ^uint64(0)-base {
		return 0, false
	}
	return base + magnitude, true
}

// packedLogicalCutEnabled combines the construction-time fast-lane certificate
// with its one-way online-index cutover bit. It deliberately does not consult
// journalEnabled: BufferedVisible with RecoveryJournal=false still owns the
// smaller sibling journal used by Flush to persist a complete overlay suffix.
// It simply has no per-mutation durable-journal acknowledgement.
func (c *Table) packedLogicalCutEnabled() bool {
	return c != nil && (c.primaryConcurrentContexts != nil || c.syncPointCuts) &&
		!c.packedLogicalCutDisabled.Load()
}

func (c *Table) logicalViewOf(
	state *fileStoreState, cut uint64,
) (fileLogicalView, bool) {
	if state == nil {
		return fileLogicalView{}, true
	}
	if !c.packedLogicalCutEnabled() {
		return filePhysicalView(state), true
	}
	return fileLogicalViewOfPacked(state, cut)
}

func filePhysicalView(state *fileStoreState) fileLogicalView {
	if state == nil {
		return fileLogicalView{}
	}
	return fileLogicalView{
		state: state, generation: state.root.Generation,
		documentCount: state.root.DocumentCount,
	}
}

// fileLogicalViewOfPacked interprets cut after its caller has selected the
// packed lane once. Keeping the active-certificate load outside this helper is
// material on point reads; online-index disable is sticky and happens only
// after publishing a physical state with an equal zero-delta cut, so a reader
// that observed the former active value may safely finish this protocol.
func fileLogicalViewOfPacked(
	state *fileStoreState, cut uint64,
) (fileLogicalView, bool) {
	if state == nil {
		return fileLogicalView{}, true
	}
	view := fileLogicalView{
		state: state, cut: cut,
		generation:    state.root.Generation,
		documentCount: state.root.DocumentCount,
	}
	cutGeneration := fileLogicalCutGeneration(cut)
	// Physical publication wins while the reset Store is pending. Equality is
	// the fold boundary: the old cut still carries a delta relative to the old
	// physical state, but the new physical root already includes it. Greater-than
	// covers structural publication's equally short old-cut window.
	if state.root.Generation >= cutGeneration {
		return view, true
	}
	delta := fileLogicalCutDelta(cut)
	documentCount, ok := fileLogicalDocumentCount(
		state.root.DocumentCount, delta,
	)
	if !ok {
		return fileLogicalView{}, false
	}
	view.generation = cutGeneration
	view.documentCount = documentCount
	view.delta = delta
	return view, true
}

// visibleLogicalView uses state-cut-state sampling. It rules out the only
// invalid fold observation: an old physical pointer paired with the reset cut
// installed after a new pointer. A cut that advances after the second pointer
// load is a valid older linearization point.
func (c *Table) visibleLogicalView() (fileLogicalView, error) {
	for {
		state, err := c.readerFileState()
		if err != nil {
			return fileLogicalView{}, err
		}
		if !c.packedLogicalCutEnabled() {
			return filePhysicalView(state), nil
		}
		if fileLogicalViewAfterStateLoadHook != nil {
			fileLogicalViewAfterStateLoadHook()
		}
		cut := c.logicalCut.Load()
		if fileLogicalViewAfterCutLoadHook != nil {
			fileLogicalViewAfterCutLoadHook()
		}
		if c.visibleState.Load() != state {
			continue
		}
		view, ok := fileLogicalViewOfPacked(state, cut)
		if !ok {
			return fileLogicalView{}, storeio.ErrGenerationOrder
		}
		return view, nil
	}
}

func (c *Table) visibleLogicalViewNoError() fileLogicalView {
	return c.observeLogicalView(false)
}

// Len and Generation can run without a lease or writer lock. When either
// samples a reusable slot, resample under visibilityMu and only return
// scalar fields. Other callers already hold visibilityMu or the writer.
func (c *Table) observeLogicalView(guard bool) fileLogicalView {
	if c == nil {
		return fileLogicalView{}
	}
	packed := c.packedLogicalCutEnabled()
	for {
		state := c.readerFileStateNoError()
		if guard && c.reusableColumnarState(state) {
			c.visibilityMu.Lock()
			view := c.visibleLogicalViewNoError()
			c.visibilityMu.Unlock()
			view.state = nil
			return view
		}
		if !packed {
			return filePhysicalView(state)
		}
		if fileLogicalViewAfterStateLoadHook != nil {
			fileLogicalViewAfterStateLoadHook()
		}
		cut := c.logicalCut.Load()
		if fileLogicalViewAfterCutLoadHook != nil {
			fileLogicalViewAfterCutLoadHook()
		}
		if c.visibleState.Load() != state {
			continue
		}
		view, ok := fileLogicalViewOfPacked(state, cut)
		if !ok {
			return fileLogicalView{}
		}
		return view
	}
}

// writerLogicalView is used only while writer is held (shared by the packed
// publisher or exclusive by a fold/structural path), so the physical pointer
// cannot transition around the cut load.
func (c *Table) writerLogicalView() (fileLogicalView, bool) {
	if c == nil {
		return fileLogicalView{}, false
	}
	state := c.state.Load()
	if !c.packedLogicalCutEnabled() {
		return filePhysicalView(state), true
	}
	return fileLogicalViewOfPacked(state, c.writerCut.Load())
}

func (c *Table) packedLogicalCutPending() bool {
	if !c.packedLogicalCutEnabled() {
		return false
	}
	view, ok := c.writerLogicalView()
	return ok && view.state != nil &&
		view.generation > view.state.root.Generation
}

func (c *Table) resetPackedLogicalCut(state *fileStoreState) {
	if !c.packedLogicalCutEnabled() || state == nil {
		return
	}
	cut, ok := packFileLogicalCut(state.root.Generation, 0)
	if !ok {
		return
	}
	if c.heldGeneration != 0 {
		panic("vibedb: a root replaced rows that are not synced yet")
	}
	c.writerCut.Store(cut)
	c.logicalCut.Store(cut)
}

// planningState returns a private copy for writer-side routing and lookup.
// A pending cut has already advanced the router beyond the physical root.
// Never publish this temporary view or use it for reclamation.
func (v fileLogicalView) planningState() fileStoreState {
	current := *v.state
	current.root.Generation = v.generation
	current.root.DocumentCount = v.documentCount
	return current
}

// expandSyncCutLocked changes only the representation of the current
// publication. The overlay, router, journal and visible generation stay
// unchanged even if the subsequent batch fails. As with ordinary overlay
// publication, the writer owns the table and readers may retain the old root.
func (c *Table) expandSyncCutLocked() error {
	if err := c.settleHeldLocked(); err != nil {
		return err
	}
	view, ok := c.writerLogicalView()
	if !ok || view.state == nil {
		return storeio.ErrGenerationOrder
	}
	root := view.state.root
	root.Generation = view.generation
	root.DocumentCount = view.documentCount
	next := c.nextFileState(root, view.state.fileEnd, view.state.freeHead)
	c.declareSameRows(view.generation)
	c.snapshotGate.Lock()
	c.beginReaderFence()
	c.publishOverlayState(next, 0, view.generation)
	c.endReaderFence()
	c.snapshotGate.Unlock()
	return nil
}
