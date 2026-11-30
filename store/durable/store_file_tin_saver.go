package durable

import (
	"errors"
	"os"
	"sync"
	"weak"
)

// Off-query-path persistence of generation-pinned tin builds.
//
// A sidecar is trusted on reopen by generation and primary leaf PageRef
// equality, so it may only ever describe a generation whose physical root
// passed the committer's final barrier. Every durability lane publishes ahead
// of that root (buffered-visible and async-visible by contract; synchronous
// and journal-backed lanes through redo that replay re-applies after the old
// root), and a crash that loses an unrooted generation reissues its number
// with fresh pages whose PageRefs can repeat the lost ones exactly. The
// journal watermark is therefore not sufficient: replay rebuilds those
// generations through the ordinary mutation path and promises the same
// documents, not the same pages. A PageRef stamped at or below the committer
// watermark is part of durable history, which a crash never rewrites, and
// every page minted after a reopen carries a newer stamp.
//
// The saver owns at most one pending build — the newest generation ever
// offered — and at most one goroutine, which exits as soon as nothing
// eligible remains. claimed only grows, so an older build can never replace
// a newer pending or written sidecar. Queries hand builds over under tinMu
// and never wait; the goroutine takes neither tinMu nor writer. Close drains
// it after the committer's final durable mark and before the sidecar handle
// closes.
type tinSidecarSaver struct {
	mu      sync.Mutex
	idle    sync.Cond
	pending *tinSidecarSave
	claimed uint64
	running bool
	closed  bool
	// saves and errs count completed attempts; err is the newest failure. A
	// sidecar is a rebuildable accelerator, so a failure is reported here and
	// in Stats like the other optional optimizations, never as a persistence
	// failure of the collection.
	saves uint64
	errs  uint64
	err   error
}

// tinSidecarSave is one immutable build with the destination it was pinned to.
type tinSidecarSave struct {
	path    string
	storeID [16]byte
	build   *tinSnapshotBuild
}

// offerTinSidecarSave admits save as the newest pending build when no newer
// generation was admitted before, and starts the saver if it is eligible.
func (c *Collection) offerTinSidecarSave(save *tinSidecarSave) {
	s := &c.tinSaver
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || save.build.generation <= s.claimed {
		return
	}
	s.claimed = save.build.generation
	s.pending = save
	c.kickTinSidecarSaverLocked()
}

// adoptTinCompactedSave points a pending save of base's generation at base,
// the compaction just installed for it: the same documents, keys, and leaf
// PageRefs on disk, so the save no longer pins the delta, tombstones, or
// heap index compaction folded while it waits for the committer's root.
// The caller holds tinMu, the order tinBuild uses.
func (c *Collection) adoptTinCompactedSave(base *tinSnapshotBuild) {
	s := &c.tinSaver
	s.mu.Lock()
	if s.pending != nil && s.pending.build.generation == base.generation {
		s.pending.build = base
	}
	s.mu.Unlock()
}

// kickTinSidecarSaver re-evaluates the pending build after the committer's
// durable generation advanced. It never blocks on a save in progress.
func (c *Collection) kickTinSidecarSaver() {
	s := &c.tinSaver
	s.mu.Lock()
	c.kickTinSidecarSaverLocked()
	s.mu.Unlock()
}

func (c *Collection) kickTinSidecarSaverLocked() {
	s := &c.tinSaver
	if s.running || s.closed || !c.tinSidecarSaveEligible(s.pending) {
		return
	}
	if s.idle.L == nil {
		s.idle.L = &s.mu
	}
	s.running = true
	go c.runTinSidecarSaver()
}

func (c *Collection) tinSidecarSaveEligible(save *tinSidecarSave) bool {
	return save != nil && c.committer != nil &&
		c.committer.DurableGeneration() >= save.build.generation
}

func (c *Collection) runTinSidecarSaver() {
	s := &c.tinSaver
	s.mu.Lock()
	for c.tinSidecarSaveEligible(s.pending) {
		save := s.pending
		s.pending = nil
		closed := s.closed
		s.mu.Unlock()
		err := saveTinSnapshotBuild(save.path, save.storeID, save.build)
		if err == nil && !closed {
			c.installTinSidecar(save)
		}
		s.mu.Lock()
		s.recordLocked(err)
	}
	s.running = false
	s.idle.Broadcast()
	s.mu.Unlock()
}

func (s *tinSidecarSaver) recordLocked(err error) {
	if err != nil {
		s.errs++
		s.err = err
		return
	}
	s.saves++
}

// drainTinSidecarSaver refuses later offers, waits for the goroutine to exit,
// and writes the pending build when the final durable mark covers it; an
// uncovered build is discarded, never waited for. The caller holds writer,
// which the saver never takes.
func (c *Collection) drainTinSidecarSaver() {
	s := &c.tinSaver
	s.mu.Lock()
	s.closed = true
	for s.running {
		s.idle.Wait()
	}
	save := s.pending
	s.pending = nil
	if !c.tinSidecarSaveEligible(save) {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	err := saveTinSnapshotBuild(save.path, save.storeID, save.build)
	s.mu.Lock()
	s.recordLocked(err)
	s.mu.Unlock()
}

// installTinSidecar reopens the sidecar just written for save and installs
// it as its generation's build: the new on-disk base. Derivations then
// layer over it (ties prefer disk-backed bases), so the heap index or the
// delta and tombstones the save folded retire with the builds that held
// them. The reopened build has the saved build's documents and leaf
// PageRefs under (for a compacted layered save) densely remapped ordinals;
// a caller still holding the replaced build keeps its own consistent
// ordinals. A failed reopen installs nothing: the sidecar stays a valid
// base for the next reopen.
//
// The saver calls it without holding s.mu, and it takes only tinMu, the
// order tinBuild uses (tinMu, then s.mu through offerTinSidecarSave), so
// the two never deadlock. Close drains the saver before it takes tinMu to
// close the current sidecar handle, so an install never races that close.
func (c *Collection) installTinSidecar(save *tinSidecarSave) {
	if tinSidecarInstallHook != nil {
		tinSidecarInstallHook(save.build.generation)
	}
	persisted, f, err := openTinSnapshotBuild(save.path, save.storeID, save.build.paths)
	if err != nil {
		return
	}
	g := save.build.generation
	c.tinMu.Lock()
	defer c.tinMu.Unlock()
	if persisted.generation != g || c.tinSidecarPath != save.path {
		_ = f.Close()
		return
	}
	if old := c.tinSidecarFile; old != nil {
		// Older cached builds still read the superseded file.
		c.retireTinFileLocked(old)
	}
	c.tinSidecarFile = f
	c.tinSidecarLoaded = true
	c.tinInstalls++
	// A new base changes what a compaction would fold: a backoff from a
	// failure over the old base no longer applies.
	c.tinCompactor.mu.Lock()
	c.tinCompactor.failedRows = 0
	c.tinCompactor.mu.Unlock()
	persisted.baseEpoch = tinBaseEpoch(g)
	// A base at least this new already serving g (a compaction installed
	// it meanwhile) stays; a save finishing after a compaction of a newer
	// generation ranks below that base, so derivations keep preferring it.
	if cur := c.tinBuilds[g]; cur == nil || cur.baseEpoch < persisted.baseEpoch {
		c.cacheTinBuildLocked(persisted)
	}
	c.pruneRetiredTinFilesLocked()
}

// retireTinFileLocked tracks a base file no current handle owns: older
// cached builds may still read it, so it closes with the last of them
// (os.File's own cleanup) or at Close, whichever comes first.
func (c *Collection) retireTinFileLocked(f *os.File) {
	c.tinSidecarRetired = append(c.tinSidecarRetired, weak.Make(f))
	c.pruneRetiredTinFilesLocked()
}

// pruneRetiredTinFilesLocked drops retired entries the GC already closed.
func (c *Collection) pruneRetiredTinFilesLocked() {
	live := c.tinSidecarRetired[:0]
	for _, w := range c.tinSidecarRetired {
		if w.Value() != nil {
			live = append(live, w)
		}
	}
	clear(c.tinSidecarRetired[len(live):])
	c.tinSidecarRetired = live
	// A scratch base the platform would not unlink while open is retried
	// at every install, so it goes once its last handle closed instead of
	// waiting for Close.
	kept := c.tinCompactLeftovers[:0]
	for _, name := range c.tinCompactLeftovers {
		if err := os.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
			kept = append(kept, name)
		}
	}
	clear(c.tinCompactLeftovers[len(kept):])
	c.tinCompactLeftovers = kept
}

// tinSidecarInstallHook observes each install attempt for tests.
// Production leaves it nil.
var tinSidecarInstallHook func(generation uint64)

// tinSidecarSaveStats reports completed saves, failed saves, and the newest
// failure.
func (c *Collection) tinSidecarSaveStats() (saves, errs uint64, err error) {
	s := &c.tinSaver
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saves, s.errs, s.err
}
