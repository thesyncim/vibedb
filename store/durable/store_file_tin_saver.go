package durable

import "sync"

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
		s.mu.Unlock()
		err := saveTinSnapshotBuild(save.path, save.storeID, save.build)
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

// tinSidecarSaveStats reports completed saves, failed saves, and the newest
// failure.
func (c *Collection) tinSidecarSaveStats() (saves, errs uint64, err error) {
	s := &c.tinSaver
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saves, s.errs, s.err
}
