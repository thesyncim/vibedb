package durable

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/tin"
)

// Background compaction of layered tin builds.
//
// A layered build's delta and tombstones grow with every derivation until a
// durable save folds them, and the save waits for the committer's root, which
// the synchronous lane may not write before Close; a heap build (a full scan
// or a decline) holds its whole index meanwhile. Compaction folds either
// without waiting (needsCompaction): one goroutine streams the pinned
// immutable build — every index's base minus dead plus delta through
// tin.WriteLayeredStream under a dense-rank ordinal remap, or a heap index
// as it is, never hydrating — into a private scratch base and installs a
// reader build over it for that generation: the same documents, keys, and
// leaf PageRefs, with the ordinal metadata rebuilt under the remap. Later
// derivations prefer the newest base (baseEpoch), so the folded delta,
// tombstones, and heap index retire with the builds that held them.
//
// The scratch base is never trusted across a restart: it is not the sidecar
// (only the durability-gated saver writes `<primary>.tin`), it is unlinked as
// soon as it is written where the platform allows, and any `<primary>.tin.compact-*`
// a crash leaves behind is removed when the collection opens or drops. A crash
// at any compaction step therefore reopens from the durable sidecar exactly as
// if compaction never ran. Readers never block on it: the merge reads immutable
// views, and the install is one cache update under tinMu.
//
// The compactor owns at most one pending build — the newest generation
// offered — and at most one goroutine, which exits when nothing is pending.
// Queries hand builds over under tinMu and never wait; Close drains it before
// closing base files.
type tinCompactor struct {
	mu      sync.Mutex
	idle    sync.Cond
	pending *tinSnapshotBuild
	running bool
	closed  bool
	// runs and errs count completed attempts; err is the newest failure.
	// Compaction is an accelerator: a failure leaves the layered build in
	// service and is reported here only.
	runs uint64
	errs uint64
	err  error
	// written totals the scratch-base bytes compactions wrote.
	written uint64
	// failedRows is the compactionRows of the newest failed attempt, 0
	// after a success or a save install (a new base). Until a build holds
	// twice as many rows, offers are refused: a persistent failure (a full
	// disk, say) costs a number of whole-base rewrites logarithmic in the
	// delta's growth, not one per write.
	failedRows int
}

// tinCompactInfix names scratch bases: `<primary>.tin.compact-<random>`.
const tinCompactInfix = ".compact-"

// tinCompactStage names the observable points of one compaction.
type tinCompactStage uint8

const (
	tinCompactCreated   tinCompactStage = iota // scratch file created, nothing written
	tinCompactWritten                          // every stream written, not installed
	tinCompactInstalled                        // installed as its generation's build
)

// tinCompactHook observes each compaction stage for crash and ordering
// tests. Production leaves it nil.
var tinCompactHook func(stage tinCompactStage, generation uint64)

// offerTinCompaction admits build as the pending compaction when it is at
// least as new as the pending one, and starts the goroutine. The caller
// holds tinMu; the compactor takes tinMu only without its own mutex held.
func (c *Collection) offerTinCompaction(build *tinSnapshotBuild) {
	if c.tinSidecarPath == "" {
		return
	}
	s := &c.tinCompactor
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	if s.failedRows > 0 && build.compactionRows() < 2*s.failedRows {
		return
	}
	if s.pending == nil || build.generation >= s.pending.generation {
		s.pending = build
	}
	if s.running {
		return
	}
	if s.idle.L == nil {
		s.idle.L = &s.mu
	}
	s.running = true
	go c.runTinCompactor(c.tinSidecarPath)
}

func (c *Collection) runTinCompactor(sidecar string) {
	s := &c.tinCompactor
	s.mu.Lock()
	for s.pending != nil && !s.closed {
		build := s.pending
		s.pending = nil
		s.mu.Unlock()
		err := c.compactTinBuild(sidecar, build)
		s.mu.Lock()
		s.runs++
		if err != nil {
			s.errs++
			s.err = err
			s.failedRows = max(1, build.compactionRows())
		} else {
			s.failedRows = 0
		}
	}
	s.pending = nil
	s.running = false
	s.idle.Broadcast()
	s.mu.Unlock()
}

// drainTinCompactor refuses later offers and waits for the goroutine to
// exit; a pending build is dropped, never compacted.
func (c *Collection) drainTinCompactor() {
	s := &c.tinCompactor
	s.mu.Lock()
	s.closed = true
	for s.running {
		s.idle.Wait()
	}
	s.pending = nil
	s.mu.Unlock()
}

// tinCompactStats reports completed compactions, failed ones, and the
// newest failure.
func (c *Collection) tinCompactStats() (runs, errs uint64, err error) {
	s := &c.tinCompactor
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.runs, s.errs, s.err
}

// compactTinBuild streams build's layered views into one scratch base and
// installs a reader build over it.
func (c *Collection) compactTinBuild(sidecar string, build *tinSnapshotBuild) error {
	f, err := createTinScratchFile(filepath.Dir(sidecar), filepath.Base(sidecar)+tinCompactInfix+"*")
	if err != nil {
		return err
	}
	name := f.Name()
	// The name stays while the base is written, so a crash mid-write leaves
	// a scratch file the reopen removes; once written it is unlinked while
	// open, so the data lives until the last reader closes the file. A
	// platform that refuses keeps the name until the next install, Close,
	// drop, or reopen.
	unlinked := false
	fail := func(err error) error {
		_ = f.Close()
		if !unlinked {
			_ = os.Remove(name)
		}
		return err
	}
	if tinCompactHook != nil {
		tinCompactHook(tinCompactCreated, build.generation)
	}
	// A layered build compacts under a dense-rank ordinal remap, which is
	// monotone (the merge still streams) and reclaims every ordinal dead
	// documents and deleted keys vacated; the ordinal metadata is rebuilt
	// under it below. A heap build streams its indexes as they are.
	ord := tinOrdinalTable{
		keys: build.keys, slots: build.slots.slots, keyToOrdinal: build.keyToOrdinal,
		bucketKeys: build.bucketKeys, liveRows: build.liveRows,
	}
	var remapID func(tin.DocID) tin.DocID
	if len(build.layers) > 0 && len(build.keys) != build.liveRows {
		remap := make([]uint64, len(build.keys))
		ord = tinOrdinalTable{
			keys:         make([][]byte, 0, build.liveRows),
			slots:        make([]TinSlotHit, 0, build.liveRows),
			keyToOrdinal: make(map[string]uint64, build.liveRows),
			bucketKeys:   build.bucketKeys,
			liveRows:     build.liveRows,
		}
		for o, k := range build.keys {
			if k == nil {
				continue
			}
			remap[o] = uint64(len(ord.keys))
			ord.keyToOrdinal[string(k)] = uint64(len(ord.keys))
			ord.keys = append(ord.keys, k)
			ord.slots = append(ord.slots, build.slots.slots[o])
		}
		remapID = func(id tin.DocID) tin.DocID { return tin.DocID(remap[id]) }
	}
	w := bufio.NewWriterSize(f, tinSidecarWriteBuffer)
	type section struct{ off, n int64 }
	sections := make([]section, len(build.paths))
	var off int64
	for i, p := range build.paths {
		var n int64
		if l := build.layers[p.name]; l != nil {
			n, err = tin.WriteLayeredStream(l, remapID, w)
		} else {
			build.materializeMu.Lock()
			ix := build.indexes[p.name]
			build.materializeMu.Unlock()
			if ix == nil {
				return fail(fmt.Errorf("vibedb: tin compaction index %q has no postings", p.name))
			}
			n, err = tin.WriteSealedStream(ix, w)
		}
		if err != nil {
			return fail(fmt.Errorf("vibedb: tin compaction stream %q: %w", p.name, err))
		}
		sections[i] = section{off: off, n: n}
		off += n
	}
	if err := w.Flush(); err != nil {
		return fail(err)
	}
	c.tinCompactor.mu.Lock()
	c.tinCompactor.written += uint64(off)
	c.tinCompactor.mu.Unlock()
	readers := make(map[string]*tin.SealedReader, len(build.paths))
	for i, p := range build.paths {
		sr, err := tin.OpenSealedAt(io.NewSectionReader(f, sections[i].off, sections[i].n), sections[i].n)
		if err != nil {
			return fail(fmt.Errorf("vibedb: tin compaction open stream %q: %w", p.name, err))
		}
		readers[p.name] = sr
	}
	if tinCompactHook != nil {
		tinCompactHook(tinCompactWritten, build.generation)
	}
	unlinked = os.Remove(name) == nil
	compacted := &tinSnapshotBuild{
		generation:   build.generation,
		readers:      readers,
		keys:         ord.keys,
		slots:        &tinSlotMap{slots: ord.slots, rows: ord.liveRows},
		paths:        build.paths,
		keyToOrdinal: ord.keyToOrdinal,
		leafRefs:     build.leafRefs,
		bucketKeys:   ord.bucketKeys,
		liveRows:     ord.liveRows,
	}
	c.tinMu.Lock()
	compacted.baseEpoch = tinBaseEpoch(build.generation)
	// A base at least this new already serving this generation (a save
	// installed it meanwhile) makes the scratch base redundant.
	if cur := c.tinBuilds[build.generation]; cur != nil && cur != build && cur.baseEpoch >= compacted.baseEpoch {
		c.tinMu.Unlock()
		return fail(nil)
	}
	c.tinCompactions++
	c.cacheTinBuildLocked(compacted)
	c.adoptTinCompactedSave(compacted)
	c.retireTinFileLocked(f)
	if !unlinked {
		c.tinCompactLeftovers = append(c.tinCompactLeftovers, name)
	}
	c.tinMu.Unlock()
	if tinCompactHook != nil {
		tinCompactHook(tinCompactInstalled, build.generation)
	}
	return nil
}

// removeTinCompactLeftovers removes every scratch base a crash or a
// platform that cannot unlink open files left beside sidecar.
func removeTinCompactLeftovers(sidecar string) {
	if sidecar == "" {
		return
	}
	// The prefix matches literally: a directory or collection name may hold
	// glob metacharacters.
	dir, prefix := filepath.Dir(sidecar), filepath.Base(sidecar)+tinCompactInfix
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), prefix) {
			_ = os.Remove(filepath.Join(dir, e.Name()))
		}
	}
}
