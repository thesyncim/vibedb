package durable

import (
	"bufio"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/storeio"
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
// tombstones, and heap index retire with the builds that held them, and the
// scratch base itself closes, returning its unlinked space, when the last
// build reading it is released (store_file_tin_ref.go).
//
// The scratch base is never trusted across a restart: it is not the sidecar
// (only the durability-gated saver writes `<primary>.tin`), it is unlinked as
// soon as it is written where the platform allows (elsewhere its name goes
// when its last reader releases it), and any `<primary>.tin.compact-*` a
// crash leaves behind is removed when the table opens or drops. A crash
// at any compaction step therefore reopens from the durable sidecar exactly as
// if compaction never ran. Readers never block on it: the merge reads immutable
// views, and the install is one cache update under tinMu.
//
// The compactor owns at most one pending build — the newest generation
// offered, held by one build reference — and at most one goroutine, which
// exits when nothing is pending.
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
	// failures counts consecutive failed attempts and failedRows is the
	// compactionRows of the newest one; both reset after a success or a
	// save install (a new base, just written to the same directory).
	// Offers are refused until a build holds tinCompactRetryRows rows: each
	// consecutive failure doubles the growth the next attempt waits for,
	// so a persistent failure (a full disk, say) costs a number of
	// whole-base rewrites logarithmic in the delta's growth, never one per
	// generation.
	failures   int
	failedRows int
}

// tinCompactRetryRows is the row count a build must reach before the
// compactor retries after failures consecutive failures, the newest at
// failedRows rows: failedRows << failures.
func tinCompactRetryRows(failures, failedRows int) int {
	if failures <= 0 {
		return 0
	}
	shift := min(failures, 16)
	if failedRows > math.MaxInt>>shift {
		return math.MaxInt
	}
	return failedRows << shift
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
func (c *Table) offerTinCompaction(build *tinSnapshotBuild) {
	if c.tinSidecarPath == "" {
		return
	}
	s := &c.tinCompactor
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	if build.compactionRows() < tinCompactRetryRows(s.failures, s.failedRows) {
		return
	}
	if s.pending == nil || build.generation >= s.pending.generation {
		if !build.acquire() {
			return
		}
		if s.pending != nil {
			s.pending.release()
		}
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

func (c *Table) runTinCompactor(sidecar string) {
	s := &c.tinCompactor
	s.mu.Lock()
	for s.pending != nil && !s.closed {
		build := s.pending
		s.pending = nil
		s.mu.Unlock()
		err := c.compactTinBuild(sidecar, build)
		rows := build.compactionRows()
		build.release()
		s.mu.Lock()
		s.runs++
		if err != nil {
			s.errs++
			s.err = err
			s.failures++
			s.failedRows = max(1, rows)
		} else {
			s.failures, s.failedRows = 0, 0
		}
	}
	if s.pending != nil {
		s.pending.release()
	}
	s.pending = nil
	s.running = false
	s.idle.Broadcast()
	s.mu.Unlock()
}

// drainTinCompactor refuses later offers and waits for the goroutine to
// exit; a pending build is dropped, never compacted.
func (c *Table) drainTinCompactor() {
	s := &c.tinCompactor
	s.mu.Lock()
	s.closed = true
	for s.running {
		s.idle.Wait()
	}
	if s.pending != nil {
		s.pending.release()
	}
	s.pending = nil
	s.mu.Unlock()
}

// tinCompactStats reports completed compactions, failed ones, and the
// newest failure.
func (c *Table) tinCompactStats() (runs, errs uint64, err error) {
	s := &c.tinCompactor
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.runs, s.errs, s.err
}

// compactTinBuild streams build's layered views into one scratch base and
// installs a reader build over it.
func (c *Table) compactTinBuild(sidecar string, build *tinSnapshotBuild) error {
	var mem nodemem.Reservation
	var memMark int64
	mem.Begin(nodemem.Installed())
	defer mem.Release()
	nOrds := build.numOrdinals()
	if mem.Active() {
		est := int64(tinSidecarWriteBuffer)
		if build.layerCount > 0 && nOrds != build.liveRows {
			est += int64(nOrds)*8 + int64(build.liveRows)*32
		} else {
			if len(build.keyOverrides) > 0 || build.keyAppended.len() > 0 {
				est += int64(nOrds) * 8
			}
			if len(build.slots.overrides) > 0 || len(build.slots.appended) > 0 {
				est += int64(nOrds) * 8
			}
			if tinTableLen(build.deltaKeyToOrdinal) > 0 {
				est += int64(build.liveRows) * 32
			}
		}
		if err := mem.RaiseOwned(&memMark, est); err != nil {
			return err
		}
	}
	f, err := createTinScratchFile(filepath.Dir(sidecar), filepath.Base(sidecar)+tinCompactInfix+"*")
	if err != nil {
		return err
	}
	name := f.Name()
	// The name stays while the base is written, so a crash mid-write leaves
	// a scratch file the reopen removes; once written it is unlinked while
	// open, so the data lives until the last reader releases the file. A
	// platform that refuses keeps the name until that release, a drop, or
	// the next open.
	fail := func(err error) error {
		_ = f.Close()
		_ = os.Remove(name)
		return err
	}
	if tinCompactHook != nil {
		tinCompactHook(tinCompactCreated, build.generation)
	}
	// A layered build compacts under a dense-rank ordinal remap, which is
	// monotone (the merge still streams) and reclaims every ordinal dead
	// documents and deleted keys vacated; the ordinal metadata is rebuilt
	// under it below. A heap build streams its indexes as they are.
	var (
		ordKeys     tinKeySlab
		ordSlots    []TinSlotHit
		ordKeyToOrd *bytemap.Table[uint64]
		remap       []uint64
	)
	fail = func(err error) error {
		if ordKeyToOrd != nil && ordKeyToOrd != build.baseKeyToOrdinal {
			_ = ordKeyToOrd.Close()
			ordKeyToOrd = nil
		}
		_ = f.Close()
		_ = os.Remove(name)
		return err
	}
	if build.layerCount > 0 && nOrds != build.liveRows {
		remap = make([]uint64, nOrds)
		ordKeys = makeTinKeySlab(build.liveRows, len(build.keys.arena)+len(build.keyAppended.arena))
		ordSlots = make([]TinSlotHit, 0, build.liveRows)
		ordKeyToOrd = bytemap.NewTable[uint64](build.liveRows)
		for o := 0; o < nOrds; o++ {
			k := build.keyAt(uint64(o))
			if k == nil {
				continue
			}
			rank := uint64(ordKeys.len())
			remap[o] = rank
			ordKeyToOrd.Put(k, rank)
			ordKeys.appendKey(k)
			slot, _ := build.slots.slotAt(uint64(o))
			ordSlots = append(ordSlots, slot)
		}
		ordKeys.seal()
	} else {
		ordKeys = build.flattenKeys()
		ordSlots = build.slots.flatten()
		if tinTableLen(build.deltaKeyToOrdinal) == 0 {
			ordKeyToOrd = build.baseKeyToOrdinal
		} else {
			ordKeyToOrd = bytemap.NewTable[uint64](build.liveRows)
			for o := 0; o < ordKeys.len(); o++ {
				if k := ordKeys.at(o); k != nil {
					ordKeyToOrd.Put(k, uint64(o))
				}
			}
		}
	}
	ordLeafRefs := build.leafRefs
	if len(build.deltaLeafRefs) > 0 {
		ordLeafRefs = make(map[storeio.BucketID]storeio.PageRef, build.numLeafRefs())
		build.forEachLeafRef(func(b storeio.BucketID, ref storeio.PageRef) {
			ordLeafRefs[b] = ref
		})
	}
	ordBucketKeys := build.baseBucketKeys
	if len(build.deltaBucketKeys) > 0 {
		ordBucketKeys = make(map[storeio.BucketID][][]byte, len(ordLeafRefs))
		for b := range ordLeafRefs {
			ordBucketKeys[b] = build.bucketKeysAt(b)
		}
	}
	w := bufio.NewWriterSize(f, tinSidecarWriteBuffer)
	type section struct{ off, n int64 }
	sections := make([]section, len(build.paths))
	var off int64
	for i, p := range build.paths {
		var n int64
		if l := build.layerAt(p.name); l != nil {
			var (
				remapID  func(tin.DocID) tin.DocID
				remapErr func() error
			)
			if remap != nil {
				remapID, remapErr = tinOrdinalRemap(remap)
			}
			n, err = tin.WriteLayeredStream(l, remapID, w)
			if remapErr != nil {
				if rerr := remapErr(); rerr != nil {
					err = rerr
				}
			}
		} else {
			build.materializeMu.Lock()
			ix := build.indexAt(p.name)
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
	pathSlots := make([]tinPathSlot, len(build.paths))
	// Reopen each freshly written section on the private scratch fd. Skipping
	// the full-file CRC scan avoids a redundant pass over bytes just streamed
	// and flushed in-process; structural footer/directory/doclen/dict checks
	// and per-block payloadCRC checks on every ReadAt remain active.
	for i, p := range build.paths {
		sr, err := tin.OpenSealedAtWithOptions(
			io.NewSectionReader(f, sections[i].off, sections[i].n),
			sections[i].n,
			tin.OpenSealedOptions{SkipFileCRC: true},
		)
		if err != nil {
			return fail(fmt.Errorf("vibedb: tin compaction open stream %q: %w", p.name, err))
		}
		pathSlots[i] = tinPathSlot{
			reader:  sr,
			section: tinStreamSection{off: sections[i].off, length: sections[i].n},
			hasSec:  true,
		}
	}
	if tinCompactHook != nil {
		tinCompactHook(tinCompactWritten, build.generation)
	}
	linked := ""
	if os.Remove(name) != nil {
		linked = name
	}
	compacted := sealTinBuild(&tinSnapshotBuild{
		generation:       build.generation,
		pathIndex:        build.pathIndex,
		pathSlots:        pathSlots,
		readerCount:      len(build.paths),
		sectionCount:     len(build.paths),
		keys:             ordKeys,
		slots:            &tinSlotMap{slots: ordSlots, rows: build.liveRows},
		paths:            build.paths,
		baseKeyToOrdinal: ordKeyToOrd,
		leafRefs:         ordLeafRefs,
		leafRefCount:     len(ordLeafRefs),
		baseBucketKeys:   ordBucketKeys,
		liveRows:         build.liveRows,
	}, c.tinBases.adopt(f, linked))
	// The creator's reference: a redundant base closes with it (and loses
	// any name it kept); an installed one stays open while the cache, a
	// pending save, or a snapshot holds it.
	defer compacted.release()
	c.tinMu.Lock()
	compacted.baseEpoch = tinBaseEpoch(build.generation)
	// A base at least this new already serving this generation (a save
	// installed it meanwhile) makes the scratch base redundant.
	if cur := c.tinBuilds[build.generation]; cur != nil && cur != build && cur.baseEpoch >= compacted.baseEpoch {
		c.tinMu.Unlock()
		return nil
	}
	c.tinCompactions++
	c.cacheTinBuildLocked(compacted)
	c.adoptTinCompactedSave(compacted)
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
	// The prefix matches literally: a directory or table name may hold
	// glob metacharacters.
	dir, prefix := filepath.Dir(sidecar), filepath.Base(sidecar)+tinCompactInfix
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), prefix) {
			_ = os.Remove(filepath.Join(dir, e.Name()))
		}
	}
}
