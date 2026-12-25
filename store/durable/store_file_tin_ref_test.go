package durable

import (
	"errors"
	"fmt"
	"math"
	"os"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/tin"
)

// stopTinSaver drains the saver and refuses later offers, so a test that
// replaces bases by hand sees no sidecar install of its own.
func stopTinSaver(c *Table) {
	s := &c.tinSaver
	s.mu.Lock()
	s.closed = true
	for s.running {
		if s.idle.L == nil {
			s.idle.L = &s.mu
		}
		s.idle.Wait()
	}
	if s.pending != nil {
		s.pending.build.release()
		s.pending = nil
	}
	s.mu.Unlock()
}

// tinOpenBases returns c's open base files.
func tinOpenBases(c *Table) map[*tinBaseFile]struct{} {
	c.tinBases.mu.Lock()
	defer c.tinBases.mu.Unlock()
	open := make(map[*tinBaseFile]struct{}, len(c.tinBases.open))
	for b := range c.tinBases.open {
		open[b] = struct{}{}
	}
	return open
}

// assertTinBasesOpen checks that exactly want is open, by the registry and
// by the handles themselves: an expected base answers Stat, every other base
// in seen has its handle closed and its bytes gone from the registry.
func assertTinBasesOpen(t *testing.T, c *Table, label string, seen []*tinBaseFile, want map[*tinBaseFile]bool) {
	t.Helper()
	open := tinOpenBases(c)
	var wantBytes int64
	for b := range want {
		if _, ok := open[b]; !ok {
			t.Fatalf("%s: a held base is not open", label)
		}
		if _, err := b.f.Stat(); err != nil {
			t.Fatalf("%s: a held base's handle is closed: %v", label, err)
		}
		wantBytes += b.size
	}
	if len(open) != len(want) {
		t.Fatalf("%s: %d base files open, want %d", label, len(open), len(want))
	}
	for _, b := range seen {
		if want[b] {
			continue
		}
		if _, err := b.f.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("%s: a released base's handle is still open (Stat: %v)", label, err)
		}
	}
	if n, bytes, _, forced := tinBaseFileStats(c); n != len(want) || bytes != wantBytes || forced != 0 {
		t.Fatalf("%s: registry open=%d bytes=%d forced=%d, want %d/%d/0", label, n, bytes, forced, len(want), wantBytes)
	}
}

// Given a table whose base is replaced again and again while snapshots
// hold the builds layered over each replaced base, when the cache and then
// each snapshot let go, then every base file closes at the release of its
// last holder — not before, not at a later table — and its bytes leave
// with it. The collector is disabled and never invoked, so nothing here can
// pass by a finalizer running.
func TestTinReplacedBaseClosesAtLastRelease(t *testing.T) {
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	setTinCompactRows(t, math.MaxInt/8)
	_, c := openReopenedLayeredFixture(t, t.TempDir(), 1200)
	stopTinSaver(c)

	const replacements = 6
	var (
		snaps []*Snapshot
		held  []*tinBaseFile // held[i]: the base snaps[i]'s build reads
		seen  []*tinBaseFile
	)
	for i := 0; i < replacements; i++ {
		mustPut(t, c, fmt.Sprintf("doc-%05d", (i*211+5)%1200), layeredDoc(i, 40+i))
		snap, err := c.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		build, err := c.tinBuild(snap)
		if err != nil {
			t.Fatal(err)
		}
		if build.base == nil || len(build.layers) == 0 {
			t.Fatalf("replacement %d: the snapshot's build is not layered over a base", i)
		}
		if i == 0 {
			seen = append(seen, build.base) // the reopened sidecar
		}
		if err := c.compactTinBuild(c.tinSidecarPath, build); err != nil {
			t.Fatal(err)
		}
		c.tinMu.Lock()
		compacted := c.tinBuilds[build.generation]
		c.tinMu.Unlock()
		if compacted == build || compacted.base == nil || compacted.base == build.base {
			t.Fatalf("replacement %d: compaction installed no new base", i)
		}
		snaps = append(snaps, snap)
		held = append(held, build.base)
		seen = append(seen, compacted.base)
	}
	// Every snapshot holds the base it layered over, and the cache holds
	// the compacted bases it still caches.
	want := func() map[*tinBaseFile]bool {
		w := map[*tinBaseFile]bool{}
		for i, s := range snaps {
			if s != nil {
				w[held[i]] = true
			}
		}
		c.tinMu.Lock()
		for _, b := range c.tinBuilds {
			if b.base != nil {
				w[b.base] = true
			}
		}
		c.tinMu.Unlock()
		return w
	}
	assertTinBasesOpen(t, c, "all held", seen, want())

	// The cache lets go: bases only it held close now.
	c.tinMu.Lock()
	c.releaseTinCacheLocked()
	c.tinMu.Unlock()
	assertTinBasesOpen(t, c, "cache released", seen, want())
	newest := seen[len(seen)-1]
	if _, err := newest.f.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("the newest base, held only by the cache, is still open: %v", err)
	}

	// Each snapshot's Close closes the base it alone held, at that Close.
	first := snaps[0]
	handle, err := first.TinBuildForPath("/body")
	if err != nil {
		t.Fatal(err)
	}
	for i := range snaps {
		_, beforeBytes, beforeCloses, _ := tinBaseFileStats(c)
		if err := snaps[i].Close(); err != nil {
			t.Fatal(err)
		}
		snaps[i] = nil
		assertTinBasesOpen(t, c, fmt.Sprintf("snapshot %d closed", i), seen, want())
		_, afterBytes, afterCloses, _ := tinBaseFileStats(c)
		if afterCloses != beforeCloses+1 || afterBytes != beforeBytes-held[i].size {
			t.Fatalf("snapshot %d: closes %d -> %d, bytes %d -> %d, want one file of %d bytes released",
				i, beforeCloses, afterCloses, beforeBytes, afterBytes, held[i].size)
		}
	}
	// A handle kept past its snapshot refuses instead of reading a closed
	// file.
	if handle.Ready() {
		t.Fatal("a handle reports Ready after its snapshot closed")
	}
	if _, err := handle.ParseTINQL("apple"); !errors.Is(err, ErrClosed) {
		t.Fatalf("ParseTINQL after Close: %v, want ErrClosed", err)
	}
	if _, err := handle.Score(tin.Query{}, 10, nil, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Score after Close: %v, want ErrClosed", err)
	}
	if _, err := handle.Match(tin.Query{}, nil, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Match after Close: %v, want ErrClosed", err)
	}
	if _, err := handle.RefreshScoreStats(tin.Query{}, nil, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("RefreshScoreStats after Close: %v, want ErrClosed", err)
	}
	if _, _, ok := handle.AppendCandidateMasks(c.primaryRouter.Load(), []tin.DocID{0}, nil, nil); ok {
		t.Fatal("AppendCandidateMasks after Close did not decline")
	}
	if _, err := first.TinBuildForPath("/body"); !errors.Is(err, ErrClosed) {
		t.Fatalf("TinBuildForPath on a closed snapshot: %v, want ErrClosed", err)
	}
	if open, bytes, _, forced := tinBaseFileStats(c); open != 0 || bytes != 0 || forced != 0 {
		t.Fatalf("after every holder released: open=%d bytes=%d forced=%d", open, bytes, forced)
	}
}

// Given counted objects whose last reference was released, when a holder
// races to acquire, then the count stays at zero, the acquire is refused,
// and the file is closed exactly once.
func TestTinRefsRefuseAcquireAfterZero(t *testing.T) {
	var r tinRefs
	r.init()
	if !r.tryAcquire() {
		t.Fatal("acquire on a live count refused")
	}
	if r.release() {
		t.Fatal("the first of two releases reported the last")
	}
	if !r.release() {
		t.Fatal("the last release was not reported")
	}
	if r.tryAcquire() || r.n.Load() != 0 || r.live() {
		t.Fatalf("a zero count revived: n=%d", r.n.Load())
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("release past zero did not panic")
			}
		}()
		r.release()
	}()

	f, err := os.CreateTemp(t.TempDir(), "base")
	if err != nil {
		t.Fatal(err)
	}
	var set tinBaseFiles
	base := set.adopt(f, "")
	build := sealTinBuild(&tinSnapshotBuild{}, base)
	pin := &tinSnapshotPin{}
	pin.init(build)
	// Racers enter and leave the pin while the owner drops it: every racer
	// either holds a live pin or is refused, and the file closes once,
	// after the last holder.
	var (
		wg       sync.WaitGroup
		refused  atomic.Int64
		start    = make(chan struct{})
		inFlight atomic.Int64
	)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < 2000; i++ {
				stripe, ok := pin.enterStripe()
				if !ok {
					refused.Add(1)
					continue
				}
				inFlight.Add(1)
				if _, err := f.Stat(); err != nil {
					t.Errorf("a pinned file is closed: %v", err)
				}
				inFlight.Add(-1)
				pin.releaseStripe(stripe)
			}
		}()
	}
	close(start)
	pin.release()
	wg.Wait()
	if _, ok := pin.enterStripe(); ok || build.acquire() || base.acquire() {
		t.Fatal("a released pin, build, or file accepted an acquire")
	}
	if _, err := f.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("the file survived its last holder: %v", err)
	}
	if open, _, closes, forced := set.stats(); open != 0 || closes != 1 || forced != 0 {
		t.Fatalf("open=%d closes=%d forced=%d, want 0/1/0", open, closes, forced)
	}
}

// Given readers searching shared and private snapshots while writes drive
// background compactions and a shared snapshot closes under its readers,
// then every search returns hits or ErrClosed, never a read of a closed
// file, and once the table closes every base file was released by its
// holders (none force-closed).
func TestTinConcurrentSearchCompactionAndSnapshotClose(t *testing.T) {
	setTinCompactRows(t, 300)
	db, c := openReopenedLayeredFixture(t, t.TempDir(), 2000)
	var (
		wg      sync.WaitGroup
		stop    = make(chan struct{})
		errs    = make(chan error, 64)
		writeMu sync.Mutex
	)
	report := func(err error) {
		select {
		case errs <- err:
		default:
		}
	}
	// Private snapshots: take, search, close.
	for g := 0; g < 3; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var scratch tin.SealedReadScratch
			for {
				select {
				case <-stop:
					return
				default:
				}
				snap, err := c.Snapshot()
				if err != nil {
					report(err)
					return
				}
				b, err := snap.TinBuildForPath("/body")
				if err == nil {
					var q tin.Query
					if q, err = b.ParseTINQL("apple OR gem"); err == nil {
						_, err = b.Score(q, 5, &scratch, nil)
					}
				}
				_ = snap.Close()
				if err != nil {
					report(err)
					return
				}
			}
		}()
	}
	// Shared snapshots closed under their readers.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for round := 0; ; round++ {
			select {
			case <-stop:
				return
			default:
			}
			snap, err := c.Snapshot()
			if err != nil {
				report(err)
				return
			}
			b, err := snap.TinBuildForPath("/body")
			if err != nil {
				report(err)
				_ = snap.Close()
				return
			}
			// Readers keep the handle and search until the snapshot's
			// Close refuses them.
			var readers sync.WaitGroup
			for r := 0; r < 2; r++ {
				readers.Add(1)
				go func() {
					defer readers.Done()
					var scratch tin.SealedReadScratch
					for {
						q, err := b.ParseTINQL("apple")
						if err == nil {
							_, err = b.Score(q, 5, &scratch, nil)
						}
						if errors.Is(err, ErrClosed) {
							return
						}
						if err != nil {
							report(err)
							return
						}
					}
				}()
			}
			_ = snap.Close()
			readers.Wait()
		}
	}()
	rng, n := uint64(0xabcdef), 2000
	for step := 0; step < 24; step++ {
		writeMu.Lock()
		layeredMutation(t, c, &rng, &n, step)
		writeMu.Unlock()
		_ = tinSearchKeys(t, c, "apple")
	}
	close(stop)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	waitTinCompactorIdle(c)
	if runs, _, _ := c.tinCompactStats(); runs == 0 {
		t.Fatal("setup: no compaction ran")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if open, bytes, closes, forced := tinBaseFileStats(c); open != 0 || bytes != 0 || forced != 0 || closes == 0 {
		t.Fatalf("after Close: open=%d bytes=%d closes=%d forced=%d", open, bytes, closes, forced)
	}
}

// Given warm durable TinBuild handles over a sidecar reader and over a
// layered view, then holding the snapshot's pin for each call allocates
// nothing: Score, Match, and RefreshScoreStats with caller-owned scratch run
// at zero allocations per call.
func TestTinBuildHandleWarmZeroAlloc(t *testing.T) {
	_, c := openReopenedLayeredFixture(t, t.TempDir(), 1200)
	check := func(label string, snap *Snapshot, wantLayered bool) {
		t.Helper()
		b, err := snap.TinBuildForPath("/body")
		if err != nil {
			t.Fatal(err)
		}
		if (b.layered != nil) != wantLayered || !b.Streams() {
			t.Fatalf("%s: setup: layered=%v streams=%v", label, b.layered != nil, b.Streams())
		}
		var (
			scratch tin.SealedReadScratch
			out     []tin.Scored
			ids     []tin.DocID
			st      tin.ScoreStats
		)
		q, err := b.ParseTINQL("apple")
		if err != nil {
			t.Fatal(err)
		}
		out, _ = b.Score(q, 10, &scratch, out[:0])
		ids, _ = b.Match(q, &scratch, ids[:0])
		_, _ = b.RefreshScoreStats(q, &st, &scratch)
		if n := alloctest.PerRun(50, func() { out, _ = b.Score(q, 10, &scratch, out[:0]) }); n != 0 {
			t.Errorf("%s: Score %v allocs/op, want 0", label, n)
		}
		if n := alloctest.PerRun(50, func() { ids, _ = b.Match(q, &scratch, ids[:0]) }); n != 0 {
			t.Errorf("%s: Match %v allocs/op, want 0", label, n)
		}
		if n := alloctest.PerRun(50, func() { _, _ = b.RefreshScoreStats(q, &st, &scratch) }); n != 0 {
			t.Errorf("%s: RefreshScoreStats %v allocs/op, want 0", label, n)
		}
	}
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	check("sidecar reader", snap, false)
	_ = snap.Close()
	mustPut(t, c, "doc-00077", layeredDoc(77, 5))
	snap, err = c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	check("layered", snap, true)
}

// Given a build over a base file held only by the saver's and the
// compactor's pending slots, when each slot lets go, then the file stays
// open while either holds it and closes at the last release.
func TestTinPendingSlotsHoldTheirBase(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "base")
	if err != nil {
		t.Fatal(err)
	}
	c := &Table{tinSidecarPath: f.Name() + ".tin"}
	base := c.tinBases.adopt(f, "")
	build := sealTinBuild(&tinSnapshotBuild{generation: 7, leafRefs: nil}, base)
	// The saver has no committer, so the offer waits in its slot; the
	// compactor is marked running, so the offer waits in its slot too.
	c.offerTinSidecarSave(&tinSidecarSave{path: c.tinSidecarPath, build: build})
	c.tinCompactor.mu.Lock()
	c.tinCompactor.running = true
	c.tinCompactor.mu.Unlock()
	c.offerTinCompaction(build)
	if c.tinSaver.pending == nil || c.tinCompactor.pending != build {
		t.Fatal("setup: an offer did not wait in its slot")
	}
	build.release() // the creator's reference
	if _, err := f.Stat(); err != nil {
		t.Fatalf("the base closed while both slots hold it: %v", err)
	}
	c.drainTinSidecarSaver()
	if _, err := f.Stat(); err != nil {
		t.Fatalf("the base closed while the compactor's slot holds it: %v", err)
	}
	c.tinCompactor.mu.Lock()
	c.tinCompactor.running = false
	c.tinCompactor.mu.Unlock()
	c.drainTinCompactor()
	if _, err := f.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("the base survived its last pending holder: %v", err)
	}
	if open, _, closes, forced := c.tinBases.stats(); open != 0 || closes != 1 || forced != 0 {
		t.Fatalf("open=%d closes=%d forced=%d, want 0/1/0", open, closes, forced)
	}
}

func TestTinExclusiveSnapshotRebind(t *testing.T) {
	_, c := openReopenedLayeredFixture(t, t.TempDir(), 1200)
	var s Snapshot
	defer s.Close()
	if err := c.SnapshotInto(&s); err != nil {
		t.Fatal(err)
	}
	old, err := s.TinBuildForPath("/body")
	if err != nil {
		t.Fatal(err)
	}
	run := func() {
		if err := c.SnapshotIntoExclusive(&s); err != nil {
			t.Fatal(err)
		}
		b, err := s.TinBuildForPath("/body")
		if err != nil || !b.Ready() || old.Ready() {
			t.Fatal("wrong pin lifetime", err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if s.exclusiveTin.pin.build != nil || s.exclusiveTin.handle.pin != nil {
			t.Fatal("build retained after close")
		}
	}
	run()
	if n := alloctest.PerRun(100, run); n != 0 {
		t.Errorf("exclusive snapshot took %v allocs", n)
	}
	mustPut(t, c, "doc-00077", layeredDoc(77, 5))
	run()
	if err := c.SnapshotInto(&s); err != nil {
		t.Fatal(err)
	}
	if s.exclusiveTin != nil {
		t.Fatal("ordinary snapshot borrowed reusable pin")
	}
}
