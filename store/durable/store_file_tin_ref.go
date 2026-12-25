package durable

import (
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"unsafe"
)

// Explicit lifetimes for tin builds and the base files they read.
//
// A base file (a `.tin` sidecar or a compaction's scratch base) is opened
// once and read through io.ReaderAt by every build layered over it. Its
// lifetime is a reference count, not the garbage collector: each build that
// reads the file holds one reference, and the last release closes the
// handle, so an unlinked or superseded base returns its disk space the moment
// its last reader lets go.
//
// Builds are counted the same way. A build's holders are the table's
// cache entry, the snapshot that exposed it (for the snapshot's lifetime),
// the saver's and compactor's pending slots, and the operation running on
// it. A build's last release drops its base-file reference.
//
// Counts never revive: tryAcquire refuses a count that reached zero, so a
// holder racing the last release cannot resurrect a closed file. Every
// acquire is made by a holder that already owns a reference to the same
// object (the cache, a pending slot, a snapshot pin), so a refusal only
// happens on a bug or after Close.

// tinRefs is a reference count that refuses to revive once it reached zero.
type tinRefs struct{ n atomic.Int32 }

// init sets the creator's reference.
func (r *tinRefs) init() { r.n.Store(1) }

// tryAcquire adds a reference unless the count already reached zero.
func (r *tinRefs) tryAcquire() bool {
	for {
		n := r.n.Load()
		if n <= 0 {
			return false
		}
		if r.n.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

// release drops one reference and reports whether it was the last.
func (r *tinRefs) release() bool {
	n := r.n.Add(-1)
	if n < 0 {
		panic("vibedb: tin reference released past zero")
	}
	return n == 0
}

// live reports whether any reference remains.
func (r *tinRefs) live() bool { return r.n.Load() > 0 }

// tinBaseFile is one opened base file. linked names a scratch base the
// platform refused to unlink while open; it is removed after the close.
type tinBaseFile struct {
	refs   tinRefs
	f      *os.File
	size   int64
	linked string
	set    *tinBaseFiles
	closed bool // guarded by set.mu
	// declinedAt is the generation at which a layered derivation over
	// this file declined for size (0: never); derivations at that
	// generation or later skip every build over the file. Guarded by the
	// table's tinMu.
	declinedAt uint64
}

// acquire adds a reference for a new reader of the file.
func (b *tinBaseFile) acquire() bool { return b.refs.tryAcquire() }

// release drops one reference; the last closes the file.
func (b *tinBaseFile) release() {
	if b.refs.release() {
		b.set.close(b, false)
	}
}

// tinBaseFiles registers a table's open base files. Its mutex is a leaf:
// a release can run under tinMu or a saver or compactor mutex, and closing a
// file takes nothing else.
type tinBaseFiles struct {
	mu   sync.Mutex
	open map[*tinBaseFile]struct{}
	// closes counts files closed by their last release; forced counts files
	// Close found still open (a leaked reference) and closed itself.
	closes uint64
	forced uint64
}

// adopt registers f with the caller's reference.
func (s *tinBaseFiles) adopt(f *os.File, linked string) *tinBaseFile {
	b := &tinBaseFile{f: f, linked: linked, set: s}
	if fi, err := f.Stat(); err == nil {
		b.size = fi.Size()
	}
	b.refs.init()
	s.mu.Lock()
	if s.open == nil {
		s.open = make(map[*tinBaseFile]struct{})
	}
	s.open[b] = struct{}{}
	s.mu.Unlock()
	return b
}

func (s *tinBaseFiles) close(b *tinBaseFile, forced bool) {
	s.mu.Lock()
	if b.closed {
		s.mu.Unlock()
		return
	}
	b.closed = true
	delete(s.open, b)
	if forced {
		s.forced++
	} else {
		s.closes++
	}
	s.mu.Unlock()
	_ = b.f.Close()
	if b.linked != "" {
		if err := os.Remove(b.linked); err != nil && !errors.Is(err, os.ErrNotExist) {
			// The next open or drop of the table removes it.
			return
		}
	}
}

// closeLeaked closes every file a reference still holds open. Close calls it
// after releasing every holder it owns, so a file found here is a leak.
func (s *tinBaseFiles) closeLeaked() {
	s.mu.Lock()
	leaked := make([]*tinBaseFile, 0, len(s.open))
	for b := range s.open {
		leaked = append(leaked, b)
	}
	s.mu.Unlock()
	for _, b := range leaked {
		s.close(b, true)
	}
}

// stats reports the open base files, their bytes, and the close counters.
func (s *tinBaseFiles) stats() (open int, bytes int64, closes, forced uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for b := range s.open {
		bytes += b.size
	}
	return len(s.open), bytes, s.closes, s.forced
}

// acquire adds a reference to the build for a new holder.
func (b *tinSnapshotBuild) acquire() bool { return b.refs.tryAcquire() }

// release drops one holder; the last drops the build's base-file reference.
func (b *tinSnapshotBuild) release() {
	if b.refs.release() && b.base != nil {
		b.base.release()
	}
}

// sealTinBuild gives a newly made build its creator reference and its
// base-file reference. base must already be counted for the build: a fresh
// file's adopting reference, or one acquired from the parent's file.
func sealTinBuild(b *tinSnapshotBuild, base *tinBaseFile) *tinSnapshotBuild {
	b.base = base
	b.refs.init()
	return b
}

// shareTinBase acquires parent's base file for a build derived from it: the
// derivation reads the same file. ok is false when the file was already
// released, which no holder of parent can observe.
func shareTinBase(parent *tinSnapshotBuild) (*tinBaseFile, bool) {
	if parent.base == nil {
		return nil, true
	}
	return parent.base, parent.base.acquire()
}

type tinReadScratch struct {
	pin    tinSnapshotPin
	handle TinBuild
}

const (
	tinPinStripes    = 16
	tinPinStripeMask = tinPinStripes - 1
)

type tinPinStripe struct {
	n atomic.Int32
	// Pad to a full 128-byte cache line (x86-64 64 B + Apple Silicon 128 B).
	_ [124]byte
}

var _ [128]byte = [unsafe.Sizeof(tinPinStripe{})]byte{}

func tinPinStripeHint() uint32 {
	var marker byte
	address := uintptr(unsafe.Pointer(&marker))
	return uint32(((uint64(address)>>4)*0x9e3779b97f4a7c15)>>60) & tinPinStripeMask
}

// tinSnapshotPin is a snapshot's hold on the one build it exposes: the
// snapshot owns one base hold for its lifetime, and every concurrent TinBuild
// call increments its own cache-line-isolated stripe while it reads, so
// concurrent FTS searches never bounce a shared refcount cache line and
// Snapshot.Close never closes a file under a running search.
type tinSnapshotPin struct {
	closed   atomic.Bool
	released atomic.Bool
	base     atomic.Int32
	_        [120]byte
	stripes  [tinPinStripes]tinPinStripe
	build    *tinSnapshotBuild
}

// init binds build with the snapshot's own hold.
func (p *tinSnapshotPin) init(build *tinSnapshotBuild) {
	p.build = build
	p.released.Store(false)
	p.base.Store(1)
	p.closed.Store(false)
}

func (p *tinSnapshotPin) anyStripeActive() bool {
	for i := range p.stripes {
		if p.stripes[i].n.Load() != 0 {
			return true
		}
	}
	return false
}

func (p *tinSnapshotPin) maybeRelease() {
	if !p.closed.Load() || p.base.Load() != 0 {
		return
	}
	if p.anyStripeActive() {
		return
	}
	if p.released.CompareAndSwap(false, true) && p.build != nil {
		p.build.release()
	}
}

// enterStripe holds the pin on a cache-line-isolated stripe for one call; it
// fails once the snapshot closed. Callers must pair a true return with
// releaseStripe(stripe).
func (p *tinSnapshotPin) enterStripe() (uint32, bool) {
	if p == nil || p.closed.Load() {
		return 0, false
	}
	stripe := tinPinStripeHint()
	p.stripes[stripe].n.Add(1)
	if p.closed.Load() {
		if p.stripes[stripe].n.Add(-1) == 0 {
			p.maybeRelease()
		}
		return 0, false
	}
	return stripe, true
}

// releaseStripe drops one reference previously acquired on stripe.
func (p *tinSnapshotPin) releaseStripe(stripe uint32) {
	if p.stripes[stripe].n.Add(-1) == 0 {
		p.maybeRelease()
	}
}

// release drops the snapshot's own base hold at Close. The last active stripe
// reader (or this call, if no reader is active) releases the underlying build.
func (p *tinSnapshotPin) release() {
	p.closed.Store(true)
	p.base.Store(0)
	p.maybeRelease()
}

// live reports whether the snapshot still holds the pin.
func (p *tinSnapshotPin) live() bool {
	return p != nil && !p.released.Load() && (p.base.Load() > 0 || p.anyStripeActive())
}

// tinPin returns the build snap exposes, pinning it on first use. The pin
// lives until the snapshot closes; a closed snapshot reports ErrClosed. A
// pinned snapshot resolves without tinMu.
func (c *Table) tinPin(snap *Snapshot) (*tinSnapshotPin, error) {
	if snap.live != nil {
		return nil, ErrLiveSnapshot
	}
	if p := snap.tinPin.Load(); p != nil {
		return p, nil
	}
	c.tinMu.Lock()
	if p := snap.tinPin.Load(); p != nil {
		c.tinMu.Unlock()
		return p, nil
	}
	if snap.tinClosed.Load() {
		c.tinMu.Unlock()
		return nil, ErrClosed
	}
	build, err := c.tinBuildLocked(snap)
	if err != nil {
		c.tinMu.Unlock()
		return nil, err
	}
	var p *tinSnapshotPin
	if x := snap.exclusiveTin; x != nil {
		p = &x.pin
	} else {
		p = new(tinSnapshotPin)
	}
	p.init(build)
	snap.tinPin.Store(p)
	c.tinMu.Unlock()
	// Close sets tinClosed before it swaps the pin out, so either it sees
	// this pin or this check sees it closed.
	if snap.tinClosed.Load() {
		if q := snap.tinPin.Swap(nil); q != nil {
			q.release()
		}
		return nil, ErrClosed
	}
	return p, nil
}

// releaseTinPin drops the snapshot's pin at Close.
func (s *Snapshot) releaseTinPin() {
	s.tinClosed.Store(true)
	if p := s.tinPin.Swap(nil); p != nil {
		p.release()
	}
}
