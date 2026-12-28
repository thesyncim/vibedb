package hlc

import (
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/cpuwait"
)

const (
	// DefaultMaxOffset is the default maximum tolerable clock skew between nodes (500ms).
	DefaultMaxOffset = 500 * time.Millisecond

	// cacheLinePad uses 128 bytes to prevent false sharing on both 64-byte x86
	// and 128-byte ARM64 (Apple Silicon / Neoverse) cache lines.
	cacheLinePad = 128
	maxSpinIters = 2

	// Packed 64-bit fast-path state per immutable clockEpoch:
	//   bit  63     : packedSlowBit (0 = lock-free CAS active, 1 = permanently retired)
	//   bits 31..62 : deltaWall in ns above epoch.baseWall (32 bits ≈ 4.29s per epoch)
	//   bits  0..30 : logical counter (31 bits = full 0..math.MaxInt32 range!)
	packedSlowBit     uint64 = 1 << 63
	packedLogicalBits        = 31
	packedLogicalMask uint64 = (1 << packedLogicalBits) - 1
	packedDeltaBits          = 32
	packedMaxDelta    uint64 = (1 << packedDeltaBits) - 1
)

var (
	// ErrClockOffsetExceeded is returned by Clock.Update when a remote timestamp
	// exceeds the local physical clock by more than the configured maxOffset.
	ErrClockOffsetExceeded = errors.New("hlc: remote timestamp exceeds max clock offset")

	// ErrLogicalOverflow is returned by Clock.Update when advancing the logical
	// counter would overflow {math.MaxInt64, math.MaxInt32}.
	ErrLogicalOverflow = errors.New("hlc: logical clock overflow")
)

// PhysicalClock returns the current physical wall time in nanoseconds.
type PhysicalClock func() int64

// UnixNanoPhysicalClock is the default PhysicalClock backed by time.Now().UnixNano().
func UnixNanoPhysicalClock() int64 {
	return time.Now().UnixNano()
}

// clockEpoch holds a lock-free fast-path window anchored at an immutable baseWall.
// Once packedSlowBit is set on packed, the epoch is permanently retired and never
// reopened, eliminating ABA hazards without version bits.
type clockEpoch struct {
	baseWall int64
	_        [cacheLinePad - 8]byte
	packed   atomic.Uint64
	_        [cacheLinePad - 8]byte
}

func newClockEpoch(wall int64, logical int32) *clockEpoch {
	if logical < 0 || uint64(logical) > packedLogicalMask || wall > math.MaxInt64-int64(packedMaxDelta) {
		return nil
	}
	ep := &clockEpoch{baseWall: wall}
	ep.packed.Store(uint64(logical))
	return ep
}

func decodePacked(baseWall int64, p uint64) (int64, int32) {
	return baseWall + int64(p>>packedLogicalBits), int32(p & packedLogicalMask)
}

func encodePacked(baseWall, wall int64, logical int32) (uint64, bool) {
	if wall < baseWall || logical < 0 || uint64(logical) > packedLogicalMask {
		return 0, false
	}
	delta := uint64(wall) - uint64(baseWall)
	if delta > packedMaxDelta {
		return 0, false
	}
	return (delta << packedLogicalBits) | uint64(logical), true
}

// Clock is a cache-line-padded, zero-allocation Hybrid Logical Clock implementing
// Kulkarni et al. (2014) with strict monotonicity, causal ordering, logical
// overflow protection, and fail-closed max-offset enforcement.
//
// In steady state, Peek is wait-free and Now, Update, and Absorb execute via a
// single lock-free 64-bit CAS on an isolated cache line (covering ~4.29 seconds
// of wall-time progression and the full 31-bit [0..math.MaxInt32] logical range
// per epoch). Rare epoch rollovers and extreme-domain edge cases transition
// cleanly through a slow-path mutex without ever violating monotonicity or
// suffering ABA.
type Clock struct {
	physical  PhysicalClock
	maxOffset int64

	_ [cacheLinePad]byte

	epoch atomic.Pointer[clockEpoch]

	_ [cacheLinePad]byte

	// Slow-path synchronization (used only on initial setup, ~4.29s epoch rollovers,
	// or timestamps outside the fast packed domain).
	mu       sync.Mutex
	seq      atomic.Uint64
	wallTime atomic.Int64
	logical  atomic.Int32

	_ [cacheLinePad]byte
}

// NewClock creates a new Hybrid Logical Clock.
// If physical is nil, UnixNanoPhysicalClock is used.
// If maxOffset <= 0, max-offset enforcement on Update is disabled.
func NewClock(physical PhysicalClock, maxOffset time.Duration) *Clock {
	if physical == nil {
		physical = UnixNanoPhysicalClock
	}
	var offsetNS int64
	if maxOffset > 0 {
		offsetNS = int64(maxOffset)
	}
	return &Clock{
		physical:  physical,
		maxOffset: offsetNS,
	}
}

// MaxOffset returns the configured maximum tolerable clock skew.
func (c *Clock) MaxOffset() time.Duration {
	return time.Duration(c.maxOffset)
}

// Peek returns the latest timestamp generated or observed by the clock without
// advancing it. Peek is lock-free and never writes to the clock's cache line.
func (c *Clock) Peek() Timestamp {
	var backoff cpuwait.Backoff
	for spins := 0; ; spins++ {
		if ep := c.epoch.Load(); ep != nil {
			p := ep.packed.Load()
			if p&packedSlowBit == 0 {
				w, l := decodePacked(ep.baseWall, p)
				return Timestamp{WallTime: w, Logical: l}
			}
		}
		s1 := c.seq.Load()
		if s1&1 != 0 {
			if spins >= maxSpinIters {
				backoff.Spin()
			}
			continue
		}
		w := c.wallTime.Load()
		l := c.logical.Load()
		if ep := c.epoch.Load(); ep != nil && ep.packed.Load()&packedSlowBit == 0 {
			continue
		}
		s2 := c.seq.Load()
		if s1 == s2 {
			return Timestamp{WallTime: w, Logical: l}
		}
		if spins >= maxSpinIters {
			backoff.Spin()
		}
	}
}

// PeekNow returns the later of Peek and the physical clock reading, without
// advancing the clock: a lower bound on the next timestamp Now, Update or
// Absorb returns.
func (c *Clock) PeekNow() Timestamp {
	peeked := c.Peek()
	if physical := (Timestamp{WallTime: c.physicalNow()}); peeked.Less(physical) {
		return physical
	}
	return peeked
}

// Now advances the local clock and returns a strictly monotonically increasing Timestamp.
// Even if the underlying physical clock jumps backwards or stalls, every call to Now
// produces a Timestamp strictly greater than all previous timestamps from this Clock.
func (c *Clock) Now() Timestamp {
	pt := c.physicalNow()
	if ts, ok := c.tryNowFast(pt); ok {
		return ts
	}
	return c.nowSlow(pt)
}

func (c *Clock) tryNowFast(pt int64) (Timestamp, bool) {
	for epochRetries := 0; epochRetries < 2; epochRetries++ {
		ep := c.epoch.Load()
		if ep == nil {
			return Timestamp{}, false
		}
		base := ep.baseWall
		retired := false
		var backoff cpuwait.Backoff
		for spins := 0; ; spins++ {
			p := ep.packed.Load()
			if p&packedSlowBit != 0 {
				retired = true
				break
			}
			curW, curL := decodePacked(base, p)
			var newW int64
			var newL int32
			if pt > curW {
				newW = pt
				newL = 0
			} else {
				newW = curW
				if curL < math.MaxInt32 {
					newL = curL + 1
				} else {
					return Timestamp{}, false
				}
			}
			nextP, ok := encodePacked(base, newW, newL)
			if !ok {
				return Timestamp{}, false
			}
			if ep.packed.CompareAndSwap(p, nextP) {
				return Timestamp{WallTime: newW, Logical: newL}, true
			}
			if spins >= maxSpinIters {
				backoff.Spin()
			}
		}
		if retired && c.epoch.Load() != ep {
			continue
		}
		return Timestamp{}, false
	}
	return Timestamp{}, false
}

func (c *Clock) nowSlow(pt int64) Timestamp {
	c.mu.Lock()
	// Another goroutine may have already initialized or rolled the epoch while
	// we waited for mu; reuse it without retiring and reallocating.
	if ts, ok := c.tryNowFast(pt); ok {
		c.mu.Unlock()
		return ts
	}
	seqOdd, curW, curL := c.beginSlowLocked()

	var newW int64
	var newL int32
	if pt > curW {
		newW = pt
		newL = 0
	} else {
		newW = curW
		if curL < 0 {
			newL = 0
		} else if curL < math.MaxInt32 {
			newL = curL + 1
		} else if curW < math.MaxInt64 {
			newW = curW + 1
			newL = 0
		} else {
			// Saturated at absolute maximum representable Timestamp.
			newW = math.MaxInt64
			newL = math.MaxInt32
		}
	}

	c.finishSlowLocked(seqOdd, newW, newL)
	c.mu.Unlock()
	return Timestamp{WallTime: newW, Logical: newL}
}

// Update incorporates a remote Timestamp into the local clock and returns a new
// local Timestamp that is strictly greater than both the previous local Timestamp
// and remote, while also >= physicalNow.
//
// If maxOffset > 0 and remote.WallTime - physicalNow > maxOffset, Update fails
// closed with ErrClockOffsetExceeded without mutating local clock state.
func (c *Clock) Update(remote Timestamp) (Timestamp, error) {
	pt := c.physicalNow()
	if c.maxOffset > 0 && exceedsOffset(remote.WallTime, pt, c.maxOffset) {
		return Timestamp{}, ErrClockOffsetExceeded
	}
	if ts, err, done := c.tryUpdateFast(remote, pt); done {
		return ts, err
	}
	return c.updateSlow(remote, pt)
}

func (c *Clock) tryUpdateFast(remote Timestamp, pt int64) (Timestamp, error, bool) {
	for epochRetries := 0; epochRetries < 2; epochRetries++ {
		ep := c.epoch.Load()
		if ep == nil {
			return Timestamp{}, nil, false
		}
		base := ep.baseWall
		retired := false
		var backoff cpuwait.Backoff
		for spins := 0; ; spins++ {
			p := ep.packed.Load()
			if p&packedSlowBit != 0 {
				retired = true
				break
			}
			curW, curL := decodePacked(base, p)
			newW, newL, err := computeUpdate(curW, curL, remote, pt, c.maxOffset)
			if err != nil {
				return Timestamp{}, err, true
			}
			nextP, ok := encodePacked(base, newW, newL)
			if !ok {
				return Timestamp{}, nil, false
			}
			if ep.packed.CompareAndSwap(p, nextP) {
				return Timestamp{WallTime: newW, Logical: newL}, nil, true
			}
			if spins >= maxSpinIters {
				backoff.Spin()
			}
		}
		if retired && c.epoch.Load() != ep {
			continue
		}
		return Timestamp{}, nil, false
	}
	return Timestamp{}, nil, false
}

func (c *Clock) updateSlow(remote Timestamp, pt int64) (Timestamp, error) {
	c.mu.Lock()
	if ts, err, done := c.tryUpdateFast(remote, pt); done {
		c.mu.Unlock()
		return ts, err
	}
	seqOdd, curW, curL := c.beginSlowLocked()

	newW, newL, err := computeUpdate(curW, curL, remote, pt, c.maxOffset)
	if err != nil {
		// Reinstall a fast epoch at the unchanged state if representable so
		// rejected Updates never leave the clock stuck on the slow path.
		c.finishSlowLocked(seqOdd, curW, curL)
		c.mu.Unlock()
		return Timestamp{}, err
	}

	c.finishSlowLocked(seqOdd, newW, newL)
	c.mu.Unlock()
	return Timestamp{WallTime: newW, Logical: newL}, nil
}

// Absorb incorporates floor without any max-offset refusal and returns a
// Timestamp strictly greater than floor and than every Timestamp this Clock
// produced or observed before, and at least the physical reading. It is the
// unconditional form of Update for a floor that is already committed history
// (a replicated commit clock), which the local clock must exceed even when the
// floor is ahead of local physical time. At {math.MaxInt64, math.MaxInt32} it
// saturates and returns that maximum, which is not strictly greater; callers
// that require strictness compare the result with floor.
func (c *Clock) Absorb(floor Timestamp) Timestamp {
	pt := c.physicalNow()
	if ts, ok := c.tryAbsorbFast(floor, pt); ok {
		return ts
	}
	return c.absorbSlow(floor, pt)
}

func (c *Clock) tryAbsorbFast(floor Timestamp, pt int64) (Timestamp, bool) {
	for epochRetries := 0; epochRetries < 2; epochRetries++ {
		ep := c.epoch.Load()
		if ep == nil {
			return Timestamp{}, false
		}
		base := ep.baseWall
		retired := false
		var backoff cpuwait.Backoff
		for spins := 0; ; spins++ {
			p := ep.packed.Load()
			if p&packedSlowBit != 0 {
				retired = true
				break
			}
			curW, curL := decodePacked(base, p)
			next := computeAbsorb(Timestamp{WallTime: curW, Logical: curL}, floor, pt)
			nextP, ok := encodePacked(base, next.WallTime, next.Logical)
			if !ok {
				return Timestamp{}, false
			}
			if ep.packed.CompareAndSwap(p, nextP) {
				return next, true
			}
			if spins >= maxSpinIters {
				backoff.Spin()
			}
		}
		if retired && c.epoch.Load() != ep {
			continue
		}
		return Timestamp{}, false
	}
	return Timestamp{}, false
}

func (c *Clock) absorbSlow(floor Timestamp, pt int64) Timestamp {
	c.mu.Lock()
	if ts, ok := c.tryAbsorbFast(floor, pt); ok {
		c.mu.Unlock()
		return ts
	}
	seqOdd, curW, curL := c.beginSlowLocked()
	next := computeAbsorb(Timestamp{WallTime: curW, Logical: curL}, floor, pt)
	c.finishSlowLocked(seqOdd, next.WallTime, next.Logical)
	c.mu.Unlock()
	return next
}

// NewReadCut generates a fresh ReadTS via Now and returns a ReadCut whose
// uncertainty window spans [ReadTS, ReadTS + MaxOffset].
func (c *Clock) NewReadCut() ReadCut {
	return NewReadCut(c.Now(), c.MaxOffset())
}

func (c *Clock) physicalNow() int64 {
	if c.physical == nil {
		return UnixNanoPhysicalClock()
	}
	return c.physical()
}

// beginSlowLocked marks the slow-path seqlock odd BEFORE retiring any active
// fast-path epoch so concurrent Peek() calls can never observe stale slow-path
// wallTime/logical fields during an epoch transition. Caller must hold c.mu.
func (c *Clock) beginSlowLocked() (uint64, int64, int32) {
	seqOdd := c.seq.Load() + 1
	c.seq.Store(seqOdd)
	if ep := c.epoch.Load(); ep != nil {
		for {
			p := ep.packed.Load()
			if p&packedSlowBit != 0 {
				break
			}
			if ep.packed.CompareAndSwap(p, p|packedSlowBit) {
				w, l := decodePacked(ep.baseWall, p)
				return seqOdd, w, l
			}
		}
	}
	return seqOdd, c.wallTime.Load(), c.logical.Load()
}

func (c *Clock) finishSlowLocked(seqOdd uint64, newW int64, newL int32) {
	c.wallTime.Store(newW)
	c.logical.Store(newL)
	c.epoch.Store(newClockEpoch(newW, newL))
	c.seq.Store(seqOdd + 1)
}

func computeUpdate(curW int64, curL int32, remote Timestamp, pt, maxOffset int64) (int64, int32, error) {
	switch {
	case pt > curW && pt > remote.WallTime:
		return pt, 0, nil
	case curW > remote.WallTime:
		return advanceLogical(curW, curL, false, pt, maxOffset)
	case remote.WallTime > curW:
		return advanceLogical(remote.WallTime, remote.Logical, true, pt, maxOffset)
	default: // curW == remote.WallTime
		maxL := curL
		remoteDrove := false
		if remote.Logical >= maxL {
			maxL = remote.Logical
			remoteDrove = true
		}
		return advanceLogical(curW, maxL, remoteDrove, pt, maxOffset)
	}
}

func computeAbsorb(cur, floor Timestamp, pt int64) Timestamp {
	high := cur
	if high.Less(floor) {
		high = floor
	}
	var next Timestamp
	if high.Logical < 0 {
		next = Timestamp{WallTime: high.WallTime, Logical: 0}
	} else {
		next = high.Next()
	}
	if pt > next.WallTime {
		next = Timestamp{WallTime: pt}
	}
	return next
}

// exceedsOffset reports whether remoteWall - physicalNow > maxOffset without signed overflow.
func exceedsOffset(remoteWall, physicalNow, maxOffset int64) bool {
	if remoteWall <= physicalNow {
		return false
	}
	return uint64(remoteWall)-uint64(physicalNow) > uint64(maxOffset)
}

func advanceLogical(wall int64, logical int32, checkOffset bool, pt, maxOffset int64) (int64, int32, error) {
	if logical < 0 {
		return wall, 0, nil
	}
	if logical < math.MaxInt32 {
		return wall, logical + 1, nil
	}
	if wall == math.MaxInt64 {
		return 0, 0, ErrLogicalOverflow
	}
	nextWall := wall + 1
	if checkOffset && maxOffset > 0 && exceedsOffset(nextWall, pt, maxOffset) {
		return 0, 0, ErrClockOffsetExceeded
	}
	return nextWall, 0, nil
}
