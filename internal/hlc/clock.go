package hlc

import (
	"errors"
	"math"
	"runtime"
	"sync/atomic"
	"time"
)

const (
	// DefaultMaxOffset is the default maximum tolerable clock skew between nodes (500ms).
	DefaultMaxOffset = 500 * time.Millisecond

	cacheLinePad = 64
	maxSpinIters = 16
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

// Clock is a cache-line-padded, zero-allocation Hybrid Logical Clock implementing
// Kulkarni et al. (2014) with strict monotonicity, causal ordering, logical
// overflow protection, and fail-closed max-offset enforcement.
//
// Readers calling Peek observe a consistent snapshot lock-free via a 63-bit
// sequence counter; writers calling Now or Update coordinate via a single atomic
// CAS word on an isolated cache line.
type Clock struct {
	physical  PhysicalClock
	maxOffset int64

	_ [cacheLinePad]byte

	// state packs a 1-bit writer lock (bit 0) and a 63-bit sequence counter (bits 1..63).
	// Even values mean idle/consistent; odd values mean a writer is updating wallTime/logical.
	state    atomic.Uint64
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
	for {
		s1 := c.state.Load()
		if s1&1 != 0 {
			runtime.Gosched()
			continue
		}
		w := c.wallTime.Load()
		l := c.logical.Load()
		s2 := c.state.Load()
		if s1 == s2 {
			return Timestamp{WallTime: w, Logical: l}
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

	locked := c.lock()
	curW := c.wallTime.Load()
	curL := c.logical.Load()

	var newW int64
	var newL int32
	if pt > curW {
		newW = pt
		newL = 0
	} else {
		newW = curW
		if curL < math.MaxInt32 {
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

	c.wallTime.Store(newW)
	c.logical.Store(newL)
	c.unlock(locked)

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

	locked := c.lock()
	curW := c.wallTime.Load()
	curL := c.logical.Load()

	var newW int64
	var newL int32
	var err error

	switch {
	case pt > curW && pt > remote.WallTime:
		newW = pt
		newL = 0

	case curW > remote.WallTime:
		newW, newL, err = advanceLogical(curW, curL, false, pt, c.maxOffset)

	case remote.WallTime > curW:
		newW, newL, err = advanceLogical(remote.WallTime, remote.Logical, true, pt, c.maxOffset)

	default: // curW == remote.WallTime
		maxL := curL
		remoteDrove := false
		if remote.Logical >= maxL {
			maxL = remote.Logical
			remoteDrove = true
		}
		newW, newL, err = advanceLogical(curW, maxL, remoteDrove, pt, c.maxOffset)
	}

	if err != nil {
		c.unlock(locked)
		return Timestamp{}, err
	}

	c.wallTime.Store(newW)
	c.logical.Store(newL)
	c.unlock(locked)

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

	locked := c.lock()
	cur := Timestamp{WallTime: c.wallTime.Load(), Logical: c.logical.Load()}
	high := cur
	if high.Less(floor) {
		high = floor
	}
	next := high.Next()
	if pt > next.WallTime {
		next = Timestamp{WallTime: pt}
	}
	c.wallTime.Store(next.WallTime)
	c.logical.Store(next.Logical)
	c.unlock(locked)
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

func (c *Clock) lock() uint64 {
	for spins := 0; ; spins++ {
		s := c.state.Load()
		if s&1 == 0 && c.state.CompareAndSwap(s, s+1) {
			return s + 1
		}
		if spins < maxSpinIters {
			continue
		}
		runtime.Gosched()
	}
}

func (c *Clock) unlock(lockedState uint64) {
	c.state.Store(lockedState + 1)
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
