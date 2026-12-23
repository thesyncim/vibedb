package sim

import (
	"math/bits"
	"time"
)

// RNG is a deterministic xoshiro256** generator seeded via splitmix64.
// It holds no heap pointers and performs zero allocations.
type RNG struct {
	s [4]uint64
}

// NewRNG initializes a deterministic RNG from seed.
func NewRNG(seed uint64) RNG {
	x := seed
	var r RNG
	for i := range r.s {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		r.s[i] = z ^ (z >> 31)
	}
	return r
}

// NextUint64 returns the next pseudo-random uint64.
func (r *RNG) NextUint64() uint64 {
	res := bits.RotateLeft64(r.s[1]*5, 7) * 9
	t := r.s[1] << 17
	r.s[2] ^= r.s[0]
	r.s[3] ^= r.s[1]
	r.s[1] ^= r.s[2]
	r.s[0] ^= r.s[3]
	r.s[2] ^= t
	r.s[3] = bits.RotateLeft64(r.s[3], 45)
	return res
}

// Uint64n returns a uniformly distributed value in [0, n). Returns 0 when n == 0.
func (r *RNG) Uint64n(n uint64) uint64 {
	if n == 0 {
		return 0
	}
	// Lemire's fast range reduction avoids modulo bias.
	hi, lo := bits.Mul64(r.NextUint64(), n)
	if lo < n {
		t := (-n) % n
		for lo < t {
			hi, lo = bits.Mul64(r.NextUint64(), n)
		}
	}
	return hi
}

// Intn returns a uniformly distributed value in [0, n). Returns 0 when n <= 0.
func (r *RNG) Intn(n int) int {
	if n <= 0 {
		return 0
	}
	return int(r.Uint64n(uint64(n)))
}

// Float64 returns a uniform float64 in [0, 1).
func (r *RNG) Float64() float64 {
	return float64(r.NextUint64()>>11) * (1.0 / (1 << 53))
}

// Bool returns true with probability prob in [0, 1].
func (r *RNG) Bool(prob float64) bool {
	if prob <= 0 {
		return false
	}
	if prob >= 1 {
		return true
	}
	return r.Float64() < prob
}

type timerEntry struct {
	fireAtNS int64
	seq      uint64
	id       uint64
	tag      uint32
	canceled bool
}

func (a timerEntry) before(b timerEntry) bool {
	if a.fireAtNS != b.fireAtNS {
		return a.fireAtNS < b.fireAtNS
	}
	return a.seq < b.seq
}

// Clock is a deterministic virtual clock with a pointer-free min-heap timer
// queue and seeded RNG. It spawns zero goroutines and allocates 0 B/op on warm
// Advance and StepNext calls. Not safe for concurrent use without external
// synchronization.
type Clock struct {
	nowNS   int64
	nextSeq uint64
	rng     RNG
	timers  []timerEntry
	live    int
}

// NewClock creates a virtual clock seeded with seed starting at startNS.
func NewClock(seed uint64, startNS int64) *Clock {
	return &Clock{
		nowNS: startNS,
		rng:   NewRNG(seed),
	}
}

// Now returns the current virtual time as a UTC time.Time.
func (c *Clock) Now() time.Time {
	return time.Unix(0, c.nowNS).UTC()
}

// NowNS returns the current virtual time in nanoseconds since the Unix epoch.
func (c *Clock) NowNS() int64 {
	return c.nowNS
}

// RNG returns the clock's deterministic random number generator.
func (c *Clock) RNG() *RNG {
	return &c.rng
}

// PendingTimers returns the number of scheduled, non-canceled timers.
func (c *Clock) PendingTimers() int {
	return c.live
}

// ScheduleAfter registers a timer firing after delay with caller-assigned id
// and tag, returning the unique sequence token that Cancel accepts.
func (c *Clock) ScheduleAfter(delay time.Duration, id uint64, tag uint32) uint64 {
	if delay < 0 {
		delay = 0
	}
	c.nextSeq++
	seq := c.nextSeq
	c.timers = append(c.timers, timerEntry{
		fireAtNS: c.nowNS + delay.Nanoseconds(),
		seq:      seq,
		id:       id,
		tag:      tag,
	})
	c.live++
	c.siftUp(len(c.timers) - 1)
	return seq
}

// Cancel marks the timer with sequence token seq as canceled.
func (c *Clock) Cancel(seq uint64) bool {
	for i := range c.timers {
		if c.timers[i].seq == seq && !c.timers[i].canceled {
			c.timers[i].canceled = true
			c.live--
			return true
		}
	}
	return false
}

// Advance moves virtual time forward by d (clamped >= 0) and fires every due
// timer in strict (fireAtNS, seq) order. Performs 0 B/op warm.
func (c *Clock) Advance(d time.Duration, fire func(id uint64, tag uint32, firedAt time.Time)) int {
	if d > 0 {
		c.nowNS += d.Nanoseconds()
	}
	fired := 0
	for len(c.timers) > 0 && c.timers[0].fireAtNS <= c.nowNS {
		ev := c.popMin()
		if ev.canceled {
			continue
		}
		c.live--
		fired++
		if fire != nil {
			fire(ev.id, ev.tag, time.Unix(0, ev.fireAtNS).UTC())
		}
	}
	return fired
}

// StepNext advances virtual time directly to the next live timer and fires it.
// Returns false when no live timers remain.
func (c *Clock) StepNext(fire func(id uint64, tag uint32, firedAt time.Time)) bool {
	for len(c.timers) > 0 {
		ev := c.popMin()
		if ev.canceled {
			continue
		}
		c.live--
		if ev.fireAtNS > c.nowNS {
			c.nowNS = ev.fireAtNS
		}
		if fire != nil {
			fire(ev.id, ev.tag, time.Unix(0, ev.fireAtNS).UTC())
		}
		return true
	}
	return false
}

func (c *Clock) popMin() timerEntry {
	minEv := c.timers[0]
	last := len(c.timers) - 1
	c.timers[0] = c.timers[last]
	c.timers = c.timers[:last]
	if len(c.timers) > 0 {
		c.siftDown(0)
	}
	return minEv
}

func (c *Clock) siftUp(i int) {
	for i > 0 {
		p := (i - 1) / 2
		if !c.timers[i].before(c.timers[p]) {
			return
		}
		c.timers[i], c.timers[p] = c.timers[p], c.timers[i]
		i = p
	}
}

func (c *Clock) siftDown(i int) {
	n := len(c.timers)
	for {
		l := 2*i + 1
		if l >= n {
			return
		}
		best := l
		if r := l + 1; r < n && c.timers[r].before(c.timers[l]) {
			best = r
		}
		if !c.timers[best].before(c.timers[i]) {
			return
		}
		c.timers[i], c.timers[best] = c.timers[best], c.timers[i]
		i = best
	}
}
