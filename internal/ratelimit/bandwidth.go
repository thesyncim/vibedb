package ratelimit

import (
	"context"
	"math"
	"sync"
	"time"
)

const (
	burstFloor = 64 << 10
	burstMax   = 4 << 20
)

// Bandwidth shares one token bucket across concurrent transfers. The rate
// and burst are immutable. A nil bucket imposes no bandwidth limit.
type Bandwidth struct {
	mu             sync.Mutex
	bytesPerSecond int64
	burst          float64
	tokens         float64
	last           time.Time
}

// NewBandwidth starts with a full burst. A nonpositive rate disables the
// bucket. The default burst never exceeds one second of bandwidth.
func NewBandwidth(bytesPerSecond, burstBytes int64) *Bandwidth {
	if bytesPerSecond <= 0 {
		return nil
	}
	if burstBytes <= 0 {
		burstBytes = min(max(bytesPerSecond/10, burstFloor), burstMax, bytesPerSecond)
	}
	return &Bandwidth{
		bytesPerSecond: bytesPerSecond,
		burst:          float64(burstBytes),
		tokens:         float64(burstBytes),
		last:           time.Now(),
	}
}

// Limit returns the configured bytes per second, or zero when unlimited.
func (l *Bandwidth) Limit() int64 {
	if l == nil {
		return 0
	}
	return l.bytesPerSecond
}

// Burst returns the maximum burst in bytes, or zero when unlimited.
func (l *Bandwidth) Burst() int64 {
	if l == nil {
		return 0
	}
	return int64(l.burst)
}

// ReadSize caps a read at one burst so it can be charged in one reservation.
func (l *Bandwidth) ReadSize(n int) int {
	if burst := int(l.Burst()); burst > 0 && n > burst {
		return burst
	}
	return n
}

// WaitN waits for n bytes and returns the cancellation cause on failure.
func (l *Bandwidth) WaitN(ctx context.Context, n int) error {
	if !l.WaitBytes(ctx, n) {
		return context.Cause(ctx)
	}
	return nil
}

// WaitBytes reports whether the transfer acquired its budget before
// cancellation. Even an unlimited transfer observes a canceled context.
// Only the pending chunk is refunded if cancellation interrupts a wait.
func (l *Bandwidth) WaitBytes(ctx context.Context, n int) bool {
	if ctx != nil && ctx.Err() != nil {
		return false
	}
	if l == nil || l.bytesPerSecond <= 0 {
		return true
	}
	for n > 0 {
		chunk := n
		if float64(chunk) > l.burst {
			chunk = max(1, int(l.burst))
		}
		wait := l.reserve(float64(chunk))
		if wait > 0 && !waitFor(ctx, wait) {
			l.refund(float64(chunk))
			return false
		}
		n -= chunk
		if n > 0 && ctx != nil && ctx.Err() != nil {
			return false
		}
	}
	return true
}

// Negative tokens represent reservations made by waiters. Never hold the
// mutex while sleeping or waiting for the caller's context.
func (l *Bandwidth) reserve(want float64) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if now.After(l.last) {
		elapsed := now.Sub(l.last).Seconds()
		l.tokens = min(l.burst, l.tokens+elapsed*float64(l.bytesPerSecond))
		l.last = now
	}
	l.tokens -= want
	if l.tokens >= 0 {
		return 0
	}
	seconds := -l.tokens / float64(l.bytesPerSecond)
	return max(time.Nanosecond, time.Duration(math.Ceil(seconds*float64(time.Second))))
}

func (l *Bandwidth) refund(amount float64) {
	l.mu.Lock()
	l.tokens = min(l.burst, l.tokens+amount)
	l.mu.Unlock()
}

func waitFor(ctx context.Context, delay time.Duration) bool {
	if ctx == nil {
		time.Sleep(delay)
		return true
	}
	timer := time.NewTimer(delay)
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		timer.Stop()
		return false
	}
}
