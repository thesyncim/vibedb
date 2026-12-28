//go:build unix

// Package netpoll provides low-latency adaptive non-blocking socket polling
// wrappers for plain *net.TCPConn and *net.UnixConn connections.
package netpoll

import (
	"io"
	"math"
	"net"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/thesyncim/vibedb/internal/cores"
	"github.com/thesyncim/vibedb/internal/cpuwait"
)

const (
	adaptivePollHotWindow     = 250 * time.Microsecond
	adaptivePollMinBudget     = 25 * time.Microsecond
	adaptivePollDefaultBudget = 50 * time.Microsecond
	adaptivePollMaxBudget     = 100 * time.Microsecond
	adaptivePollTightIters    = 16
)

// adaptivePollActiveSpinners bounds the number of goroutines spinning in
// userspace across the entire process so busy-polling never starves runnable
// work or burns idle CPU.
var adaptivePollActiveSpinners atomic.Int64

func maxAdaptivePollSpinners() int64 {
	n := cores.Count() / 2
	if n <= 0 {
		return 0
	}
	if n > 4 {
		return 4
	}
	return int64(n)
}

func deadlineToUnixNano(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	if t.Before(time.Unix(0, 1)) {
		return 1
	}
	if t.Year() > 2260 {
		return math.MaxInt64
	}
	return t.UnixNano()
}

// adaptivePollConn wraps a plain kernel-socket net.Conn (*net.TCPConn or
// *net.UnixConn) with two zero-allocation fast paths:
//   - Direct non-blocking unix.Write inside raw.Control to skip
//     internal/poll.FD.Write overhead on writes that fit in the socket buffer.
//   - Adaptive hot-streak non-blocking unix.Read busy-polling after a recent
//     write (within 250us), bounded by both an EMA-tuned budget [25us, 100us]
//     and a process-wide spinner cap min(GOMAXPROCS/2, 4).
//
// Connections that are not plain *net.TCPConn/*net.UnixConn (such as *tls.Conn
// or net.Pipe) are returned unwrapped. Idle connections reset their hot streak
// immediately on budget expiry and sleep in the Go netpoller at 0% CPU.
//
// Read and Write are safe to call concurrently with each other and with
// SetReadDeadline/SetWriteDeadline/SetDeadline/Close, matching net.Conn.
type adaptivePollConn struct {
	net.Conn
	raw syscall.RawConn

	closed          atomic.Bool
	readDeadlineNS  atomic.Int64
	writeDeadlineNS atomic.Int64
	lastWriteNS     atomic.Int64
	emaArrivalNS    atomic.Int64

	// Pre-bound closures avoid per-call closure and slice-header escapes
	// through the syscall.RawConn.Control interface boundary. Read and Write
	// use disjoint fields so concurrent Read + Write calls remain race-free.
	readBuf []byte
	readN   int
	readErr error
	readFn  func(uintptr)

	writeBuf []byte
	writeN   int
	writeErr error
	writeFn  func(uintptr)
}

// WrapAdaptivePollConn wraps a plain *net.TCPConn or *net.UnixConn with
// adaptive hot-streak busy-polling and direct non-blocking writes. Non-plain
// connections (such as *tls.Conn or net.Pipe) and nil are returned unchanged.
// Wrapping is idempotent.
func WrapAdaptivePollConn(conn net.Conn) net.Conn {
	if conn == nil {
		return nil
	}
	if _, already := conn.(*adaptivePollConn); already {
		return conn
	}
	switch conn.(type) {
	case *net.TCPConn, *net.UnixConn:
	default:
		return conn
	}
	sc, ok := conn.(syscall.Conn)
	if !ok {
		return conn
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return conn
	}
	c := &adaptivePollConn{
		Conn: conn,
		raw:  raw,
	}
	c.readFn = func(fd uintptr) {
		c.readN, c.readErr = unix.Read(int(fd), c.readBuf)
	}
	c.writeFn = func(fd uintptr) {
		c.writeN, c.writeErr = unix.Write(int(fd), c.writeBuf)
	}
	return c
}

func (c *adaptivePollConn) recordArrival(arrivalNS int64) {
	if arrivalNS <= 0 {
		arrivalNS = 1
	}
	prev := c.emaArrivalNS.Load()
	if prev == 0 {
		c.emaArrivalNS.Store(arrivalNS)
		return
	}
	c.emaArrivalNS.Store((prev*3 + arrivalNS) >> 2)
}

func (c *adaptivePollConn) Read(p []byte) (int, error) {
	if len(p) == 0 || c.closed.Load() {
		return c.Conn.Read(p)
	}
	now := time.Now().UnixNano()
	if dl := c.readDeadlineNS.Load(); dl != 0 && now >= dl {
		return c.Conn.Read(p)
	}
	lastWrite := c.lastWriteNS.Load()
	if lastWrite != 0 && now >= lastWrite && now-lastWrite <= int64(adaptivePollHotWindow) {
		if maxSpin := maxAdaptivePollSpinners(); maxSpin > 0 {
			if adaptivePollActiveSpinners.Add(1) <= maxSpin {
				n, err, done := c.spinRead(p, now, lastWrite)
				adaptivePollActiveSpinners.Add(-1)
				if done {
					return n, err
				}
				if c.lastWriteNS.CompareAndSwap(lastWrite, 0) {
					c.emaArrivalNS.Store(0)
				}
			} else {
				adaptivePollActiveSpinners.Add(-1)
			}
		}
	}
	n, err := c.Conn.Read(p)
	if n > 0 && err == nil && lastWrite != 0 {
		after := time.Now().UnixNano()
		if after >= lastWrite && after-lastWrite <= int64(adaptivePollHotWindow) {
			c.recordArrival(after - lastWrite)
		} else {
			c.emaArrivalNS.Store(0)
		}
	}
	return n, err
}

func (c *adaptivePollConn) spinRead(p []byte, startNS, lastWriteNS int64) (int, error, bool) {
	ema := c.emaArrivalNS.Load()
	budget := int64(adaptivePollDefaultBudget)
	if ema > 0 {
		budget = ema * 2
		if budget < int64(adaptivePollMinBudget) {
			budget = int64(adaptivePollMinBudget)
		} else if budget > int64(adaptivePollMaxBudget) {
			budget = int64(adaptivePollMaxBudget)
		}
	}
	spinUntil := startNS + budget
	c.readBuf = p
	now := startNS
	var backoff cpuwait.Backoff
	for iters := 0; ; iters++ {
		if c.closed.Load() {
			c.readBuf = nil
			return 0, nil, false
		}
		if dl := c.readDeadlineNS.Load(); dl != 0 && now >= dl {
			c.readBuf = nil
			return 0, nil, false
		}
		c.readN = 0
		c.readErr = nil
		if err := c.raw.Control(c.readFn); err != nil {
			c.readBuf = nil
			return 0, nil, false
		}
		rerr := c.readErr
		if rerr == unix.EINTR {
			now = time.Now().UnixNano()
			if now >= spinUntil {
				c.readBuf = nil
				return 0, nil, false
			}
			continue
		}
		if rerr == nil {
			n := c.readN
			c.readBuf = nil
			if n == 0 {
				return 0, io.EOF, true
			}
			now = time.Now().UnixNano()
			if now >= lastWriteNS {
				c.recordArrival(now - lastWriteNS)
			}
			return n, nil, true
		}
		if rerr != unix.EAGAIN && rerr != unix.EWOULDBLOCK {
			c.readBuf = nil
			return 0, nil, false
		}
		now = time.Now().UnixNano()
		if now >= spinUntil {
			c.readBuf = nil
			return 0, nil, false
		}
		if iters >= adaptivePollTightIters {
			backoff.Spin()
		}
	}
}

func (c *adaptivePollConn) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if c.closed.Load() {
		return c.Conn.Write(p)
	}
	if dl := c.writeDeadlineNS.Load(); dl != 0 && time.Now().UnixNano() >= dl {
		return c.Conn.Write(p)
	}
	c.writeBuf = p
	c.writeN = 0
	c.writeErr = nil
	ctrlErr := c.raw.Control(c.writeFn)
	n, werr := c.writeN, c.writeErr
	c.writeBuf = nil
	if ctrlErr == nil && werr == nil && n == len(p) {
		c.lastWriteNS.Store(time.Now().UnixNano())
		return n, nil
	}
	if ctrlErr == nil && werr == nil && n > 0 {
		n2, err := c.Conn.Write(p[n:])
		if err == nil {
			c.lastWriteNS.Store(time.Now().UnixNano())
		}
		return n + n2, err
	}
	n, err := c.Conn.Write(p)
	if err == nil {
		c.lastWriteNS.Store(time.Now().UnixNano())
	}
	return n, err
}

func (c *adaptivePollConn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

func (c *adaptivePollConn) SetDeadline(t time.Time) error {
	ns := deadlineToUnixNano(t)
	c.readDeadlineNS.Store(ns)
	c.writeDeadlineNS.Store(ns)
	return c.Conn.SetDeadline(t)
}

func (c *adaptivePollConn) SetReadDeadline(t time.Time) error {
	c.readDeadlineNS.Store(deadlineToUnixNano(t))
	return c.Conn.SetReadDeadline(t)
}

func (c *adaptivePollConn) SetWriteDeadline(t time.Time) error {
	c.writeDeadlineNS.Store(deadlineToUnixNano(t))
	return c.Conn.SetWriteDeadline(t)
}
