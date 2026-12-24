//go:build unix

package pgwire

import (
	"io"
	"math"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

type blockingTimeoutErr struct{}

func (blockingTimeoutErr) Error() string   { return "i/o timeout" }
func (blockingTimeoutErr) Timeout() bool   { return true }
func (blockingTimeoutErr) Temporary() bool { return true }

func maxBlockingTCPConns() int32 {
	n := int32(4 * runtime.GOMAXPROCS(0))
	if n < 32 {
		return 32
	}
	if n > 64 {
		return 64
	}
	return n
}

func blockingDeadlineToNano(t time.Time) int64 {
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

// blockingTCPConn wraps a plain *net.TCPConn with a duplicated blocking socket
// FD driven on a pinned OS thread (runtime.LockOSThread). Keeping Read/Write
// off Go's netpoller eliminates kqueue/pthread_cond wakeups and sched.lock
// contention under concurrent request/response traffic.
//
// Invariant: unix.SetNonblock(dupFD, false) mutates the shared open file
// description, so orig must never be read or written while the connection is
// promoted. Demote and Close restore O_NONBLOCK before closing dupFD so orig
// resumes normal netpoller behavior cleanly.
type blockingTCPConn struct {
	orig *net.TCPConn
	fd   int

	counter  *atomic.Int32
	released atomic.Bool
	pinned   bool // owning goroutine only

	closeMu  sync.Mutex
	fdClosed bool

	closed  atomic.Bool
	demoted atomic.Bool

	readDeadlineNS  atomic.Int64
	writeDeadlineNS atomic.Int64

	// Cached SO_RCVTIMEO / SO_SNDTIMEO state (owning goroutine only) so
	// steady-state reads/writes issue zero setsockopt syscalls.
	lastRcvTimeoutNS int64
	lastRcvDL        int64
	lastRcvRefreshNS int64
	lastSndTimeoutNS int64
	lastSndDL        int64
	lastSndRefreshNS int64
}

// tryPromoteBlockingTCP attempts to promote conn onto a duplicated blocking FD
// pinned to the calling goroutine's OS thread. Non-TCP connections, saturated
// servers, or setup errors return (nil, false) without altering conn.
func tryPromoteBlockingTCP(counter *atomic.Int32, conn net.Conn) (*blockingTCPConn, bool) {
	if counter == nil || conn == nil {
		return nil, false
	}
	tcpConn, ok := conn.(*net.TCPConn)
	if !ok {
		return nil, false
	}
	if counter.Add(1) > maxBlockingTCPConns() {
		counter.Add(-1)
		return nil, false
	}
	raw, err := tcpConn.SyscallConn()
	if err != nil {
		counter.Add(-1)
		return nil, false
	}
	dupFD := -1
	var dupErr error
	if err := raw.Control(func(fd uintptr) {
		dupFD, dupErr = unix.Dup(int(fd))
	}); err != nil || dupErr != nil || dupFD < 0 {
		if dupFD >= 0 {
			_ = unix.Close(dupFD)
		}
		counter.Add(-1)
		return nil, false
	}
	unix.CloseOnExec(dupFD)
	if err := unix.SetNonblock(dupFD, false); err != nil {
		_ = unix.Close(dupFD)
		counter.Add(-1)
		return nil, false
	}
	runtime.LockOSThread()
	return &blockingTCPConn{
		orig:    tcpConn,
		fd:      dupFD,
		counter: counter,
		pinned:  true,
	}, true
}

func (bt *blockingTCPConn) releaseSlot() {
	if bt.released.CompareAndSwap(false, true) && bt.counter != nil {
		bt.counter.Add(-1)
	}
}

func (bt *blockingTCPConn) unpin() {
	if bt.pinned {
		bt.pinned = false
		runtime.UnlockOSThread()
	}
}

// applyTimeout configures SO_RCVTIMEO or SO_SNDTIMEO on bt.fd only when the
// requested timeout state changes or approaches its refresh margin, matching
// session.refresh*Deadline. Returns true when the deadline has already expired.
func (bt *blockingTCPConn) applyTimeout(opt int, dl int64, cached, cachedDL, cachedRefresh *int64) (expired bool, err error) {
	if dl == 0 {
		if *cached != 0 {
			var zero unix.Timeval
			if serr := unix.SetsockoptTimeval(bt.fd, unix.SOL_SOCKET, opt, &zero); serr != nil {
				return false, serr
			}
			*cached = 0
			*cachedDL = 0
			*cachedRefresh = 0
		}
		return false, nil
	}
	now := time.Now().UnixNano()
	if dl == *cachedDL && *cached >= int64(200*time.Millisecond) && now < *cachedRefresh {
		return false, nil
	}
	rem := dl - now
	if rem <= 0 {
		return true, nil
	}
	if rem < 1000 {
		rem = 1000
	}
	tv := unix.NsecToTimeval(rem)
	if serr := unix.SetsockoptTimeval(bt.fd, unix.SOL_SOCKET, opt, &tv); serr != nil {
		return false, serr
	}
	*cached = rem
	*cachedDL = dl
	margin := min(rem/4, int64(time.Second))
	*cachedRefresh = dl - margin
	return false, nil
}

func (bt *blockingTCPConn) Read(b []byte) (int, error) {
	if bt.demoted.Load() {
		return bt.orig.Read(b)
	}
	if bt.closed.Load() {
		return 0, net.ErrClosed
	}
	dl := bt.readDeadlineNS.Load()
	expired, err := bt.applyTimeout(unix.SO_RCVTIMEO, dl, &bt.lastRcvTimeoutNS, &bt.lastRcvDL, &bt.lastRcvRefreshNS)
	if err != nil {
		if bt.closed.Load() {
			return 0, net.ErrClosed
		}
		return 0, err
	}
	if expired {
		return 0, blockingTimeoutErr{}
	}
	for {
		n, rerr := unix.Read(bt.fd, b)
		if rerr == nil {
			if n == 0 && len(b) > 0 {
				return 0, io.EOF
			}
			return n, nil
		}
		if rerr == unix.EINTR {
			if bt.closed.Load() {
				return 0, net.ErrClosed
			}
			if dl > 0 && time.Now().UnixNano() >= dl {
				return 0, blockingTimeoutErr{}
			}
			continue
		}
		if rerr == unix.EAGAIN || rerr == unix.EWOULDBLOCK {
			return 0, blockingTimeoutErr{}
		}
		if bt.closed.Load() {
			return 0, net.ErrClosed
		}
		return 0, rerr
	}
}

func (bt *blockingTCPConn) Write(b []byte) (int, error) {
	if bt.demoted.Load() {
		return bt.orig.Write(b)
	}
	if bt.closed.Load() {
		return 0, net.ErrClosed
	}
	dl := bt.writeDeadlineNS.Load()
	expired, err := bt.applyTimeout(unix.SO_SNDTIMEO, dl, &bt.lastSndTimeoutNS, &bt.lastSndDL, &bt.lastSndRefreshNS)
	if err != nil {
		if bt.closed.Load() {
			return 0, net.ErrClosed
		}
		return 0, err
	}
	if expired {
		return 0, blockingTimeoutErr{}
	}
	written := 0
	for written < len(b) {
		n, werr := unix.Write(bt.fd, b[written:])
		if n > 0 {
			written += n
		}
		if werr == nil {
			continue
		}
		if werr == unix.EINTR {
			if bt.closed.Load() {
				return written, net.ErrClosed
			}
			if dl > 0 && time.Now().UnixNano() >= dl {
				return written, blockingTimeoutErr{}
			}
			continue
		}
		if werr == unix.EAGAIN || werr == unix.EWOULDBLOCK {
			return written, blockingTimeoutErr{}
		}
		if bt.closed.Load() {
			return written, net.ErrClosed
		}
		return written, werr
	}
	return written, nil
}

// Shutdown wakes a goroutine blocked in unix.Read or unix.Write on bt.fd.
// Safe to call concurrently from Server.Close on any goroutine.
func (bt *blockingTCPConn) Shutdown() {
	bt.closed.Store(true)
	bt.closeMu.Lock()
	if !bt.fdClosed {
		_ = unix.Shutdown(bt.fd, unix.SHUT_RDWR)
	}
	bt.closeMu.Unlock()
}

// Demote restores O_NONBLOCK on the shared open file description, closes the
// duplicated FD, releases the blocking slot, and unpins the owning OS thread so
// subsequent I/O delegates seamlessly to bt.orig via Go's netpoller (for
// example before entering LISTEN/NOTIFY idle wait).
//
// Must be called from the owning session goroutine.
func (bt *blockingTCPConn) Demote() {
	if bt.demoted.Load() {
		return
	}
	bt.closeMu.Lock()
	if !bt.fdClosed {
		_ = unix.SetNonblock(bt.fd, true)
		_ = unix.Close(bt.fd)
		bt.fdClosed = true
	}
	bt.closeMu.Unlock()
	bt.demoted.Store(true)
	if dl := bt.readDeadlineNS.Load(); dl != 0 {
		_ = bt.orig.SetReadDeadline(time.Unix(0, dl))
	}
	if dl := bt.writeDeadlineNS.Load(); dl != 0 {
		_ = bt.orig.SetWriteDeadline(time.Unix(0, dl))
	}
	bt.releaseSlot()
	bt.unpin()
}

// Close closes the duplicated FD, releases the server slot, unpins the owning
// OS thread, and closes bt.orig. Safe to call after Demote or multiple times.
func (bt *blockingTCPConn) Close() error {
	bt.closed.Store(true)
	bt.closeMu.Lock()
	if !bt.fdClosed {
		_ = unix.SetNonblock(bt.fd, true)
		_ = unix.Close(bt.fd)
		bt.fdClosed = true
	}
	bt.closeMu.Unlock()
	bt.demoted.Store(true)
	bt.releaseSlot()
	bt.unpin()
	return bt.orig.Close()
}

func (bt *blockingTCPConn) LocalAddr() net.Addr  { return bt.orig.LocalAddr() }
func (bt *blockingTCPConn) RemoteAddr() net.Addr { return bt.orig.RemoteAddr() }

func (bt *blockingTCPConn) SetDeadline(t time.Time) error {
	ns := blockingDeadlineToNano(t)
	bt.readDeadlineNS.Store(ns)
	bt.writeDeadlineNS.Store(ns)
	if bt.demoted.Load() {
		return bt.orig.SetDeadline(t)
	}
	return nil
}

func (bt *blockingTCPConn) SetReadDeadline(t time.Time) error {
	bt.readDeadlineNS.Store(blockingDeadlineToNano(t))
	if bt.demoted.Load() {
		return bt.orig.SetReadDeadline(t)
	}
	return nil
}

func (bt *blockingTCPConn) SetWriteDeadline(t time.Time) error {
	bt.writeDeadlineNS.Store(blockingDeadlineToNano(t))
	if bt.demoted.Load() {
		return bt.orig.SetWriteDeadline(t)
	}
	return nil
}
