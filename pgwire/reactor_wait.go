//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"errors"
	"os"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// reactorWaiter reads and writes a reactor connection's socket for a worker,
// and parks the worker in the Go scheduler while the socket is not ready. A
// worker that blocked in poll instead would keep a processor from running other
// workers until the runtime took it back, so that some connections left most
// processors idle.
//
// It holds a duplicate of the descriptor, which the runtime can watch and let
// go of apart from the reactor. Only the worker that owns the connection uses
// it.
type reactorWaiter struct {
	file *os.File
	raw  syscall.RawConn
	fd   int

	readUntil, writeUntil time.Time // the deadlines the runtime has

	buf         []byte
	n           int
	err         error
	read, write func(fd uintptr) bool
}

func newReactorWaiter(fd int) (*reactorWaiter, error) {
	dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	w := &reactorWaiter{file: os.NewFile(uintptr(dup), "pgwire"), fd: dup}
	// Fails unless the runtime can watch the descriptor.
	if err := w.file.SetDeadline(time.Time{}); err != nil {
		_ = w.file.Close()
		return nil, err
	}
	if w.raw, err = w.file.SyscallConn(); err != nil {
		_ = w.file.Close()
		return nil, err
	}
	w.read = func(uintptr) bool {
		w.n, w.err = ignoringInterrupts(unix.Read, w.fd, w.buf)
		return w.err != unix.EAGAIN
	}
	w.write = func(uintptr) bool {
		w.n, w.err = ignoringInterrupts(unix.Write, w.fd, w.buf)
		return w.err != unix.EAGAIN
	}
	return w, nil
}

func ignoringInterrupts(call func(int, []byte) (int, error), fd int, b []byte) (int, error) {
	for {
		if n, err := call(fd, b); err != unix.EINTR {
			return max(n, 0), err
		}
	}
}

func (w *reactorWaiter) close() { _ = w.file.Close() }

// Read reads what the socket has, waiting for it no longer than until. It
// returns os.ErrDeadlineExceeded then, and 0 without an error at the end.
func (w *reactorWaiter) Read(b []byte, until time.Time) (int, error) {
	if !until.Equal(w.readUntil) {
		if err := w.file.SetReadDeadline(until); err != nil {
			return 0, err
		}
		w.readUntil = until
	}
	return w.do(w.raw.Read, w.read, b)
}

// Write writes some of b, waiting for the socket no longer than until.
func (w *reactorWaiter) Write(b []byte, until time.Time) (int, error) {
	if !until.Equal(w.writeUntil) {
		if err := w.file.SetWriteDeadline(until); err != nil {
			return 0, err
		}
		w.writeUntil = until
	}
	return w.do(w.raw.Write, w.write, b)
}

func (w *reactorWaiter) do(wait func(func(uintptr) bool) error, try func(uintptr) bool, b []byte) (int, error) {
	w.buf, w.n, w.err = b, 0, nil
	err := wait(try)
	w.buf = nil
	if err != nil {
		if errors.Is(err, os.ErrDeadlineExceeded) {
			err = os.ErrDeadlineExceeded
		}
		return 0, err
	}
	return w.n, w.err
}

// waiter returns the connection's waiter, for its worker.
func (rc *reactorConn) waiter() (*reactorWaiter, error) {
	if rc.wait == nil {
		w, err := newReactorWaiter(rc.fd)
		if err != nil {
			return nil, err
		}
		rc.wait = w
	}
	return rc.wait, nil
}

// endWait lets go of the waiter before the connection leaves its worker.
func (rc *reactorConn) endWait() {
	if rc.wait != nil {
		rc.wait.close()
		rc.wait = nil
	}
}
