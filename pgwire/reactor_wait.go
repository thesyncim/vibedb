//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"time"

	"github.com/thesyncim/vibekit/reactor"
	"golang.org/x/sys/unix"
)

type reactorWaiter struct {
	*reactor.Waiter
	readUntil time.Time
}

func newReactorWaiter(fd int) (*reactorWaiter, error) {
	w, err := reactor.NewWaiter(fd)
	if err != nil {
		return nil, err
	}
	return &reactorWaiter{Waiter: w}, nil
}

func ignoringInterrupts(call func(int, []byte) (int, error), fd int, b []byte) (int, error) {
	for {
		if n, err := call(fd, b); err != unix.EINTR {
			return max(n, 0), err
		}
	}
}

func (w *reactorWaiter) Read(b []byte, until time.Time) (int, error) {
	n, err := w.Waiter.Read(b, until)
	if err == nil || !until.Equal(w.readUntil) {
		w.readUntil = until
	}
	return n, err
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
		_ = rc.wait.Close()
		rc.wait = nil
	}
}
