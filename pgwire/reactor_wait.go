//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"net"

	"github.com/thesyncim/vibekit/reactor"
	"golang.org/x/sys/unix"
)

func ignoringInterrupts(call func(int, []byte) (int, error), fd int, b []byte) (int, error) {
	for {
		if n, err := call(fd, b); err != unix.EINTR {
			return max(n, 0), err
		}
	}
}

// The disarmed socket's current worker is the sole waiter user. On first
// use, transfer close responsibility under closeMu so concurrent Shutdown
// cannot touch a recycled fd if adoption fails. A rearmed socket keeps its
// waiter dormant until the next worker takes over.
func (rc *reactorConn) waiter() (*reactor.Waiter, error) {
	if rc.wait != nil {
		return rc.wait, nil
	}
	rc.closeMu.Lock()
	defer rc.closeMu.Unlock()
	if rc.fdClosed || rc.closed.Load() {
		return nil, net.ErrClosed
	}
	w, err := reactor.AdoptWaiter(rc.fd)
	if err != nil {
		rc.fdClosed = true
		rc.closed.Store(true)
		return nil, err
	}
	rc.wait = w
	return w, nil
}
