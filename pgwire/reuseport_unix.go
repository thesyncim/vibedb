//go:build unix

package pgwire

import (
	"context"
	"net"
	"syscall"

	"golang.org/x/sys/unix"
)

func isTCPNetwork(network string) bool {
	switch network {
	case "tcp", "tcp4", "tcp6":
		return true
	default:
		return false
	}
}

// ListenReusePort binds shards independent listeners on network and addr using
// SO_REUSEPORT and SO_REUSEADDR so the kernel distributes incoming TCP
// connections across per-core accept loops.
//
// When addr requests an ephemeral port (port 0), listener 0 is bound first and
// listeners 1..shards-1 reuse its resolved address. Non-TCP networks (such as
// unix domain sockets) bind a single listener.
func ListenReusePort(network, addr string, shards int) ([]net.Listener, error) {
	if shards <= 0 {
		shards = 1
	}
	if !isTCPNetwork(network) {
		ln, err := net.Listen(network, addr)
		if err != nil {
			return nil, err
		}
		return []net.Listener{ln}, nil
	}

	lc := net.ListenConfig{
		Control: func(_, _ string, c syscall.RawConn) error {
			var sockErr error
			if err := c.Control(func(fd uintptr) {
				if err := unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
					sockErr = err
					return
				}
				if err := unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_REUSEPORT, 1); err != nil {
					sockErr = err
				}
			}); err != nil {
				return err
			}
			return sockErr
		},
	}

	lns := make([]net.Listener, 0, shards)
	bindAddr := addr
	for i := range shards {
		ln, err := lc.Listen(context.Background(), network, bindAddr)
		if err != nil {
			for _, open := range lns {
				_ = open.Close()
			}
			return nil, err
		}
		if i == 0 {
			bindAddr = ln.Addr().String()
		}
		lns = append(lns, ln)
	}
	return lns, nil
}
