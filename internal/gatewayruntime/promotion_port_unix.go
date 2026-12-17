//go:build unix

package gatewayruntime

import (
	"fmt"
	"net"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// A bound TCP socket owns its port but the kernel rejects every SYN until
// listen(2). Listening early and delaying Accept would admit a backlog of
// stale client requests. Never close and rebind across the ownership fence.
type promotionPort struct{ socket *os.File }

func reservePromotionPort(address string) (*promotionPort, error) {
	addr, err := net.ResolveTCPAddr("tcp", address)
	if err != nil {
		return nil, err
	}
	family := unix.AF_INET
	var sa unix.Sockaddr
	if ip := addr.IP.To4(); ip != nil || len(addr.IP) == 0 {
		a := &unix.SockaddrInet4{Port: addr.Port}
		copy(a.Addr[:], ip)
		sa = a
	} else {
		family = unix.AF_INET6
		a := &unix.SockaddrInet6{Port: addr.Port}
		copy(a.Addr[:], addr.IP.To16())
		if addr.Zone != "" {
			iface, e := net.InterfaceByName(addr.Zone)
			if e != nil {
				return nil, e
			}
			a.ZoneId = uint32(iface.Index)
		}
		sa = a
	}
	syscall.ForkLock.RLock()
	fd, err := unix.Socket(family, unix.SOCK_STREAM, unix.IPPROTO_TCP)
	if err == nil {
		unix.CloseOnExec(fd)
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		return nil, err
	}
	if err = unix.Bind(fd, sa); err != nil {
		unix.Close(fd)
		return nil, fmt.Errorf("reserve promotion address %q: %w", address, err)
	}
	return &promotionPort{socket: os.NewFile(uintptr(fd), address)}, nil
}

func (p *promotionPort) listen() (net.Listener, error) {
	if err := unix.Listen(int(p.socket.Fd()), unix.SOMAXCONN); err != nil {
		return nil, err
	}
	// Match net.Listen for active sessions so a restart can reuse the
	// port while old connections are in TIME_WAIT. Setting this before
	// listen would allow a second reuse-enabled binder during preflight.
	if err := unix.SetsockoptInt(int(p.socket.Fd()), unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
		return nil, err
	}
	return net.FileListener(p.socket)
}

func (p *promotionPort) close() error { return p.socket.Close() }
