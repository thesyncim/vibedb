//go:build !unix

// Package netpoll provides low-latency adaptive non-blocking socket polling
// wrappers for plain *net.TCPConn and *net.UnixConn connections.
package netpoll

import "net"

// WrapAdaptivePollConn returns conn unchanged on non-unix platforms.
func WrapAdaptivePollConn(conn net.Conn) net.Conn {
	return conn
}
