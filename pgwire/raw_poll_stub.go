//go:build !unix

package pgwire

import "net"

func wrapAdaptivePollConn(conn net.Conn) net.Conn {
	return conn
}
