//go:build !unix

package pgwire

import (
	"net"

	"github.com/thesyncim/vibekit/netpoll"
)

func wrapAdaptivePollConn(conn net.Conn) net.Conn {
	return netpoll.WrapAdaptivePollConn(conn)
}
