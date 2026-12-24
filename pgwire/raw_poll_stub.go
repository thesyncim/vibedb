//go:build !unix

package pgwire

import (
	"net"

	"github.com/thesyncim/vibedb/internal/netpoll"
)

func wrapAdaptivePollConn(conn net.Conn) net.Conn {
	return netpoll.WrapAdaptivePollConn(conn)
}
