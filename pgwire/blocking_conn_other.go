//go:build !unix

package pgwire

import (
	"net"
	"sync/atomic"
)

type blockingTCPConn struct {
	net.Conn
	orig net.Conn
}

func tryPromoteBlockingTCP(_ *atomic.Int32, _ net.Conn) (*blockingTCPConn, bool) {
	return nil, false
}

func (bt *blockingTCPConn) Shutdown() {}
func (bt *blockingTCPConn) Demote()   {}
func (bt *blockingTCPConn) Close() error {
	return nil
}
