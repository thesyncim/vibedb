//go:build !darwin && !freebsd && !netbsd && !openbsd && !linux

package pgwire

import "net"

type reactorPool struct{}

type reactorConn struct {
	net.Conn
}

func defaultReactorShards() int { return 0 }

func newReactorPool(_ int, _, _ bool) *reactorPool { return nil }

func (p *reactorPool) shardCount() int { return 0 }

func (p *reactorPool) close() {}

func (p *reactorPool) handOff(_ *session, _ net.Conn) bool { return false }

func (p *reactorPool) handOffToShard(_ *session, _ net.Conn, _ int) bool { return false }

func (rc *reactorConn) Shutdown() {}
