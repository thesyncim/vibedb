//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import "github.com/thesyncim/vibekit/reactor"

const (
	defaultReactorRingCap     = 4 << 10
	maxRetainedReactorRingCap = 8 << 10
)

type reactorRing = reactor.Ring
