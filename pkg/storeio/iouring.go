// Package storeio provides the bounded page-I/O and automatic commit substrate
// used by Store persistence, backed by github.com/thesyncim/vibekit/iouring.
package storeio

import "github.com/thesyncim/vibekit/iouring"

var (
	// ErrUnavailable reports that io_uring is absent, disabled, blocked by the
	// process sandbox, or unavailable on this platform.
	ErrUnavailable = iouring.ErrUnavailable
	// ErrUnsupported reports a ring that cannot execute the fixed-buffer file
	// operations required by the Store page engine.
	ErrUnsupported = iouring.ErrUnsupported
	// ErrQueueFull reports that every submission slot is owned by the kernel or
	// waiting for its completion to be consumed.
	ErrQueueFull = iouring.ErrQueueFull
	// ErrBufferBusy reports an attempt to submit a registered staging buffer
	// that is already owned by an in-flight request.
	ErrBufferBusy = iouring.ErrBufferBusy
	// ErrOverflow reports a kernel submission drop, completion overflow, or a
	// completion token that does not name an outstanding request.
	ErrOverflow = iouring.ErrOverflow
	// ErrClosed reports use after a Store I/O owner begins closing.
	ErrClosed = iouring.ErrClosed
)

const (
	// CQEFlagMore matches Linux IORING_CQE_F_MORE.
	CQEFlagMore = iouring.CQEFlagMore

	// Linux poll(2) event bits accepted by PreparePollAdd and reported in poll
	// completion results.
	PollIn  = iouring.PollIn
	PollOut = iouring.PollOut
	PollErr = iouring.PollErr
	PollHup = iouring.PollHup

	// MsgRingWakeUserData is the dedicated sentinel CQE UserData accepted as
	// an unsolicited IORING_OP_MSG_RING wakeup on any Ring without tripping
	// ErrOverflow.
	MsgRingWakeUserData = iouring.MsgRingWakeUserData
)

// Ring is a bounded single-owner Linux io_uring submission/completion ring.
type Ring = iouring.Ring

// Config fixes the bounded memory owned by a Ring.
type Config = iouring.Config

// Features records the setup features actually accepted by the kernel.
type Features = iouring.Features

// Completion is one consumed completion queue entry.
type Completion = iouring.Completion

func withStoreArenaHooks(cfg Config) Config {
	if cfg.AllocArena == nil && cfg.ReleaseArena == nil {
		cfg.AllocArena = allocateArena
		cfg.ReleaseArena = releaseArena
	}
	return cfg
}

// Open constructs and maps a ring, then probes the exact operations needed by
// the Store page engine, wiring storeio's off-heap arena allocator by default.
func Open(config Config) (*Ring, error) {
	return iouring.Open(withStoreArenaHooks(config))
}

// OpenReactorRing constructs a ring for poll, timeout, and cross-ring msg_ring
// reactor use, wiring storeio's off-heap arena allocator by default.
func OpenReactorRing(cfg Config) (*Ring, error) {
	return iouring.OpenReactorRing(withStoreArenaHooks(cfg))
}
