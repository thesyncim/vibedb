package query

import (
	"sync/atomic"

	"github.com/thesyncim/vibekit/qutil"
)

// ErrCanceled reports that an execution observed its [CancelFlag].
var ErrCanceled = qutil.ErrCanceled

// cancellationCheckMask is the cooperative checkpoint cadence (every 256 rows).
const cancellationCheckMask = 255

// CancelFlag wraps qutil.CancelFlag while keeping nil-receiver safety and
// package-internal err/checkpoint helpers with zero extra size or allocation.
type CancelFlag struct {
	qutil.CancelFlag
}

func (f *CancelFlag) BindShed(shed *atomic.Bool) {
	if f == nil {
		return
	}
	f.CancelFlag.BindShed(shed)
}

func (f *CancelFlag) BindDone(done <-chan struct{}) {
	if f == nil {
		return
	}
	f.CancelFlag.BindDone(done)
}

func (f *CancelFlag) ObservesDone(done <-chan struct{}) bool {
	if f == nil {
		return false
	}
	return f.CancelFlag.ObservesDone(done)
}

func (f *CancelFlag) Cancel() {
	if f == nil {
		return
	}
	f.CancelFlag.Cancel()
}

func (f *CancelFlag) Canceled() bool {
	if f == nil {
		return false
	}
	return f.CancelFlag.Canceled()
}

func (f *CancelFlag) Take() bool {
	if f == nil {
		return false
	}
	return f.CancelFlag.Take()
}

func (f *CancelFlag) Reset() {
	if f == nil {
		return
	}
	f.CancelFlag.Reset()
}

func (f *CancelFlag) Err() error { return f.err() }

func (f *CancelFlag) Checkpoint(at int) error { return f.checkpoint(at) }

func (f *CancelFlag) err() error {
	if f == nil {
		return nil
	}
	return f.CancelFlag.Err()
}

func (f *CancelFlag) checkpoint(at int) error {
	if f == nil {
		return nil
	}
	return f.CancelFlag.Checkpoint(at)
}
