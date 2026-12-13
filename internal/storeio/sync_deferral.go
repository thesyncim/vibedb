package storeio

import (
	"os"
	"sync/atomic"
)

// SyncDeferral suspends the durability barriers one Store's Device and
// recovery journal issue, for an explicitly crash-unsafe bulk load whose owner
// fences the whole file set afterwards.
//
// While deferred, a Device commit still writes its data pages before its
// alternate root and a journal still writes its records and headers in program
// order, but no fsync, F_BARRIERFSYNC, F_FULLFSYNC, or RWF_DSYNC barrier is
// issued: nothing is promised about which of those writes survive a crash. The
// owner must therefore make an interrupted load detectable by other means
// before deferring, and must clear the deferral and fence every file
// (ordinarily with a checkpoint followed by DataSync) before it reports the
// load complete. A nil *SyncDeferral never defers.
type SyncDeferral struct {
	deferred atomic.Bool
	skipped  atomic.Uint64
	fences   atomic.Uint64
}

// SetDeferred switches barrier deferral on or off. Switching it off restores
// barriers for later commits only; it does not fence bytes written while it
// was on.
func (d *SyncDeferral) SetDeferred(on bool) {
	if d != nil {
		d.deferred.Store(on)
	}
}

// Deferred reports whether barriers are currently suspended.
func (d *SyncDeferral) Deferred() bool {
	return d != nil && d.deferred.Load()
}

// Skipped reports how many barriers were suspended since construction.
func (d *SyncDeferral) Skipped() uint64 {
	if d == nil {
		return 0
	}
	return d.skipped.Load()
}

// skip reports whether the caller must omit its barrier, counting the
// omission.
func (d *SyncDeferral) skip() bool {
	if !d.Deferred() {
		return false
	}
	d.skipped.Add(1)
	return true
}

// Fences reports how many owner fences Fence has issued.
func (d *SyncDeferral) Fences() uint64 {
	if d == nil {
		return 0
	}
	return d.fences.Load()
}

// Fence issues the platform's power-safe data barrier on file (F_FULLFSYNC on
// Darwin, fsync elsewhere) and counts it. It is the fence a SyncDeferral owner
// uses to make a deferred load durable.
func (d *SyncDeferral) Fence(file *os.File) error {
	if d != nil {
		d.fences.Add(1)
	}
	return dataSync(file)
}

// DataSync issues the platform's power-safe data barrier on file: F_FULLFSYNC
// on Darwin and fsync elsewhere.
func DataSync(file *os.File) error {
	return dataSync(file)
}
