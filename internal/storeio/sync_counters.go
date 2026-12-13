package storeio

import "sync/atomic"

// SyncCounters counts the durable synchronization operations one Store's
// Device and recovery journal issue, by role. Every add sits on a path that
// already makes the synchronization system call (or submits the io_uring
// operation), immediately before it, so a counter costs one uncontended atomic
// add per sync and nothing on paths that do not sync. A nil *SyncCounters
// disables counting.
//
// The primitive behind each role depends on the platform and on the selected
// checkpoint strength:
//
//   - DataBarriers: the data-phase fence before a copy-on-write root write.
//     Darwin power-safe issues F_BARRIERFSYNC (F_FULLFSYNC when the filesystem
//     rejects it); Linux issues fsync; filesystem strength issues fsync on
//     Darwin and fdatasync on Linux. io_uring counts the fsync operation or,
//     on the vectored path, the one RWF_DSYNC data write that replaces it.
//   - RootSyncs: the final sync after the alternate root write. Darwin
//     power-safe issues F_FULLFSYNC; Linux fsync; filesystem strength fsync
//     or fdatasync. io_uring counts the fsync or the RWF_DSYNC root write.
//   - MaterializationBarriers / MaterializationRootSyncs: the phase fences
//     and the final fence of an in-place materialization commit, with the
//     same platform primitives as DataBarriers / RootSyncs.
//   - JournalSyncs: recovery-journal record fences (Sync).
//   - JournalHeaderSyncs: recovery-journal header fences issued by recycle
//     and capacity growth.
type SyncCounters struct {
	DataBarriers             atomic.Uint64
	RootSyncs                atomic.Uint64
	MaterializationBarriers  atomic.Uint64
	MaterializationRootSyncs atomic.Uint64
	JournalSyncs             atomic.Uint64
	JournalHeaderSyncs       atomic.Uint64
}

// SyncCounts is a detached snapshot of SyncCounters.
type SyncCounts struct {
	DataBarriers             uint64
	RootSyncs                uint64
	MaterializationBarriers  uint64
	MaterializationRootSyncs uint64
	JournalSyncs             uint64
	JournalHeaderSyncs       uint64
}

// Snapshot returns the current counts. A nil receiver reports zero.
func (s *SyncCounters) Snapshot() SyncCounts {
	if s == nil {
		return SyncCounts{}
	}
	return SyncCounts{
		DataBarriers:             s.DataBarriers.Load(),
		RootSyncs:                s.RootSyncs.Load(),
		MaterializationBarriers:  s.MaterializationBarriers.Load(),
		MaterializationRootSyncs: s.MaterializationRootSyncs.Load(),
		JournalSyncs:             s.JournalSyncs.Load(),
		JournalHeaderSyncs:       s.JournalHeaderSyncs.Load(),
	}
}

// countSync adds one to counter when counting is enabled.
func countSync(counter *atomic.Uint64) {
	if counter != nil {
		counter.Add(1)
	}
}

func (s *SyncCounters) dataBarriers() *atomic.Uint64 {
	if s == nil {
		return nil
	}
	return &s.DataBarriers
}

func (s *SyncCounters) rootSyncs() *atomic.Uint64 {
	if s == nil {
		return nil
	}
	return &s.RootSyncs
}

func (s *SyncCounters) materializationBarriers() *atomic.Uint64 {
	if s == nil {
		return nil
	}
	return &s.MaterializationBarriers
}

func (s *SyncCounters) materializationRootSyncs() *atomic.Uint64 {
	if s == nil {
		return nil
	}
	return &s.MaterializationRootSyncs
}

func (s *SyncCounters) journalSyncs() *atomic.Uint64 {
	if s == nil {
		return nil
	}
	return &s.JournalSyncs
}

func (s *SyncCounters) journalHeaderSyncs() *atomic.Uint64 {
	if s == nil {
		return nil
	}
	return &s.JournalHeaderSyncs
}
