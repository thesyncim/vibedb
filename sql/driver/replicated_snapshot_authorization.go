//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/repldriver"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

type replSnapshotAuthHost struct {
	a *ReplicatedApply
}

func (h replSnapshotAuthHost) RLock()                  { h.a.database.mu.RLock() }
func (h replSnapshotAuthHost) RUnlock()                { h.a.database.mu.RUnlock() }
func (h replSnapshotAuthHost) CheckReadyLocked() error { return h.a.checkLocked() }
func (h replSnapshotAuthHost) CheckActivationBaseLocked() error {
	return h.a.checkActivationBaseLocked()
}
func (h replSnapshotAuthHost) Machine() repldriver.SnapshotAuthorizationMachine {
	return h.a.machine
}

// SnapshotAuthorizationFence reads one coherent durable source generation
// without checkpointing or pinning the source's data and system tables.
func (a *ReplicatedApply) SnapshotAuthorizationFence() (replicatedstate.SnapshotFence, error) {
	if a == nil || a.database == nil {
		return replicatedstate.SnapshotFence{}, ErrReplicatedApplyClosed
	}
	return repldriver.SnapshotAuthorizationFence(replSnapshotAuthHost{a: a})
}

// PublishedWithSnapshotAuthorizationFence returns the publication and its
// durable authorization fence under one apply read lock.
func (a *ReplicatedApply) PublishedWithSnapshotAuthorizationFence() (
	raftmodel.Publication, replicatedstate.SnapshotFence, error,
) {
	if a == nil || a.database == nil {
		return raftmodel.Publication{}, replicatedstate.SnapshotFence{}, ErrReplicatedApplyClosed
	}
	return repldriver.PublishedWithSnapshotAuthorizationFence(replSnapshotAuthHost{a: a})
}

// PublishedLogicalEpochs returns the applied command epochs without taking a
// state snapshot. A closed apply reports ok false.
func (a *ReplicatedApply) PublishedLogicalEpochs() (policy, protection, ownership, schema, routing, generation uint64, ok bool) {
	if a == nil || a.database == nil {
		return 0, 0, 0, 0, 0, 0, false
	}
	return repldriver.PublishedLogicalEpochs(replSnapshotAuthHost{a: a})
}
