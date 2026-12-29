package repldriver

import (
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// SnapshotAuthorizationFence reads one coherent durable source generation
// without checkpointing or pinning the source's data and system tables.
func SnapshotAuthorizationFence(host SnapshotAuthorizationHost) (replicatedstate.SnapshotFence, error) {
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckReadyLocked(); err != nil {
		return replicatedstate.SnapshotFence{}, err
	}
	if err := host.CheckActivationBaseLocked(); err != nil {
		return replicatedstate.SnapshotFence{}, err
	}
	return host.Machine().SnapshotAuthorizationFence()
}

// PublishedWithSnapshotAuthorizationFence returns the publication and its
// durable authorization fence under one read lock.
func PublishedWithSnapshotAuthorizationFence(
	host SnapshotAuthorizationHost,
) (raftmodel.Publication, replicatedstate.SnapshotFence, error) {
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckReadyLocked(); err != nil {
		return raftmodel.Publication{}, replicatedstate.SnapshotFence{}, err
	}
	if err := host.CheckActivationBaseLocked(); err != nil {
		return raftmodel.Publication{}, replicatedstate.SnapshotFence{}, err
	}
	machine := host.Machine()
	fence, err := machine.SnapshotAuthorizationFence()
	if err != nil {
		return raftmodel.Publication{}, replicatedstate.SnapshotFence{}, err
	}
	return machine.Published(), fence, nil
}

// PublishedLogicalEpochs returns the applied command epochs without taking a
// state snapshot.
func PublishedLogicalEpochs(host SnapshotAuthorizationHost) (policy, protection, ownership, schema, routing, generation uint64, ok bool) {
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckReadyLocked(); err != nil {
		return 0, 0, 0, 0, 0, 0, false
	}
	return host.Machine().PublishedLogicalEpochs()
}
