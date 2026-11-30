package main

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
)

// rf3SplitChildDonors is the donor-service capability a hosted group
// receives before its execution authority becomes visible.
type rf3SplitChildDonors interface {
	Register(raftmember.GroupKey) error
	Unregister(raftmember.RuntimeIdentity) error
}

// rf3SplitChildRegistrar gives a split child adopted at runtime the same
// hosted-group services a restart gives it: the schema generation built from
// the same durable inventory entry, then donor services, then execution. Any
// failure withdraws what was published in reverse order; the caller then
// closes the runtime, so no published state may retain its apply handle.
type rf3SplitChildRegistrar struct {
	node      splitcontroller.ExecutionGroupRegistrar
	inventory *rf3AdoptedGroupInventory
	schemas   *rf3SchemaActivator
	donors    rf3SplitChildDonors
	local     rafttransport.NodeID
}

func newRF3SplitChildRegistrar(node splitcontroller.ExecutionGroupRegistrar, inventory *rf3AdoptedGroupInventory,
	schemas *rf3SchemaActivator, donors rf3SplitChildDonors, local rafttransport.NodeID,
) (*rf3SplitChildRegistrar, error) {
	if node == nil || inventory == nil || schemas == nil || donors == nil || local == (rafttransport.NodeID{}) {
		return nil, errRF3Serving
	}
	return &rf3SplitChildRegistrar{node: node, inventory: inventory, schemas: schemas, donors: donors, local: local}, nil
}

func (registrar *rf3SplitChildRegistrar) RegisterExecutionGroup(roster []rafttransport.Member, group raftservice.ExecutionGroup) error {
	if registrar == nil || registrar.node == nil {
		return raftservice.ErrInvalidOwner
	}
	state, adopted, err := registrar.inventory.adoptedChildGeneration(registrar.local, group)
	if err != nil {
		return err
	}
	if !adopted {
		return registrar.node.RegisterExecutionGroup(roster, group)
	}
	if err := registrar.schemas.publishHosted(state); err != nil {
		return err
	}
	if err := registrar.donors.Register(state.identity.Group); err != nil {
		return errors.Join(err, registrar.schemas.withdrawHosted(state))
	}
	if err := registrar.node.RegisterExecutionGroup(roster, group); err != nil {
		return errors.Join(err, registrar.donors.Unregister(state.identity), registrar.schemas.withdrawHosted(state))
	}
	return nil
}

// adoptedChildGeneration returns the hosted generation restart recovery would
// build for the runtime CheckpointChildAdoption recorded for group. A group
// with no checkpointed runtime is not a split child adopted by this process.
func (inventory *rf3AdoptedGroupInventory) adoptedChildGeneration(local rafttransport.NodeID,
	group raftservice.ExecutionGroup,
) (*rf3SchemaGeneration, bool, error) {
	if inventory == nil {
		return nil, false, nil
	}
	inventory.mu.Lock()
	runtime, found := inventory.runtimes[group.Identity.Group]
	if !found {
		inventory.mu.Unlock()
		return nil, false, nil
	}
	if inventory.root == nil || inventory.failed {
		inventory.mu.Unlock()
		return nil, true, errRF3Serving
	}
	// The registered sources must be the checkpointed apply handle itself.
	if runtime.identity != group.Identity || runtime.apply == nil || runtime.log == nil ||
		group.Read == nil || group.Recovery == nil || group.Read != raftservice.ReadSource(runtime.apply) ||
		group.Recovery != raftservice.TransactionRecoverySource(runtime.apply) {
		inventory.mu.Unlock()
		return nil, true, errRF3Serving
	}
	live := false
	for _, entry := range inventory.entries {
		if entry == runtime.entry {
			live = true
			break
		}
	}
	if !live {
		inventory.mu.Unlock()
		return nil, true, errRF3Serving
	}
	recovery, err := inventory.recoveryGroup(runtime.entry, local)
	manifest := inventory.manifest
	inventory.mu.Unlock()
	if err != nil {
		return nil, true, err
	}
	if recovery.bundle.Route.Group != runtime.identity.Group || !rf3RouteMatchesBinding(recovery.bundle.Route, recovery.base.Binding) {
		return nil, true, errRF3Serving
	}
	single, err := rf3HostedGroupManifest(manifest, recovery.bundle, recovery.base, recovery.apply)
	if err != nil {
		return nil, true, err
	}
	state, err := newRF3HostedGroupGeneration(single, runtime.identity, runtime.log, recovery.base, recovery.apply, runtime.apply)
	return state, true, err
}
