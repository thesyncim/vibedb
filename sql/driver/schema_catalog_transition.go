//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/schemacat"
)

// ReplicatedSchemaTransitionAuthority is the three independently authenticated
// control-plane witnesses carried by the ordered Raft entry.
type ReplicatedSchemaTransitionAuthority = schemacat.TransitionAuthority

// AppendReplicatedSchemaTransition appends the canonical Raft command for one
// durably prepared target.
func (a *ReplicatedApply) AppendReplicatedSchemaTransition(
	dst []byte,
	proof ReplicatedSchemaTargetProof,
	authority ReplicatedSchemaTransitionAuthority,
) ([]byte, error) {
	return schemacat.AppendTransition(dst, proof, authority, schemaCatTransitionHost{a: a}, schemaCatActivationDeps())
}

// ObserveReplicatedSchemaTransition proves command is the exact durable final
// entry of this source generation without reopening relation snapshots.
func (a *ReplicatedApply) ObserveReplicatedSchemaTransition(
	command []byte,
) (uint64, bool, error) {
	if a == nil || a.database == nil {
		return 0, false, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return 0, false, err
	}
	return a.machine.ObserveSchemaTransition(command)
}

// ObserveReplicatedSchemaTransitionAlias proves an exact committed RF3 command
// against its replica-local catalog-CAS alias.
func (a *ReplicatedApply) ObserveReplicatedSchemaTransitionAlias(
	local, committed []byte,
) (uint64, bool, error) {
	if a == nil || a.database == nil {
		return 0, false, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return 0, false, err
	}
	return a.machine.ObserveSchemaTransitionAlias(local, committed)
}

// AppendReplicatedSchemaTransitionAlias builds this replica's canonical
// activation envelope for an already-applied RF3 transition.
func (a *ReplicatedApply) AppendReplicatedSchemaTransitionAlias(
	dst []byte,
	proof ReplicatedSchemaTargetProof,
	authority ReplicatedSchemaTransitionAuthority,
	committed []byte,
	expectedApplied uint64,
) ([]byte, error) {
	host := schemaCatTransitionHost{a: a}
	return schemacat.AppendTransitionAlias(
		dst, proof, authority, committed, expectedApplied,
		host, schemaCatActivationDeps(), host.VerifySourceCatalogMatchesLocked,
	)
}
