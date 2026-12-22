package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/raftmodel"
)

// ErrTransitionRefused reports that an ownership or schema transition reached
// the log but its replicated preconditions no longer held when it applied.
// The binding is unchanged on every replica. The proposer re-observes the
// group and retries with a transition built from the current state.
var ErrTransitionRefused = errors.New("replicatedstate: transition refused at apply")

// TransitionRefusalReason names the replicated precondition that no longer
// held when a transition applied.
type TransitionRefusalReason uint8

const (
	TransitionRefusedNone TransitionRefusalReason = iota
	// TransitionRefusedActiveTransactions: a transaction stage or coordinator
	// begin committed ahead of an ownership or schema transition, and its
	// control is not yet released or retired.
	TransitionRefusedActiveTransactions
	// TransitionRefusedCoordinates: the mutable serving coordinates (policy,
	// protection, ownership, schema generation, routing, owned range) moved
	// ahead of the transition, including an earlier copy of the same bytes.
	TransitionRefusedCoordinates
	// TransitionRefusedReplicaSet: a configuration entry moved the replica-set
	// version or the voter membership ahead of the transition.
	TransitionRefusedReplicaSet
	// TransitionRefusedCaptureAuthority: the committed split-capture
	// activation that would authorize a coordinate jump was retired or
	// replaced ahead of the transition.
	TransitionRefusedCaptureAuthority
	// TransitionRefusedContent: an entry after the image a schema transition
	// was prepared from could have changed a row or the schema.
	TransitionRefusedContent
	// TransitionRefusedManifest: a metadata-only manifest step was prepared
	// against a manifest that has since moved, or declares a result this
	// replica does not derive (an index that already exists or is absent).
	TransitionRefusedManifest
	// TransitionRefusedActiveSplit: a manifest step reached a group whose
	// split capture activation is committed and not yet retired.
	TransitionRefusedActiveSplit
	maxTransitionRefusalReason = TransitionRefusedActiveSplit
)

// TransitionRefusal is the durable record of the most recent refused
// transition: the apply index that refused it, why, and the SHA-256 of the
// exact command bytes, so a proposer that retained its bytes can settle its
// own proposal without replaying the log.
type TransitionRefusal struct {
	Applied uint64
	Reason  TransitionRefusalReason
	Digest  [32]byte
}

// TransitionCommandDigest is the identity a refusal records for command.
func TransitionCommandDigest(command []byte) [32]byte {
	return sha256.Sum256(command)
}

// RefusedAfter reports whether the refusal names command and was applied
// after index. A proposer passes the applied index it observed before
// proposing: its own copy can only apply above that index.
func (r TransitionRefusal) RefusedAfter(command []byte, index uint64) bool {
	return r.Applied > index && r.Digest == TransitionCommandDigest(command)
}

// LastTransitionRefusal returns the durable record of the most recent refused
// transition.
func (m *Machine) LastTransitionRefusal() TransitionRefusal {
	if m == nil {
		return TransitionRefusal{}
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state.TransitionRefusal
}

func refusal(reason TransitionRefusalReason, format string, args ...any) (TransitionRefusalReason, error) {
	return reason, fmt.Errorf("%w: "+format, append([]any{ErrOwnershipTransition}, args...)...)
}

// ownershipTransitionOutcome classifies one ownership transition against the
// current replicated state. A non-nil error with TransitionRefusedNone is
// divergence: the envelope's immutable identity was proved by admission on the
// same group and cannot change before apply. A non-zero reason is a
// deterministic, retryable refusal: every input is durable replicated state
// that an entry committed between admission and apply may legitimately move.
func (m *Machine) ownershipTransitionOutcome(
	transition OwnershipTransitionView,
) (Binding, TransitionRefusalReason, error) {
	current := m.binding
	if transition.ClusterID != current.ClusterID ||
		transition.ClusterIncarnation != current.ClusterIncarnation ||
		transition.TopologyRecoveryEpoch != current.TopologyRecoveryEpoch ||
		!bytes.Equal(transition.Distribution, []byte(current.Distribution)) ||
		!bytes.Equal(transition.Shard, []byte(current.Shard)) ||
		transition.AllocationGeneration != current.AllocationGeneration ||
		transition.ShardIncarnation != current.ShardIncarnation ||
		transition.GroupID != current.GroupID {
		return Binding{}, TransitionRefusedNone, fmt.Errorf("%w: source identity", ErrOwnershipTransition)
	}
	if transition.ActivePolicyGeneration != current.ActivePolicyGeneration ||
		transition.ProtectionEpoch != current.ProtectionEpoch ||
		transition.OwnershipEpoch != current.OwnershipEpoch ||
		transition.SchemaGeneration != current.SchemaGeneration ||
		transition.RoutingVersion != current.RoutingVersion ||
		transition.RouteGeneration != current.RouteGeneration ||
		transition.FromOwnedRange != current.OwnedRange {
		reason, err := refusal(TransitionRefusedCoordinates, "source coordinates")
		return Binding{}, reason, err
	}
	if transition.ExpectedReplicaSetVersion != m.state.ReplicaSetVersion ||
		len(m.state.ConfState.GetVotersOutgoing()) != 0 ||
		len(m.state.ConfState.GetLearnersNext()) != 0 || m.state.ConfState.GetAutoLeave() ||
		!memberInSorted(m.state.ConfState.GetVoters(), transition.SourceMember) ||
		!memberInSorted(m.state.ConfState.GetVoters(), transition.TargetMember) {
		reason, err := refusal(TransitionRefusedReplicaSet, "voter membership")
		return Binding{}, reason, err
	}
	if m.state.ActiveTransactionCount != 0 {
		reason, err := refusal(TransitionRefusedActiveTransactions,
			"%d active transaction(s)", m.state.ActiveTransactionCount)
		return Binding{}, reason, err
	}
	if transition.ToRoutingVersion != current.RoutingVersion+1 ||
		transition.ToRouteGeneration != current.RouteGeneration+1 {
		// Catalog generations can advance without applying an ownership entry
		// to this shard. A jump is legal only for the exact target of its
		// committed capture recipe, never from monotonicity alone.
		activation := m.splitCaptureActivation
		if activation == nil || activation.Command.BindingDigest != SplitCaptureBindingDigest(current) {
			// The activation row is replicated state; a retire or a newer
			// activation committed ahead of this entry removes the authority.
			reason, err := refusal(TransitionRefusedCaptureAuthority,
				"coordinate jump lacks split-capture authority")
			return Binding{}, reason, err
		}
		authorizer, ok := m.capture.(interface {
			PartitionerDigest() [32]byte
			AuthorizesOwnershipTransition(OwnershipTransitionView) bool
		})
		if !ok || authorizer.PartitionerDigest() != activation.Command.PartitionerDigest {
			// The attached capture is derived from the same committed
			// activation on every replica; disagreeing with it is divergence.
			return Binding{}, TransitionRefusedNone, fmt.Errorf(
				"%w: attached capture disagrees with its committed activation", ErrOwnershipTransition,
			)
		}
		if !authorizer.AuthorizesOwnershipTransition(transition) {
			reason, err := refusal(TransitionRefusedCaptureAuthority,
				"coordinate jump is not the committed capture target")
			return Binding{}, reason, err
		}
	}
	current.OwnershipEpoch = transition.ToOwnershipEpoch
	current.RoutingVersion = transition.ToRoutingVersion
	current.RouteGeneration = transition.ToRouteGeneration
	current.OwnedRange = transition.ToOwnedRange
	return current, TransitionRefusedNone, nil
}

// ownershipTransitionBinding is the admission form of the same rule: any
// failing precondition refuses the proposal before it reaches the log.
func (m *Machine) ownershipTransitionBinding(transition OwnershipTransitionView) (Binding, error) {
	binding, _, err := m.ownershipTransitionOutcome(transition)
	return binding, err
}

// schemaTransitionOutcome classifies one schema transition the same way.
// The relation manifest and apply contract are fixed for this Machine
// instance: only an applied schema transition changes them, and that latches
// the instance until the exact target is activated. A mismatch is divergence.
// Every refusal is decided from the log, never from what a row holds.
func (m *Machine) schemaTransitionOutcome(transition SchemaTransitionView) (TransitionRefusalReason, error) {
	from, current := transition.From, m.binding
	if from.ClusterID != current.ClusterID || from.ClusterIncarnation != current.ClusterIncarnation ||
		from.TopologyRecoveryEpoch != current.TopologyRecoveryEpoch ||
		from.Distribution != current.Distribution || from.Shard != current.Shard ||
		from.AllocationGeneration != current.AllocationGeneration ||
		from.ShardIncarnation != current.ShardIncarnation || from.GroupID != current.GroupID {
		return TransitionRefusedNone, fmt.Errorf("%w: source identity", ErrSchemaTransition)
	}
	if from != current {
		return TransitionRefusedCoordinates, fmt.Errorf("%w: source coordinates", ErrSchemaTransition)
	}
	if transition.ExpectedReplicaSetVersion != m.state.ReplicaSetVersion {
		return TransitionRefusedReplicaSet, fmt.Errorf("%w: replica set version", ErrSchemaTransition)
	}
	if transition.FromManifest != m.manifestDigest || transition.FromApplyContract != m.applyContract {
		return TransitionRefusedNone, fmt.Errorf("%w: source manifest or apply contract", ErrSchemaTransition)
	}
	if m.state.ContentApplied > transition.SourceApplied || transition.SourceApplied > m.state.Applied {
		return TransitionRefusedContent, fmt.Errorf("%w: prepared at %d, content changed at %d, applied %d",
			ErrSchemaTransition, transition.SourceApplied, m.state.ContentApplied, m.state.Applied)
	}
	// The source still is the prepared image, so every replica that agrees
	// with the log derives the placement it was prepared against. Refusing
	// here would leave this replica alone on the old schema.
	if transition.FromPlacementDigest != m.state.RelationPlacementDigest {
		return TransitionRefusedNone, fmt.Errorf("%w: schema change prepared at entry %d: %w",
			ErrSchemaTransition, transition.SourceApplied, ErrReplicaDiverged)
	}
	// Every active transaction control still has waves to apply here, sealed
	// with the source coordinates: a prepared participant's release, or a
	// coordinator's decision, abort or retirement. After a schema transition
	// each of them would be refused as a stale fence and the control would
	// never end, so the schema never changes under one, the same rule an
	// ownership step follows. The route-gate drain a schema change takes
	// already waits for them; a refusal here means a control became active
	// after the drain was observed active.
	if active := m.state.ActiveTransactionCount; active != 0 {
		return TransitionRefusedActiveTransactions, fmt.Errorf(
			"%w: %d active transaction(s)", ErrSchemaTransition, active)
	}
	return TransitionRefusedNone, nil
}

// refuseTransitionLocked durably records a refused transition at meta. The
// binding, data, sessions and transactions are unchanged; only the applied
// index, the entry identity and the refusal record advance.
//
// A schema change refused under an active transaction also moves
// State.ContentApplied: that reason ends with the transaction, and every copy
// was prepared before this entry, so no member's copy can apply later.
func (m *Machine) refuseTransitionLocked(
	meta raftmodel.ApplyMeta,
	digest [32]byte,
	data []byte,
	reason TransitionRefusalReason,
) (raftmodel.Publication, error) {
	next := m.nextState(meta, RecordTransitionRefused, digest)
	next.TransitionRefusal = TransitionRefusal{
		Applied: meta.Index, Reason: reason, Digest: TransitionCommandDigest(data),
	}
	if reason == TransitionRefusedActiveTransactions && IsSchemaTransition(data) {
		next.ContentApplied = meta.Index
	}
	if err := m.persistTransition(next, nil, commandPlan{}); err != nil {
		return raftmodel.Publication{}, m.fail(err)
	}
	return clonePublication(m.publication), nil
}
