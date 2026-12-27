package gateway

import (
	"bytes"
	"context"
	"errors"
	"math"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

func (session *NativeSession) commandHeader(
	kind replication.CommandKind,
	epoch, sequence, ackThrough uint64,
) replication.Command {
	commandFence := session.route.Command
	authorityClass := replication.CommandAuthorityData
	if session.proposalCapability == serviceauthz.CapabilityTopology {
		authorityClass = replication.CommandAuthorityTopology
	} else if session.scopedCoordination {
		authorityClass = replication.CommandAuthorityExecutionSession
	}
	return replication.Command{
		Kind:                  kind,
		AuthorityClass:        authorityClass,
		ClusterID:             session.route.Group.ClusterID,
		ClusterIncarnation:    session.route.Group.ClusterIncarnation,
		TopologyRecoveryEpoch: session.route.Group.TopologyRecoveryEpoch,
		Distribution:          session.distribution, Shard: session.shard,
		AllocationGeneration:   session.route.AllocationGeneration,
		ShardIncarnation:       session.route.Group.ShardIncarnation,
		GroupID:                session.route.Group.GroupID,
		ReplicaSetVersion:      commandFence.ReplicaSetVersion,
		ActivePolicyGeneration: commandFence.ActivePolicyGeneration,
		ProtectionEpoch:        commandFence.ProtectionEpoch,
		OwnershipEpoch:         commandFence.OwnershipEpoch,
		SchemaGeneration:       commandFence.SchemaGeneration,
		RoutingVersion:         commandFence.RoutingVersion,
		RouteGeneration:        commandFence.RouteGeneration,
		Tenant:                 session.tenant, ClientID: session.clientID,
		ClientEpoch: epoch, ClientSequence: sequence, AckThrough: ackThrough,
		RetryHome: session.retryHome,
	}
}

func (session *NativeSession) prepareAndExecute(
	ctx context.Context,
	command replication.Command,
	preserveFingerprint bool,
) (NativeResult, error) {
	if ctx == nil {
		return NativeResult{}, ErrNativeSessionState
	}
	if session.catalogControl {
		route, err := session.catalogOperationalRoute(ctx)
		if err != nil {
			return NativeResult{}, err
		}
		command.ReplicaSetVersion = route.Command.ReplicaSetVersion
		command.OwnershipEpoch = route.Command.OwnershipEpoch
		command.RoutingVersion = route.Command.RoutingVersion
		command.RouteGeneration = route.Command.RouteGeneration
	}
	if err := session.prepareCommand(command, preserveFingerprint); err != nil {
		return NativeResult{}, err
	}
	return session.executePending(ctx, false)
}

func (session *NativeSession) prepareCommand(command replication.Command, preserveFingerprint bool) error {
	if session == nil || session.pending {
		return ErrNativeSessionState
	}
	if !preserveFingerprint {
		command.Fingerprint = nativeCommandFingerprint(command)
	}
	size, err := replication.CommandSize(command)
	if err != nil {
		return err
	}
	if size > session.maxCommand {
		return ErrNativeBundleBound
	}
	if cap(session.command) < size {
		session.command = make([]byte, 0, size)
	}
	session.command, err = replication.AppendCommand(session.command[:0], command)
	if err != nil {
		return err
	}
	session.pending = true
	if session.journal != nil {
		if err = session.journal.store(session.durableState()); err != nil {
			session.pending = false
			session.command = session.command[:0]
			return err
		}
	}
	return nil
}

func (session *NativeSession) executePending(
	ctx context.Context,
	priorUnknown bool,
) (NativeResult, error) {
	route := session.route
	if session.catalogControl {
		var err error
		route, err = session.catalogOperationalRoute(ctx)
		if err != nil {
			return NativeResult{}, &raftservice.UnknownOutcomeError{
				Command: append([]byte(nil), session.command...), Cause: err,
			}
		}
	}
	var hint *shardservice.ReplicatedMemberState
	// A cached leader is a latency hint only while no admitted outcome is in
	// doubt. RetryPending may follow that leader's failure; discover the current
	// leader before spending a bounded proposal attempt on the retained bytes.
	// Catalog discovery above just published a fresh authenticated leader to
	// the executor. A session-local hint from before failover must not replace
	// that observation and spend another full timeout on the stopped voter.
	if !priorUnknown && !session.catalogControl && session.leader != (shardservice.ReplicatedMemberState{}) {
		hint = &session.leader
	}
	result, err := session.executor.propose(
		ctx, route, session.command, hint, priorUnknown, session.proposalCapability,
		replicatedUnknownCommandClone,
	)
	if err != nil {
		if errors.Is(err, raftservice.ErrOutcomeUnknown) {
			return NativeResult{}, err
		}
		command, openErr := replication.OpenCommand(session.command)
		if openErr == nil && command.Kind() == replication.CommandSessionRelease &&
			errors.Is(err, replicatedstate.ErrSessionReleased) {
			prior := session.durableState()
			session.phase = nativeSessionReleased
			if persistErr := session.persistCompletedPending(prior); persistErr != nil {
				return NativeResult{}, persistErr
			}
			return NativeResult{Released: true}, nil
		}
		if persistErr := session.persistAbandonedPending(); persistErr != nil {
			return NativeResult{}, persistErr
		}
		return NativeResult{}, err
	}
	session.leader = result.State
	command, err := replication.OpenCommand(session.command)
	if err != nil {
		return NativeResult{}, err
	}
	completion, err := replication.OpenCompletion(result.Completion)
	if err != nil || !nativeCompletionMatches(command, completion) {
		return NativeResult{}, &raftservice.UnknownOutcomeError{
			Command: append([]byte(nil), session.command...), Cause: ErrReplicatedRoute,
		}
	}
	prior := session.durableState()
	session.finishCompletion(command, completion)
	if err = session.persistCompletedPending(prior); err != nil {
		return NativeResult{}, err
	}
	return NativeResult{Outcome: result.Outcome, Completion: completion}, nil
}

func (session *NativeSession) finishCompletion(
	command replication.CommandView,
	completion replication.CompletionView,
) {
	if command.Kind() == replication.CommandSessionOpen {
		session.epoch = completion.ClientEpoch
		session.nextSequence = 2
		session.ackThrough = 1
		session.leaseDeadline = command.NextDeadlineUnixNano
		session.phase = nativeSessionActive
		return
	}
	session.ackThrough = command.ClientSequence
	if command.ClientSequence == math.MaxUint64 {
		session.nextSequence = 0
	} else {
		session.nextSequence = command.ClientSequence + 1
	}
	switch completion.ResultCode {
	case replicatedstate.ResultSessionRenewed:
		session.leaseDeadline = command.NextDeadlineUnixNano
	case replicatedstate.ResultSessionRetired, replicatedstate.ResultSessionRevoked:
		session.phase = nativeSessionRetired
		session.terminalSequence = command.ClientSequence
		session.terminalFingerprint = command.Fingerprint
		if completion.ResultCode == replicatedstate.ResultSessionRevoked {
			session.leaseDeadline = 0
		}
	}
}

func (session *NativeSession) clearPending() {
	session.pending = false
	session.command = session.command[:0]
}

func (session *NativeSession) durableState() durableNativeSessionState {
	state := durableNativeSessionState{
		clientID: session.clientID, retryHome: session.retryHome, phase: session.phase,
		epoch: session.epoch, nextSequence: session.nextSequence, ackThrough: session.ackThrough,
		leaseDeadline: session.leaseDeadline, terminalSequence: session.terminalSequence,
		terminalFingerprint: session.terminalFingerprint, pending: session.pending,
	}
	if session.pending {
		state.command = session.command
	}
	return state
}

func (session *NativeSession) restoreDurableState(state durableNativeSessionState) {
	session.phase, session.epoch = state.phase, state.epoch
	session.nextSequence, session.ackThrough = state.nextSequence, state.ackThrough
	session.leaseDeadline, session.terminalSequence = state.leaseDeadline, state.terminalSequence
	session.terminalFingerprint, session.pending = state.terminalFingerprint, state.pending
	if state.pending {
		session.command = append(session.command[:0], state.command...)
	}
}

func (session *NativeSession) persistCompletedPending(prior durableNativeSessionState) error {
	completed := session.durableState()
	completed.pending, completed.command = false, nil
	if session.journal != nil {
		if err := session.journal.store(completed); err != nil {
			session.restoreDurableState(prior)
			return &raftservice.UnknownOutcomeError{
				Command: append([]byte(nil), prior.command...), Cause: err,
			}
		}
	}
	session.clearPending()
	return nil
}

func (session *NativeSession) persistAbandonedPending() error {
	prior := session.durableState()
	cleared := prior
	cleared.pending, cleared.command = false, nil
	if session.journal != nil {
		if err := session.journal.store(cleared); err != nil {
			return &raftservice.UnknownOutcomeError{
				Command: append([]byte(nil), prior.command...), Cause: err,
			}
		}
	}
	session.clearPending()
	return nil
}

func sessionStateError(session *NativeSession) error {
	if session != nil && session.pending {
		return ErrNativeCommandPending
	}
	return ErrNativeSessionState
}

func nativeCompletionMatches(
	command replication.CommandView,
	completion replication.CompletionView,
) bool {
	if completion.Storage != replication.CompletionInline {
		return false
	}
	if command.Kind() == replication.CommandTransaction {
		role, operation, ok := command.TransactionIdentity()
		result, err := replicatedstate.OpenTransactionCompletionResult(
			completion.ResultCode, completion.InlineResult,
		)
		if !ok || err != nil ||
			completion.ResultFormat != replicatedstate.ResultFormatTransaction ||
			completion.ResultLength != uint64(len(completion.InlineResult)) ||
			result.Role != role || result.Operation != operation {
			return false
		}
	} else if command.Kind() == replication.CommandRequestLedger {
		identity, ok := command.RequestLedgerIdentity()
		result, err := replicatedstate.OpenRequestLedgerCompletionResult(
			completion.ResultCode, completion.InlineResult,
		)
		if !ok || err != nil ||
			completion.ResultFormat != replicatedstate.ResultFormatRequestLedger ||
			completion.ResultLength != replicatedstate.RequestLedgerCompletionResultBytes ||
			result.Operation != identity.Operation || result.KeyDigest != identity.KeyDigest ||
			result.RequestDigest != identity.RequestDigest || result.PlanRoot != identity.PlanRoot ||
			result.RangeIdentity != identity.RangeIdentity {
			return false
		}
	} else if command.Kind() == replication.CommandRouteGate && completion.ResultFormat == replicatedstate.ResultFormatRouteGate {
		if completion.ResultCode != replicatedstate.ResultRouteGate || completion.ResultLength != routegate.OutcomeBytes ||
			len(completion.InlineResult) != routegate.OutcomeBytes {
			return false
		}
		outcome, err := routegate.OpenOutcome(completion.InlineResult)
		gate, gateErr := routegate.OpenCommand(command.RouteGateBytes())
		if err != nil || gateErr != nil || !nativeRouteGateOutcomeMatches(gate, outcome) {
			return false
		}
	} else if command.Kind() == replication.CommandExecutionPin {
		if completion.ResultFormat != replicatedstate.ResultFormatExecutionPin ||
			completion.ResultLength != executionpin.CompletionBytes ||
			len(completion.InlineResult) != executionpin.CompletionBytes {
			return false
		}
		proof, err := executionpin.OpenCompletion(completion.InlineResult)
		nested, nestedErr := command.OpenExecutionPin()
		if err != nil || nestedErr != nil || proof.Operation != nested.Operation ||
			!nativeExecutionPinResultCode(completion.ResultCode) {
			return false
		}
	} else {
		if completion.ResultFormat != replicatedstate.ResultFormatMutation ||
			completion.ResultLength != uint64(len(completion.InlineResult)) ||
			!nativeCompletionResultMatches(command.Kind(), completion.ResultCode) {
			return false
		}
		if _, err := replicatedstate.OpenMutationCompletionResult(
			completion.ResultCode, completion.InlineResult,
		); err != nil {
			return false
		}
	}
	clientEpoch := command.ClientEpoch
	if command.Kind() == replication.CommandSessionOpen {
		clientEpoch = completion.ClientEpoch
		if completion.AppliedSequence != completion.ClientEpoch {
			return false
		}
	} else if command.Kind() == replication.CommandTransaction || command.Kind() == replication.CommandRequestLedger {
		if completion.AppliedSequence == 0 {
			return false
		}
	} else if completion.AppliedSequence <= completion.ClientEpoch {
		return false
	}
	return completion.ClusterID == command.ClusterID &&
		completion.ClusterIncarnation == command.ClusterIncarnation &&
		completion.TopologyRecoveryEpoch == command.TopologyRecoveryEpoch &&
		bytes.Equal(completion.Distribution, command.Distribution) &&
		bytes.Equal(completion.Shard, command.Shard) &&
		completion.AllocationGeneration == command.AllocationGeneration &&
		completion.ShardIncarnation == command.ShardIncarnation &&
		completion.GroupID == command.GroupID &&
		completion.ReplicaSetVersion == command.ReplicaSetVersion &&
		completion.ActivePolicyGeneration == command.ActivePolicyGeneration &&
		completion.ProtectionEpoch == command.ProtectionEpoch &&
		completion.RoutingVersion == command.RoutingVersion &&
		completion.RouteGeneration == command.RouteGeneration &&
		bytes.Equal(completion.Tenant, command.Tenant) &&
		completion.ClientID == command.ClientID && completion.ClientEpoch == clientEpoch &&
		completion.ClientSequence == command.ClientSequence &&
		completion.Fingerprint == command.Fingerprint && completion.RetryHome == command.RetryHome
}

// The envelope binds the whole command/session fingerprint; these checks also
// reject canonical but semantically impossible outcomes.
func nativeRouteGateOutcomeMatches(command routegate.Command, outcome routegate.Outcome) bool {
	status := outcome.Status
	if outcome.Mutated && status.Revision == 0 {
		return false
	}
	if outcome.Reason == routegate.ReasonStaleEpoch {
		return status.Epoch != command.Epoch
	}
	if outcome.Reason == routegate.ReasonExhausted {
		return status.Revision == math.MaxUint64 || status.Epoch == math.MaxUint64 &&
			(command.Operation == routegate.OperationReleaseExclusive || command.Operation == routegate.OperationCompactReleased)
	}
	sameDrain := status.Drain.Identity == command.Identity &&
		status.Drain.Binding == command.Binding && status.Drain.Epoch == command.Epoch
	switch command.Operation {
	case routegate.OperationBeginExclusive:
		if status.Epoch != command.Epoch {
			return false
		}
		switch outcome.Reason {
		case routegate.ReasonDrainPending:
			return sameDrain && status.Drain.State == routegate.DrainPending
		case routegate.ReasonDrainAcquired:
			return sameDrain && status.Drain.State == routegate.DrainActive
		case routegate.ReasonIdempotent:
			return sameDrain && (status.Drain.State == routegate.DrainPending || status.Drain.State == routegate.DrainActive)
		case routegate.ReasonIdentityConflict:
			return true
		}
	case routegate.OperationReleaseExclusive:
		switch outcome.Reason {
		case routegate.ReasonDrainReleased, routegate.ReasonIdempotent:
			return command.Epoch != math.MaxUint64 && status.Epoch == command.Epoch+1 &&
				sameDrain && status.Drain.State == routegate.DrainReleased
		case routegate.ReasonIdentityConflict, routegate.ReasonNotFound, routegate.ReasonDrainBusy:
			return status.Epoch == command.Epoch
		}
	case routegate.OperationCompactReleased:
		switch outcome.Reason {
		case routegate.ReasonCompacted:
			return command.Epoch != math.MaxUint64 && status.Epoch == command.Epoch+1 && status.Drain.State == routegate.DrainNone
		case routegate.ReasonDrainBusy:
			return status.Epoch == command.Epoch
		}
	}
	return false
}

func nativeCompletionResultMatches(kind replication.CommandKind, result uint32) bool {
	switch kind {
	case replication.CommandMutationBatch, replication.CommandRetainedPrune:
		switch result {
		case replicatedstate.ResultApplied,
			replicatedstate.ResultStaleFence,
			replicatedstate.ResultUnknownRelation,
			replicatedstate.ResultInvalidDocument,
			replicatedstate.ResultTargetBound,
			replicatedstate.ResultWrongShard,
			replicatedstate.ResultIndexConflict,
			replicatedstate.ResultIntentBusy,
			replicatedstate.ResultKeyExists,
			replicatedstate.ResultUniqueIndexViolation,
			replicatedstate.ResultNotNullViolation,
			replicatedstate.ResultTypeViolation:
			return true
		}
	case replication.CommandSessionRetire:
		return result == replicatedstate.ResultSessionRetired ||
			result == replicatedstate.ResultStaleFence
	case replication.CommandSessionOpen:
		return result == replicatedstate.ResultSessionOpened
	case replication.CommandSessionRenew:
		return result == replicatedstate.ResultSessionRenewed ||
			result == replicatedstate.ResultStaleFence
	case replication.CommandSessionRevoke:
		return result == replicatedstate.ResultSessionRevoked ||
			result == replicatedstate.ResultStaleFence
	case replication.CommandSessionRelease:
		return false
	case replication.CommandExecutionPin:
		return nativeExecutionPinResultCode(result)
	case replication.CommandRouteGate:
		return result == replicatedstate.ResultStaleFence
	case replication.CommandSplitCaptureActivate, replication.CommandSplitCaptureRetire:
		return result == replicatedstate.ResultApplied ||
			result == replicatedstate.ResultStaleFence ||
			result == replicatedstate.ResultIndexConflict
	}
	return false
}

func nativeExecutionPinResultCode(result uint32) bool {
	switch result {
	case replicatedstate.ResultApplied, replicatedstate.ResultStaleFence,
		replicatedstate.ResultIndexConflict, replicatedstate.ResultIntentBusy,
		replicatedstate.ResultTargetBound:
		return true
	default:
		return false
	}
}
