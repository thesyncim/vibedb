package shardservice

import (
	"crypto/sha256"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// ValidateReplicatedRequest checks the native request grammar and frame size.
func ValidateReplicatedRequest(request *ReplicatedRequest) error {
	_, err := request.FrameBytes()
	return err
}

// ValidateReplicatedResponse exposes the same canonical response checks used
// by DecodeReplicatedResponse. A response with a retained read lease remains
// valid; ownership is released only by the corresponding reply lease.
func ValidateReplicatedResponse(response *ReplicatedResponse) error {
	if !response.valid() {
		return ErrReplicatedWire
	}
	return nil
}

func validReplicatedGroup(group raftmember.GroupKey) bool {
	return group.ClusterID != ([16]byte{}) &&
		group.ClusterIncarnation != ([16]byte{}) &&
		group.TopologyRecoveryEpoch != 0 && group.ShardIncarnation != ([16]byte{}) &&
		group.GroupID != ([16]byte{})
}

func (fence *ReplicatedFence) valid() bool {
	return validReplicatedGroup(fence.Group) && fence.AllocationGeneration != 0 &&
		fence.Command.Valid() && fence.MemberID != 0 && fence.StoreID != ([16]byte{}) &&
		fence.NodeIncarnation != 0 && fence.Term != 0
}

// validProbe is the discovery grammar. A probe must carry the
// caller's exact catalog-authorized command contract so the receiver can
// derive internal owner scopes while it is Draining, but it cannot assert a
// member, store, node incarnation, or term that only the response may prove.
// Keep this separate from valid: actual operations still
// require the complete observed serving fence.
func (fence *ReplicatedFence) validProbe() bool {
	return validReplicatedGroup(fence.Group) && fence.AllocationGeneration != 0 &&
		fence.Command.Valid() && fence.MemberID == 0 && fence.StoreID == ([16]byte{}) &&
		fence.NodeIncarnation == 0 && fence.Term == 0
}

func (request *ReplicatedRequest) valid() bool {
	if request == nil {
		return false
	}
	if request.Continuation != nil {
		if !request.Continuation.Valid() {
			return false
		}
		scope, ok := request.FrontendContinuationScope(request.Continuation.Scope.Protocol)
		if !ok || !sameFrontendContinuationScope(scope, request.Continuation.Scope) {
			return false
		}
	}
	authorityPresent := request.Authority.Node != (rafttransport.NodeID{}) ||
		request.Authority.Generation != 0
	if authorityPresent && (request.Authority.Node == (rafttransport.NodeID{}) ||
		request.Authority.Generation == 0) {
		return false
	}
	if authorityPresent != (request.Capability != 0) ||
		(request.Capability != 0 && !request.Capability.Valid()) {
		return false
	}

	// Reject every inactive arm of the request union before validating
	// the selected operation. Only point reads carry a relation and key.
	op := request.Operation
	if op != ReplicatedPropose && len(request.Command) != 0 ||
		op != ReplicatedMembership && request.Membership != (ReplicatedMembershipRequest{}) ||
		op != ReplicatedQueryLeader && len(request.Query) != 0 ||
		op != ReplicatedReadBatchLeader && len(request.BatchRead) != 0 ||
		op != ReplicatedRowLock && len(request.RowLock) != 0 ||
		op != ReplicatedTransactionRead && request.TransactionRead != (ReplicatedTransactionReadRequest{}) ||
		op != ReplicatedRequestLedgerRead && request.RequestLedgerRead != (ReplicatedRequestLedgerReadRequest{}) ||
		op != ReplicatedExecutionPinRead && request.ExecutionPinRead != (ReplicatedExecutionPinReadRequest{}) ||
		op != ReplicatedExecutionPinScan && request.ExecutionPinScan != (ReplicatedExecutionPinScanRequest{}) ||
		op != ReplicatedOpenRequestScan && request.OpenRequestScan != (ReplicatedOpenRequestScanRequest{}) {
		return false
	}
	point := op == ReplicatedReadLeader || op == ReplicatedReadFollower
	if !point && (request.Relation != 0 || len(request.Key) != 0) {
		return false
	}
	if !point && op != ReplicatedReadBatchLeader {
		if op != ReplicatedRouteGateRead && request.MinimumApplied != 0 ||
			op != ReplicatedQueryLeader && request.MaxValueBytes != 0 {
			return false
		}
	}
	if op == ReplicatedProbe {
		return validReplicatedProbeCapability(request.Capability) && request.Fence.validProbe()
	}
	if !request.Fence.valid() {
		return false
	}
	switch op {
	case ReplicatedPropose:
		if !validReplicatedProposalCapability(request.Capability) ||
			len(request.Command) == 0 || len(request.Command) > replication.MaxCommandBytes {
			return false
		}
		command, err := replication.OpenCommand(request.Command)
		if err != nil || !replicatedCommandCapabilityMatches(
			request.Capability, command.Kind(), command.AuthorityClass,
		) || !request.validLedgerPrincipal(command) ||
			!request.executionPinAuthorityMatches(command) {
			return false
		}
		// The catalog coordinates its own placement. An unknown journal write
		// must keep its original bytes while settling under the current serving
		// fence; owner admission permits only its exact retained completion.
		if request.Capability == serviceauthz.CapabilityTopology &&
			raftservice.CatalogCommandReplayMatchesFence(command, raftservice.ServingFence{
				Group: request.Fence.Group, AllocationGeneration: request.Fence.AllocationGeneration,
				Command: request.Fence.Command,
			}) {
			return true
		}
		return command.ClusterID == request.Fence.Group.ClusterID &&
			command.ClusterIncarnation == request.Fence.Group.ClusterIncarnation &&
			command.TopologyRecoveryEpoch == request.Fence.Group.TopologyRecoveryEpoch &&
			command.ShardIncarnation == request.Fence.Group.ShardIncarnation &&
			command.GroupID == request.Fence.Group.GroupID &&
			command.AllocationGeneration == request.Fence.AllocationGeneration &&
			replication.CommandMembershipMatches(command.AuthorityClass, command.ReplicaSetVersion, request.Fence.Command.ReplicaSetVersion) &&
			command.ActivePolicyGeneration == request.Fence.Command.ActivePolicyGeneration &&
			command.ProtectionEpoch == request.Fence.Command.ProtectionEpoch &&
			command.OwnershipEpoch == request.Fence.Command.OwnershipEpoch &&
			command.SchemaGeneration == request.Fence.Command.SchemaGeneration &&
			command.RoutingVersion == request.Fence.Command.RoutingVersion &&
			command.RouteGeneration == request.Fence.Command.RouteGeneration
	case ReplicatedMembership:
		// The serialized owner classifies malformed membership operations.
		return request.Capability == 0 || request.Capability == serviceauthz.CapabilityMembership
	case ReplicatedReadLeader, ReplicatedReadFollower:
		return validReplicatedReadCapability(request.Capability) &&
			request.Relation != 0 && request.Relation <= replication.MaxRelationID &&
			len(request.Key) != 0 && len(request.Key) <= replication.MaxMutationKeyBytes &&
			request.MinimumApplied != 0 && request.MaxValueBytes != 0 &&
			request.MaxValueBytes <= replication.MaxMutationValueBytes
	case ReplicatedReadBatchLeader:
		if !validReplicatedReadCapability(request.Capability) || request.MinimumApplied == 0 ||
			request.MaxValueBytes == 0 || request.MaxValueBytes > replicatedstate.MaxPointReadBatchBytes {
			return false
		}
		_, batchErr := replicatedstate.OpenPointReadBatch(request.BatchRead)
		return batchErr == nil
	case ReplicatedQueryLeader:
		return request.Capability == serviceauthz.CapabilityDataRead &&
			request.MaxValueBytes > 0 && request.MaxValueBytes <= MaxReplicatedSQLResultBytes &&
			len(request.Query) > 0 && len(request.Query) <= MaxReplicatedSQLRequestBytes
	case ReplicatedTransactionRead:
		return request.Capability == serviceauthz.CapabilityTransactionRecovery && request.TransactionRead.valid()
	case ReplicatedRequestLedgerRead:
		return request.Capability == serviceauthz.CapabilityRequestLedger && request.RequestLedgerRead.valid()
	case ReplicatedExecutionPinRead:
		return request.Capability == serviceauthz.CapabilityExecutionPin &&
			request.ExecutionPinRead.Pin != (executionpin.PinID{}) && request.ExecutionPinRead.MinimumApplied != 0
	case ReplicatedExecutionPinScan:
		return request.Capability == serviceauthz.CapabilityTransactionRecovery && request.ExecutionPinScan.valid()
	case ReplicatedOpenRequestScan:
		return request.Capability == serviceauthz.CapabilityTransactionRecovery && request.OpenRequestScan.valid()
	case ReplicatedRouteGateRead:
		return request.Capability == serviceauthz.CapabilityDataWrite && request.MinimumApplied != 0
	case ReplicatedReadBarrier, ReplicatedReadBarrierStaleDemand:
		return request.Capability == serviceauthz.CapabilityDataRead
	case ReplicatedRowLock:
		if request.Capability != 0 && request.Capability != serviceauthz.CapabilityDataWrite &&
			request.Capability != serviceauthz.CapabilityDataRead {
			return false
		}
		_, lockErr := openRowLockRequest(request.RowLock, nil, false)
		return lockErr == nil
	default:
		return false
	}
}

// validLedgerPrincipal keeps local-install identities off the
// authenticated RF3 wire. The outer authority is the trusted gateway service
// (Delegate+RequestLedger); the immutable end-user issuer stays inside Head
// and is not required to equal that service. Later operations carry only the
// key digest, which the state machine binds to retained state.
func (request *ReplicatedRequest) validLedgerPrincipal(
	command replication.CommandView,
) bool {
	if request.Capability != serviceauthz.CapabilityRequestLedger {
		return true
	}
	if request.Authority.Node == (rafttransport.NodeID{}) {
		return false
	}
	if command.ClientID != replication.ID128(request.Authority.Node) {
		return false
	}
	// Nil scratch validates pending bytes without a 256-entry StepRef array
	// on every shard-wire request stack.
	inner, err := command.OpenRequestLedgerInto(nil)
	if err != nil {
		return false
	}
	if release, releases := inner.SchemaPinRelease(); releases {
		nested, err := executionpin.OpenCommand(release.Command)
		return err == nil && nested.AuthorityNode == executionpin.ID(request.Authority.Node) &&
			nested.AuthorityGeneration == request.Authority.Generation
	}
	head, creates := inner.Head()
	if !creates {
		return true
	}
	return head.Key.Scope == requestledger.ScopeAuthenticated
}

func (request *ReplicatedRequest) executionPinAuthorityMatches(
	command replication.CommandView,
) bool {
	if command.Kind() != replication.CommandExecutionPin {
		return true
	}
	if request == nil || request.Capability != serviceauthz.CapabilityExecutionPin {
		return false
	}
	nested, err := command.OpenExecutionPin()
	return err == nil && nested.AuthorityNode == executionpin.ID(request.Authority.Node) &&
		nested.AuthorityGeneration == request.Authority.Generation
}

func replicatedCommandCapabilityMatches(capability serviceauthz.Capability,
	kind replication.CommandKind,
	class replication.CommandAuthorityClass) bool {
	if capability == serviceauthz.CapabilityTopology {
		return class == replication.CommandAuthorityTopology
	}
	if capability == serviceauthz.CapabilityExecutionPin {
		return replication.IsExecutionPinAuthority(class) &&
			(kind == replication.CommandExecutionPin || kind == replication.CommandSessionOpen ||
				kind == replication.CommandSessionRenew || kind == replication.CommandSessionRevoke ||
				kind == replication.CommandSessionRetire || kind == replication.CommandSessionRelease)
	}
	if capability == serviceauthz.CapabilityTransactionRecovery {
		return kind == replication.CommandTransaction &&
			replication.IsDataAuthority(class)
	}
	if capability == serviceauthz.CapabilityRequestLedger {
		return kind == replication.CommandRequestLedger &&
			class == replication.CommandAuthorityRequestLedger
	}
	return (capability == 0 || capability == serviceauthz.CapabilityDataWrite) &&
		replication.IsDataAuthority(class)
}

func validReplicatedProbeCapability(capability serviceauthz.Capability) bool {
	return capability == 0 || capability == serviceauthz.CapabilityDataRead ||
		capability == serviceauthz.CapabilityDataWrite ||
		capability == serviceauthz.CapabilityMembership ||
		capability == serviceauthz.CapabilityTopology ||
		capability == serviceauthz.CapabilityTransactionRecovery ||
		capability == serviceauthz.CapabilityRequestLedger ||
		capability == serviceauthz.CapabilityExecutionPin
}

func validReplicatedProposalCapability(capability serviceauthz.Capability) bool {
	return capability == 0 || capability == serviceauthz.CapabilityDataWrite ||
		capability == serviceauthz.CapabilityTopology ||
		capability == serviceauthz.CapabilityTransactionRecovery ||
		capability == serviceauthz.CapabilityRequestLedger ||
		capability == serviceauthz.CapabilityExecutionPin
}

func validReplicatedReadCapability(capability serviceauthz.Capability) bool {
	return capability == 0 || capability == serviceauthz.CapabilityDataRead ||
		capability == serviceauthz.CapabilityTopology
}

func (request ReplicatedTransactionReadRequest) valid() bool {
	_, ok := request.recoveryRead()
	return ok
}

func (request ReplicatedRequestLedgerReadRequest) valid() bool {
	return replicatedstate.ValidateRequestLedgerReadRequest(replicatedstate.RequestLedgerReadRequest(request)) == nil
}

func (state *ReplicatedMemberState) valid() bool {
	return state.Fence.valid() &&
		state.Commit >= state.Applied && state.Applied >= state.CheckpointApplied
}

func (response *ReplicatedResponse) completionTrailer() []byte {
	if response == nil || response.Kind != ReplicatedCompletion {
		return nil
	}
	if len(response.MutationRefusal) != 0 {
		return response.MutationRefusal
	}
	return response.ReturnDocs
}

func (response *ReplicatedResponse) assignCompletionTrailer(trailer []byte) {
	if len(trailer) == 0 {
		return
	}
	if completion, err := replication.OpenCompletion(response.Completion); err == nil && completion.ResultCode == replicatedstate.ResultApplied {
		response.ReturnDocs = trailer
		return
	}
	response.MutationRefusal = trailer
}

func validReplicatedResponseMutationRefusal(resultCode uint32, raw []byte) bool {
	if len(raw) == 0 {
		return true
	}
	if !replicatedstate.ResultDataRefusal(resultCode) {
		return false
	}
	_, err := replicatedstate.OpenMutationRefusal(raw)
	return err == nil
}

func validReplicatedResponseReturnDocs(resultCode uint32, raw []byte) bool {
	if len(raw) == 0 {
		return true
	}
	if resultCode != replicatedstate.ResultApplied {
		return false
	}
	return raftmodel.ValidateReturnDocsFrame(raw)
}

func (response *ReplicatedResponse) valid() bool {
	if response == nil || response.HasState != (response.State != ReplicatedMemberState{}) ||
		(response.HasState && !response.State.valid()) ||
		(response.IntentOwner != [replicatedIntentOwnerBytes]byte{} &&
			!response.carriesIntentOwner()) ||
		(response.LockHolderTag != 0 && !response.carriesLockHolder()) ||
		len(response.Completion) > replicatedstate.MaxCompletionEnvelopeBytes ||
		(len(response.MutationRefusal) != 0 && response.Kind != ReplicatedCompletion) ||
		(len(response.ReturnDocs) != 0 && response.Kind != ReplicatedCompletion) ||
		(len(response.MutationRefusal) != 0 && len(response.ReturnDocs) != 0) ||
		response.Outcome.CompletionBytes != len(response.Completion) ||
		(response.sqlResult != nil && response.Kind != ReplicatedQueryResult) ||
		len(response.Value) > max(replication.MaxMutationValueBytes,
			replicatedstate.MaxRequestLedgerTerminalReadBytes+
				replicatedRequestLedgerReadValueHeaderBytes) {
		return false
	}
	switch response.Kind {
	case ReplicatedHandshake:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied == 0 && len(response.Value) == 0
	case ReplicatedCompletion:
		completion, err := replication.OpenCompletion(response.Completion)
		return err == nil && validReplicatedCompletionResult(completion) &&
			completion.AppliedSequence == response.Outcome.CompletionAppliedSequence &&
			completion.ClusterID == response.State.Fence.Group.ClusterID &&
			completion.ClusterIncarnation == response.State.Fence.Group.ClusterIncarnation &&
			completion.TopologyRecoveryEpoch == response.State.Fence.Group.TopologyRecoveryEpoch &&
			completion.ShardIncarnation == response.State.Fence.Group.ShardIncarnation &&
			completion.GroupID == response.State.Fence.Group.GroupID &&
			completion.AllocationGeneration == response.State.Fence.AllocationGeneration &&
			// Completion metadata belongs to the original command, not the
			// current serving membership. Consumers still require an exact
			// request digest and command/completion identity match. This permits
			// retained outcomes, never a future membership or a stale proposal.
			completion.ReplicaSetVersion <= response.State.Fence.Command.ReplicaSetVersion &&
			completion.ActivePolicyGeneration == response.State.Fence.Command.ActivePolicyGeneration &&
			completion.ProtectionEpoch == response.State.Fence.Command.ProtectionEpoch &&
			replicatedCompletionRoutingMatches(completion, response.State.Fence.Command) &&
			response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest != ([sha256.Size]byte{}) &&
			response.Outcome.Code == raftserve.OutcomeCompletion &&
			response.Outcome.AppliedIndex != 0 &&
			response.State.Applied >= response.Outcome.AppliedIndex &&
			len(response.Completion) != 0 && response.ReadApplied == 0 && len(response.Value) == 0 &&
			validReplicatedResponseMutationRefusal(completion.ResultCode, response.MutationRefusal) &&
			validReplicatedResponseReturnDocs(completion.ResultCode, response.ReturnDocs)
	case ReplicatedNotLeader, ReplicatedOutcomeUnknown:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied == 0 && len(response.Value) == 0
	case ReplicatedMembershipAccepted:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied == 0 && len(response.Value) == 0
	case ReplicatedRefusal:
		if response.Refusal == ReplicatedRefusalNone || len(response.Completion) != 0 ||
			response.ReadApplied != 0 || len(response.Value) != 0 {
			return false
		}
		if response.Refusal == ReplicatedRefusalDeterministic {
			return response.HasState && response.Outcome.Code > raftserve.OutcomeCompletion &&
				response.RequestDigest != ([sha256.Size]byte{}) &&
				response.Outcome.Code < raftserve.OutcomeProposalRefused &&
				response.Outcome.AppliedIndex != 0 &&
				response.State.Applied >= response.Outcome.AppliedIndex &&
				response.Outcome.CompletionAppliedSequence == 0 &&
				response.Outcome.CompletionBytes == 0
		}
		if response.Refusal == ReplicatedRefusalRetryRetired {
			return response.HasState && response.RequestDigest != ([sha256.Size]byte{}) &&
				response.Outcome == (raftserve.Outcome{Code: raftserve.OutcomeRetryRetired})
		}
		if response.Refusal == ReplicatedRefusalExecutionPinRefused ||
			response.Refusal == ReplicatedRefusalRowLocked ||
			response.Refusal == ReplicatedRefusalDeadlock ||
			response.Refusal == ReplicatedRefusalRouteGateDraining ||
			response.Refusal == ReplicatedRefusalTransactionLive {
			return response.HasState && response.RequestDigest == ([sha256.Size]byte{}) &&
				response.Outcome == (raftserve.Outcome{})
		}
		if response.Refusal.ResourcePressure() {
			return !response.HasState && response.State == (ReplicatedMemberState{}) &&
				response.RequestDigest == ([sha256.Size]byte{}) &&
				response.Outcome == (raftserve.Outcome{})
		}
		return response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) &&
			(response.HasState || response.Refusal == ReplicatedRefusalUnavailable ||
				response.Refusal == ReplicatedRefusalUnauthorized) &&
			response.Refusal <= ReplicatedRefusalReadIntentActive
	case ReplicatedReadFound:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied
	case ReplicatedReadMissing:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied &&
			len(response.Value) == 0
	case ReplicatedReadBatchResult:
		if !response.HasState || response.Refusal != ReplicatedRefusalNone ||
			response.RequestDigest != ([sha256.Size]byte{}) ||
			response.Outcome != (raftserve.Outcome{}) || len(response.Completion) != 0 ||
			response.ReadApplied == 0 || response.State.Applied < response.ReadApplied {
			return false
		}
		_, err := replicatedstate.OpenPointReadBatchValue(response.Value)
		return err == nil
	case ReplicatedQueryResult:
		if response.sqlResult != nil {
			return response.HasState && response.Refusal == ReplicatedRefusalNone &&
				response.RequestDigest == ([sha256.Size]byte{}) &&
				response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
				response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied &&
				len(response.Value) == 0 && response.sqlResult.validSemanticSQLResult()
		}
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied &&
			len(response.Value) >= 5 && len(response.Value) <= MaxReplicatedSQLResultBytes
	case ReplicatedTransactionReadResult:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied &&
			validReplicatedTransactionReadValue(response.Value)
	case ReplicatedRequestLedgerReadResult:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied &&
			validReplicatedRequestLedgerReadValue(response.Value)
	case ReplicatedExecutionPinReadResult:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied &&
			validReplicatedExecutionPinReadValue(response.Value)
	case ReplicatedExecutionPinScanResult:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied &&
			validReplicatedExecutionPinScanValue(response.Value)
	case ReplicatedOpenRequestScanResult:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied &&
			validReplicatedOpenRequestScanValue(response.Value)
	case ReplicatedRouteGateReadResult:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Applied >= response.ReadApplied &&
			validReplicatedRouteGateReadValue(response.Value)
	case ReplicatedReadBarrierResult:
		// The floor is bounded by the leader's commit, not its applied index.
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Commit >= response.ReadApplied &&
			response.State.LeaderID == response.State.Fence.MemberID && len(response.Value) == 0
	case ReplicatedRowLockResult:
		return response.HasState && response.Refusal == ReplicatedRefusalNone &&
			response.RequestDigest == ([sha256.Size]byte{}) &&
			response.Outcome == (raftserve.Outcome{}) && len(response.Completion) == 0 &&
			response.ReadApplied != 0 && response.State.Commit >= response.ReadApplied &&
			validReplicatedRowLockResultValue(response.Value)
	default:
		return false
	}
}

// replicatedCompletionRoutingMatches allows exact routing matches for every
// group, plus retained catalog mutation completions settled after the catalog
// advances its own RoutingVersion/RouteGeneration during self-placement
// (matching raftservice.CatalogCommandReplayMatchesFence).
func replicatedCompletionRoutingMatches(
	completion replication.CompletionView,
	command raftservice.CommandFence,
) bool {
	if completion.RoutingVersion == command.RoutingVersion &&
		completion.RouteGeneration == command.RouteGeneration {
		return true
	}
	return string(completion.Distribution) == "catalog" &&
		string(completion.Shard) == "controlplane" &&
		completion.ResultFormat == replicatedstate.ResultFormatMutation &&
		completion.RoutingVersion <= command.RoutingVersion &&
		completion.RouteGeneration <= command.RouteGeneration
}

// validReplicatedCompletionResult closes the wire result grammar over the
// shipped state-machine formats. The generic completion envelope authenticates
// arbitrary result metadata, so opening it alone is insufficient: accepting a
// malformed fixed result here would turn a committed invariant failure into a
// peer-visible success and defer detection to a downstream consumer. Both
// decoders borrow the inline result and allocate nothing on the valid path.
func validReplicatedCompletionResult(completion replication.CompletionView) bool {
	if completion.Storage != replication.CompletionInline ||
		completion.ResultLength != uint64(len(completion.InlineResult)) {
		return false
	}
	switch completion.ResultFormat {
	case replicatedstate.ResultFormatMutation:
		_, err := replicatedstate.OpenMutationCompletionResult(
			completion.ResultCode, completion.InlineResult,
		)
		return err == nil
	case replicatedstate.ResultFormatTransaction:
		_, err := replicatedstate.OpenTransactionCompletionResult(
			completion.ResultCode, completion.InlineResult,
		)
		return err == nil
	case replicatedstate.ResultFormatRequestLedger:
		_, err := replicatedstate.OpenRequestLedgerCompletionResult(
			completion.ResultCode, completion.InlineResult,
		)
		return err == nil
	case replicatedstate.ResultFormatRouteGate:
		if completion.ResultCode != replicatedstate.ResultRouteGate {
			return false
		}
		_, err := routegate.OpenOutcome(completion.InlineResult)
		return err == nil
	case replicatedstate.ResultFormatExecutionPin:
		proof, err := executionpin.OpenCompletion(completion.InlineResult)
		if err != nil {
			return false
		}
		switch completion.ResultCode {
		case replicatedstate.ResultApplied:
			if !proof.Found {
				return false
			}
			switch proof.Operation {
			case executionpin.OperationAcquire, executionpin.OperationRenew, executionpin.OperationRecover:
				return proof.Status == executionpin.StatusActive &&
					proof.Lease.Applied == completion.AppliedSequence
			case executionpin.OperationRelease:
				return proof.Status == executionpin.StatusReleased &&
					proof.Terminal.Applied == completion.AppliedSequence
			case executionpin.OperationExpire:
				return proof.Status == executionpin.StatusExpired &&
					proof.Terminal.Applied == completion.AppliedSequence
			}
		case replicatedstate.ResultIndexConflict, replicatedstate.ResultIntentBusy,
			replicatedstate.ResultTargetBound, replicatedstate.ResultStaleFence:
			return !proof.Found
		}
		return false
	default:
		return false
	}
}
