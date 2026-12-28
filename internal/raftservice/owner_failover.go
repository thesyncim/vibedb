package raftservice

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// Startup publishes every recovered group before any ingress is served. During
// RunOne only Progress.Group can have changed: sweeping the other groups on
// every Ready micro-step makes serving cost grow with the number of shards.
func (owner *Owner) syncMembershipAuthorities() error {
	for _, group := range owner.groups {
		if err := owner.syncMembershipAuthority(group); err != nil {
			return err
		}
	}
	return nil
}

func (owner *Owner) syncMembershipAuthority(group raftmember.GroupKey) error {
	if owner.authority == nil {
		return nil
	}
	publication, err := owner.host.Publication(group)
	if err != nil {
		return err
	}
	replayHost, hasReplayHost := owner.host.(configurationReplayHost)
	replayAuthority, hasReplayAuthority := owner.authority.(configurationReplayAuthority)
	if hasReplayHost && hasReplayAuthority {
		replay, replayErr := replayHost.ConfigurationReplay(group)
		if replayErr != nil {
			return replayErr
		}
		if replay != nil {
			err = replayAuthority.PublishCommittedAuthorityWithReplay(
				group, publication.ReplicaSetVersion, publication.ConfState, replay)
		} else {
			err = owner.authority.PublishCommittedAuthority(
				group, publication.ReplicaSetVersion, publication.ConfState)
		}
	} else {
		err = owner.authority.PublishCommittedAuthority(
			group, publication.ReplicaSetVersion, publication.ConfState)
	}
	if err != nil {
		return fmt.Errorf("publish group %x membership version %d: %w", group.GroupID, publication.ReplicaSetVersion, err)
	}
	grant, grantFound, err := owner.authority.CurrentTransitionGrant(group)
	if err != nil || !grantFound {
		return err
	}
	// A promotion witness only authorizes elections for an applied learner.
	// Restart may retain both AddLearner and AddNode after the applied cut;
	// replay the learner first instead of publishing its later witness early.
	if !containsSorted(publication.ConfState.GetLearners(), grant.TargetMember) {
		return owner.authority.ClearDurablePromotion(group)
	}
	proof, found, err := owner.host.DurablePromotion(group, grant.TargetMember)
	if err != nil {
		return err
	}
	if found {
		if err := owner.authority.PublishDurablePromotion(group, proof); err != nil {
			return fmt.Errorf("publish group %x promotion at version %d: %w", group.GroupID, proof.Version, err)
		}
		return nil
	}
	return owner.authority.ClearDurablePromotion(group)
}

func (owner *Owner) handle(request ownerRequest) error {
	reply := ownerReply{}
	switch request.kind {
	case requestProposal:
		owner.handleProposal(request, &reply)
	case requestInbound:
		owner.handleInbound(request, &reply)
	case requestCampaign:
		reply.err = owner.host.RequestCampaign(request.group)
	case requestStatus:
		owner.handleStatus(request, &reply)
	case requestMembership:
		if request.membership.Kind == MembershipTransferLeader {
			err := owner.beginLeaderTransfer(request)
			if errors.Is(err, errOwnerTransferDeferred) {
				return err
			}
			if err == nil {
				// beginLeaderTransfer already replied to a request whose
				// cancellation won before owner admission.
				return nil
			}
			reply.err = err
			break
		}
		reply.err = owner.applyMembership(request.membership)
	case requestReplicaObservation:
		owner.handleReplicaObservation(request, &reply)
	case requestRaftDiagnostics:
		reply.diagnostics, reply.err = owner.observeRaftDiagnostics(request.group)
	case requestReplicaHealthObservation:
		owner.handleReplicaHealthObservation(request, &reply)
	case requestOwnershipTransition:
		if request.ownershipRelease {
			owner.releaseOwnershipQuiesce(request.fence)
			break
		}
		reply.err = owner.applyOwnershipTransition(request.fence, request.data, request.ownershipDrainExpired)
	case requestSplitSourceLeadership, requestSchemaLeadershipTransfer:
		err := owner.beginLeaderTransfer(request)
		if errors.Is(err, errOwnerTransferDeferred) {
			return err
		}
		if err == nil {
			return nil
		}
		reply.err = err
	case requestFenceCommittedSchemaGeneration:
		reply.err = owner.fenceCommittedSchemaGeneration(request)
	case requestSchemaTransition:
		reply.err = owner.applySchemaTransition(request.fence, request.data)
	case requestReplicaRetirement:
		reply.err = owner.retireReplica(request)
	case requestValidateReplicaRetirement:
		reply.err = owner.validateReplicaRetirement(request)
	case requestInstallExecutionGroup:
		reply.err = owner.handleInstallExecutionGroup(request.registryChange, request.install, request.pointReadSlot)
	case requestRemoveExecutionGroup:
		reply.err = owner.handleRemoveExecutionGroup(request.registryChange, request.group, request.install.Identity)
	case requestObserveSchemaTransition:
		_, reply.committed, reply.err = owner.host.ObserveSchemaTransition(
			request.group, request.data,
		)
	case requestQuiesceSchemaGeneration:
		reply.err = owner.quiesceSchemaGeneration(request)
	case requestInstallSchemaGeneration:
		reply.err = owner.installSchemaGeneration(request)
	case requestWakeGroup:
		if wakeHost, ok := owner.host.(wakeGroupHost); ok {
			reply.err = wakeHost.WakeGroup(request.group)
		} else {
			reply.err = owner.host.RequestTick(request.group)
		}
	case requestReadAuthorityValidate:
		owner.handleReadAuthorityValidate(request, &reply)
	case requestReadLinear, requestReadFollower, requestReadTransaction, requestReadRequestLedger,
		requestReadExecutionPin, requestReadRouteGate:
		if handled, err := owner.handleRead(request, &reply); handled {
			return err
		}
	default:
		reply.err = ErrInvalidOwner
	}
	if readIngressCandidate(request) && request.read.delivery != nil {
		if !owner.settleReadDelivery(request.read.delivery, reply) && reply.read.generation != nil {
			reply.read.generation.release()
		}
	} else {
		request.reply.send(reply)
	}
	return reply.err
}

func (owner *Owner) handleInbound(request ownerRequest, reply *ownerReply) {
	release := request.inbound.ControlRelease()
	if request.inbound.Group != request.group || inboundPayloadCount(request.inbound) != 1 {
		reply.err = ErrInvalidOwner
	} else if member, found := owner.members.get(request.group); found &&
		member.generation.isQuiescing() {
		// The authenticated transport has already transferred ownership.
		// Deliberately discard ordinary Raft traffic while the committed
		// schema transition drains the old runtime generation. Raft repairs
		// this bounded packet loss after installation; admitting it would let
		// peer heartbeats keep quiescence permanently busy.
		reply.err = nil
	} else if request.inbound.Message != nil {
		if host, ok := owner.host.(recyclingHeartbeatHost); ok && release != nil {
			reply.err = host.AdoptRecyclableHeartbeat(request.group, request.inbound.Message, request.inbound.Quiescence, release)
		} else if marked, ok := owner.host.(markedMessageHost); ok && request.inbound.Quiescence.Present() {
			reply.err = marked.AdoptMarkedMessage(request.group, request.inbound.Message, request.inbound.Quiescence)
		} else {
			reply.err = owner.host.AdoptMessage(request.group, request.inbound.Message)
		}
		if reply.err == nil {
			release = nil
		}
	} else if authorityHost, ok := owner.host.(authenticatedAuthorityInboundHost); ok &&
		request.inbound.From != 0 {
		reply.err = authorityHost.AdoptAuthenticatedAuthorityMessage(
			request.group, request.inbound.From, request.inbound.Authority,
		)
		if errors.Is(reply.err, raftauthority.ErrPolicyDisabled) {
			reply.err = nil
		}
	} else if authorityHost, ok := owner.host.(authorityInboundHost); !ok {
		// The authority protocol is opt-in. A correctly authenticated control
		// frame is safely discarded when this owner still uses ReadIndex.
		reply.err = nil
	} else {
		reply.err = authorityHost.AdoptAuthorityMessage(request.group, request.inbound.Authority)
		if errors.Is(reply.err, raftauthority.ErrPolicyDisabled) {
			reply.err = nil
		}
	}
	if release != nil {
		release()
	}
	if request.dropTransient && isTransientInboundAdoptError(reply.err) {
		owner.inboundDropped.Add(1)
		reply.err = nil
	}
}

func (owner *Owner) handleStatus(request ownerRequest, reply *ownerReply) {
	member, found := owner.members.get(request.group)
	if !found {
		reply.err = multiraft.ErrGroupNotFound
		return
	}
	reply.state.Identity = member.identity
	reply.state.Command = member.command
	reply.state.Status, reply.err = owner.host.Status(request.group)
	if reply.err != nil {
		return
	}
	publication, publicationErr := owner.host.Publication(request.group)
	reply.err = publicationErr
	if publicationErr == nil && publication.ReplicaSetVersion != 0 {
		// A probe is the source of the caller's next serving fence. Read the
		// same durable publication metadata as a full snapshot, but do not
		// acquire table generations or rescan the hidden state image.
		// Runtime retains the pending-result-settlement fence around this cut.
		fence, fenceErr := owner.host.SnapshotAuthorizationFence(request.group)
		reply.err = fenceErr
		if fenceErr == nil {
			reply.err = owner.syncCommandFenceFromSnapshot(request.group, publication, fence)
			if m, ok := owner.members.get(request.group); ok {
				reply.state.Command = m.command
			}
		}
	}
}

func (owner *Owner) handleReplicaObservation(request ownerRequest, reply *ownerReply) {
	if request.targetMember == 0 {
		reply.err = ErrInvalidOwner
		return
	}
	member, found := owner.members.get(request.group)
	if !found {
		reply.err = multiraft.ErrGroupNotFound
		return
	}
	reply.observation.Identity = member.identity
	reply.observation.Status, reply.err = owner.host.Status(request.group)
	if reply.err == nil {
		reply.observation.Publication, reply.err = owner.host.Publication(request.group)
	}
	if reply.err == nil {
		reply.observation.TargetProgress, reply.observation.ProgressFound, reply.err =
			owner.host.Progress(request.group, request.targetMember)
	}
	if reply.err == nil {
		reply.observation.State, reply.err = owner.host.SnapshotState(request.group)
	}
	if reply.err == nil {
		certificate, certificateErr := owner.host.SnapshotBaseCertificate(request.group)
		if certificateErr != nil && !errors.Is(certificateErr, replicatedstate.ErrSnapshotBase) {
			reply.err = certificateErr
		} else if certificate.Digest == reply.observation.State.SnapshotBaseDigest &&
			stateMatchesReplicaGroup(certificate.Manifest.State, request.group) &&
			certificate.Manifest.State.ConfState != nil &&
			containsSorted(certificate.Manifest.State.ConfState.GetLearners(), request.targetMember) &&
			!containsSorted(certificate.Manifest.State.ConfState.GetVoters(), request.targetMember) {
			reply.observation.SnapshotBase = &certificate
		}
	}
	if reply.err == nil {
		reply.err = owner.syncCommandFenceFromState(request.group, reply.observation)
	}
}

func (owner *Owner) handleReplicaHealthObservation(request ownerRequest, reply *ownerReply) {
	if request.group == (raftmember.GroupKey{}) || request.targetMember == 0 {
		reply.err = ErrInvalidOwner
		return
	}
	member, found := owner.members.get(request.group)
	if !found {
		reply.err = multiraft.ErrGroupNotFound
		return
	}
	if member.identity.MemberID != request.targetMember {
		reply.err = ErrServingFence
		return
	}
	reply.health.Identity = member.identity
	reply.health.Status, reply.err = owner.host.Status(request.group)
	if reply.err == nil {
		reply.health.Publication, reply.err = owner.host.Publication(request.group)
	}
	if reply.err == nil {
		fence, fenceErr := owner.host.SnapshotAuthorizationFence(request.group)
		reply.err = fenceErr
		if fenceErr == nil && !validReplicaHealthObservation(
			request.group, member.identity, reply.health.Status, reply.health.Publication, fence,
		) {
			reply.err = ErrServingFence
		}
		if reply.err == nil {
			reply.err = owner.syncCommandFenceFromSnapshot(
				request.group, reply.health.Publication, fence,
			)
		}
	}
}
