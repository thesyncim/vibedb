package multiraft

import (
	"errors"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// RunOne performs at most one Ready lifecycle operation, consumes one queued
// non-proposal input, or admits one bounded prefix of currently queued normal
// proposals. It never waits for a proposal to join a batch: the group's next
// scheduler turn captures Ready. Only explicitly runnable groups are visited,
// in persistent FIFO round-robin order; idle groups consume no scheduler
// scans. A group blocked by outbox capacity does not prevent another group
// from progressing.
func (host *Host) RunOne() (Progress, bool, error) {
	return host.runOneForLane(nil)
}

func (host *Host) runOneForLane(lane *executionLane) (Progress, bool, error) {
	if host == nil || host.closed {
		return Progress{}, false, ErrHostClosed
	}
	count := host.runnableLen()
	if count == 0 {
		return Progress{}, false, nil
	}
	blockedOutbox := false
	for range count {
		group := host.popRunnable()
		if group == nil || group.runtime == nil || group.failure != nil || group.retiring ||
			group.schemaQuiesced {
			continue
		}
		slot := group.readAuthoritySlot
		if lane != nil && slot != nil && slot.Load() != nil {
			slot.Store(nil)
		}
		progress, done, outboxFull, cont, err := host.runRunnableGroup(group)
		if lane != nil {
			if lane.host.snapshotRev != lane.readAuthorityRev {
				lane.syncReadAuthorityTableLocked()
			} else if slot != nil {
				lane.storeReadAuthoritySlotLocked(group, slot)
			}
		}
		if outboxFull {
			blockedOutbox = true
		}
		if cont {
			continue
		}
		return progress, done, err
	}
	if blockedOutbox {
		return Progress{}, false, ErrOutboxFull
	}
	return Progress{}, false, nil
}

func (host *Host) runRunnableGroup(group *groupState) (progress Progress, done, outboxFull, cont bool, err error) {
	if err := host.drainAuthorityOutbound(group); err != nil {
		if errors.Is(err, ErrOutboxFull) {
			host.wake(group)
			return Progress{}, false, true, true, nil
		}
		return Progress{Group: group.key, Kind: ProgressMessage}, true, false, false, err
	}
	lateJoinQueued := 0
	lateJoinMissed := false
	if !group.lateJoinUsed {
		if windowRuntime, ok := group.runtime.(proposalWindowRuntime); ok {
			windowOpen, remainingEntries, remainingBytes := windowRuntime.NormalProposalWindow()
			if windowOpen && group.proposals.len() != 0 {
				lateJoinQueued = group.proposals.len()
				if next, present := host.nextInputClass(group); present && next == inputProposal {
					remainingEntries = min(remainingEntries, raftmodel.MaxProposalBatchEntries)
					remainingBytes = min(remainingBytes, raftmodel.MaxProposalBatchBytes)
					progress, consumed, inputErr := host.runInputBounded(
						group, remainingEntries, remainingBytes, true,
					)
					if consumed {
						group.lateJoinUsed = true
						progress.LateJoinQueued = lateJoinQueued
						progress.LateJoinUsed = true
						progress.LateJoinEntries = progress.ProposalCount
						if errors.Is(inputErr, raftmember.ErrRuntimeFailed) || errors.Is(inputErr, raftmember.ErrRuntimeClosed) {
							group.failure = inputErr
							progress.Kind = ProgressFault
							host.purgeGroup(group)
						} else {
							if progress.Kind != ProgressProposal {
								host.observeTrackedLeadership(group)
							}
							host.wake(group)
						}
						return progress, true, false, false, inputErr
					}
					// A queued proposal that cannot fit the remaining bounded
					// window still consumes this one opportunity. Capture the
					// existing Ready in this Host turn without retrying the same
					// prefix indefinitely.
					group.lateJoinUsed = true
					lateJoinMissed = true
				}
				// A message, tick, or campaign is the next input class. Ready
				// capture therefore wins and closes the normal-proposal window.
				lateJoinMissed = true
			}
		}
	}
	host.readyGroup = group
	ready, err := group.runtime.DriveReady(&host.ready, host.readySend, host.settle)
	host.readyGroup = nil
	if err != nil {
		if errors.Is(err, ErrOutboxFull) {
			host.wake(group)
			return Progress{}, false, true, true, nil
		}
		if failure := group.runtime.Failure(); failure != nil ||
			errors.Is(err, raftmember.ErrRuntimeFailed) || errors.Is(err, raftmember.ErrRuntimeClosed) {
			if failure != nil {
				group.failure = failure
			} else {
				group.failure = err
			}
			host.purgeGroup(group)
			progress := Progress{Group: group.key, Kind: ProgressFault}
			host.observeCommitProgress(group, &progress)
			return progress, true, false, false, err
		}
		// Persistence and other nonterminal boundary errors retain their exact
		// Runtime phase. Re-wake the group so an explicit later RunOne can retry.
		host.wake(group)
		return Progress{Group: group.key, Kind: ProgressReady}, false, false, false, err
	}
	host.refreshTrackedPending(group)
	verifiedLeaderTerm, leaderVerified := host.observeTrackedLeadership(group)
	if ready.Progressed() {
		// Only the capture step closes the current normal-proposal window. A
		// pipelined Runtime may first drain a retained outbound message or
		// apply step while the Ready remains uncaptured; keep the marker through
		// those lifecycle turns so the next proposal cannot join twice.
		if ready.Kind == raftmember.DriveCaptured ||
			ready.Kind == raftmember.DriveReadStatesFinished {
			group.lateJoinUsed = false
		}
		host.wake(group)
		progress := Progress{
			Group: group.key, Kind: ProgressReady, ReadyKind: ready.Kind,
			CapturedProposalCount: ready.ProposalCount,
			CapturedProposalBytes: ready.ProposalBytes,
			LateJoinQueued:        lateJoinQueued, LateJoinMissed: lateJoinMissed,
			AppliedCount: ready.Applied.Len(), AppliedFirst: ready.Applied.FirstIndex(),
			AppliedLast:  ready.Applied.LastIndex(),
			ReadOutcomes: ready.ReadOutcomes,
		}
		host.observeCommitProgress(group, &progress)
		if len(ready.ReadOutcomes) != 0 {
			if len(ready.ReadOutcomes) >= group.idleReadIndexPending {
				group.idleReadIndexPending = 0
			} else {
				group.idleReadIndexPending -= len(ready.ReadOutcomes)
			}
			host.recordActivity(group)
		} else if ready.Applied.Len() != 0 || ready.ProposalCount != 0 ||
			progress.CommitAdvancements != 0 || progress.CommittedEntries != 0 {
			host.recordActivity(group)
		}
		return progress, true, false, false, nil
	}
	if group.lateJoinUsed {
		// A late-join admission owns the next lifecycle turn even when an
		// asynchronous Runtime has not exposed CaptureReady yet. Do not
		// consume another proposal through the ordinary input path.
		host.wake(group)
		return Progress{}, false, false, false, nil
	}

	progress, consumed, inputErr := host.runInputWithPreflight(group, verifiedLeaderTerm, leaderVerified)
	if !consumed {
		host.maybeEnterIdleQuiescence(group)
		return Progress{}, false, false, true, nil
	}
	if errors.Is(inputErr, raftmember.ErrRuntimeFailed) || errors.Is(inputErr, raftmember.ErrRuntimeClosed) {
		group.failure = inputErr
		progress.Kind = ProgressFault
		host.purgeGroup(group)
	} else {
		if progress.Kind != ProgressProposal {
			host.observeTrackedLeadership(group)
		}
		host.wake(group)
	}
	return progress, true, false, false, inputErr
}

// settleNoLocalWaiters is the Host's explicit settlement sink while this
// package remains non-serving. Host exposes no API that can register a local
// command waiter, so validating and acknowledging the whole applied range is
// sufficient. A serving layer must replace this sink with its waiter registry.
func settleNoLocalWaiters(batch raftmember.AppliedBatch) error {
	if batch.Len() <= 0 || batch.FirstIndex() == 0 ||
		batch.LastIndex() < batch.FirstIndex() ||
		batch.FinalPublication().Applied != batch.LastIndex() {
		return errors.New("multiraft: invalid applied result range")
	}
	for index := 0; index < batch.Len(); index++ {
		entry, ok := batch.Entry(index)
		if !ok || entry.Meta.Index != batch.FirstIndex()+uint64(index) {
			return errors.New("multiraft: invalid applied result entry")
		}
	}
	return nil
}

func (host *Host) settleOwnedBatch(batch raftmember.AppliedBatch) error {
	if host == nil {
		return ErrSourceOwnerMismatch
	}
	group := host.readyGroup
	if group == nil || group.runtime == nil || group.retiring ||
		host.serving.Settle == nil || !group.sourceClaimed ||
		group.sourceOwner == (raftmember.AppliedSourceOwner{}) ||
		group.sourceToken.RegistryID == 0 || group.sourceToken.OwnerEpoch == 0 ||
		batch.Source().Owner() != group.sourceOwner || batch.Group() != group.key {
		return ErrSourceOwnerMismatch
	}
	return host.serving.Settle(group.sourceOwner, group.sourceToken, batch)
}

func (host *Host) finishTrackedProposal(
	group *groupState,
	proposal queuedProposal,
	cause error,
) {
	if host == nil || group == nil || !proposal.tracked || host.serving.Proposals == nil {
		return
	}
	host.serving.Proposals(ProposalAdmission{
		Group:       group.key,
		SourceOwner: group.sourceOwner, SourceToken: group.sourceToken,
		Token: proposal.token, Admitted: cause == nil, Cause: cause,
	})
}

func (host *Host) finishTrackedGroup(
	group *groupState,
	reason ProposalGroupTerminationReason,
) {
	if host == nil || group == nil || host.serving.ProposalGroups == nil {
		return
	}
	host.serving.ProposalGroups(ProposalGroupTermination{
		Group:       group.key,
		SourceOwner: group.sourceOwner, SourceToken: group.sourceToken, Reason: reason,
	})
	group.trackedLeaderTerm = 0
}

func (host *Host) refreshTrackedPending(group *groupState) {
	if host == nil || group == nil || group.trackedLeaderTerm == 0 ||
		host.serving.ProposalPending == nil {
		return
	}
	if !host.serving.ProposalPending(group.sourceOwner, group.sourceToken) {
		group.trackedLeaderTerm = 0
	}
}

func (host *Host) observeTrackedLeadership(group *groupState) (uint64, bool) {
	if host == nil || group == nil || group.runtime == nil ||
		group.trackedLeaderTerm == 0 || host.serving.ProposalGroups == nil {
		return 0, false
	}
	status, err := group.runtime.Status()
	if err != nil || status.MemberID != group.memberID ||
		status.LeaderID != group.memberID || status.RaftState != raft.StateLeader ||
		status.Term != group.trackedLeaderTerm {
		host.finishTrackedGroup(group, ProposalGroupLeadershipLost)
		return 0, false
	}
	return status.Term, true
}

func (host *Host) preflightTrackedProposal(group *groupState) (uint64, error) {
	if group == nil || group.runtime == nil {
		return 0, ErrGroupNotFound
	}
	status, err := group.runtime.Status()
	if err != nil {
		if group.trackedLeaderTerm != 0 {
			host.finishTrackedGroup(group, ProposalGroupLeadershipLost)
		}
		return 0, err
	}
	if group.trackedLeaderTerm != 0 &&
		(status.MemberID != group.memberID || status.LeaderID != group.memberID ||
			status.RaftState != raft.StateLeader || status.Term != group.trackedLeaderTerm) {
		host.finishTrackedGroup(group, ProposalGroupLeadershipLost)
	}
	if status.MemberID != group.memberID || status.LeaderID != group.memberID ||
		status.RaftState != raft.StateLeader || status.Term == 0 {
		return 0, raftmodel.ErrNotLeader
	}
	return status.Term, nil
}

func (host *Host) purgeGroup(group *groupState) {
	if group == nil {
		return
	}
	host.snapshotRev++
	for {
		proposal, ok := group.proposals.pop()
		if !ok {
			break
		}
		host.finishTrackedProposal(group, proposal, ErrGroupFaulted)
	}
	group.proposals.clear()
	host.finishTrackedGroup(group, ProposalGroupFaulted)
	host.queueItems -= group.items
	host.queueBytes -= group.bytes
	group.messages.clear()
	group.ticks = 0
	group.campaigns = 0
	group.items = 0
	group.bytes = 0
	group.runnable = false
	group.idleTicks = 0
	group.idleReadIndexPending = 0
	group.idleReadIndexTerm = 0
	group.idleReadIndexLeader = 0
	host.removeFromActive(group)
	if group.idleQuiescent {
		clearQuiescenceAgreement(group)
		group.idleQuiescent = false
		if host.quiescentGroups > 0 {
			host.quiescentGroups--
		}
	}
}

func (host *Host) runInput(group *groupState) (result Progress, consumed bool, resultErr error) {
	return host.runInputBounded(
		group, raftmodel.MaxProposalBatchEntries, raftmodel.MaxProposalBatchBytes, false,
	)
}

func (host *Host) runInputWithPreflight(
	group *groupState,
	verifiedLeaderTerm uint64,
	leaderVerified bool,
) (result Progress, consumed bool, resultErr error) {
	return host.runInputBoundedWithPreflight(
		group, raftmodel.MaxProposalBatchEntries, raftmodel.MaxProposalBatchBytes, false,
		verifiedLeaderTerm, leaderVerified,
	)
}

func (host *Host) runInputBounded(
	group *groupState,
	proposalLimit int,
	proposalBytesLimit int64,
	enforceProposalCapacity bool,
) (result Progress, consumed bool, resultErr error) {
	return host.runInputBoundedWithPreflight(
		group, proposalLimit, proposalBytesLimit, enforceProposalCapacity, 0, false,
	)
}

func (host *Host) runInputBoundedWithPreflight(
	group *groupState,
	proposalLimit int,
	proposalBytesLimit int64,
	enforceProposalCapacity bool,
	verifiedLeaderTerm uint64,
	leaderVerified bool,
) (result Progress, consumed bool, resultErr error) {
	result, consumed, resultErr = host.runInputBoundedStep(
		group, proposalLimit, proposalBytesLimit, enforceProposalCapacity,
		verifiedLeaderTerm, leaderVerified,
	)
	if consumed {
		host.observeCommitProgress(group, &result)
	}
	return result, consumed, resultErr
}

func (host *Host) runInputBoundedStep(
	group *groupState,
	proposalLimit int,
	proposalBytesLimit int64,
	enforceProposalCapacity bool,
	verifiedLeaderTerm uint64,
	leaderVerified bool,
) (result Progress, consumed bool, resultErr error) {
	for checked := inputClass(0); checked < inputClassCount; checked++ {
		class := (group.nextClass + checked) % inputClassCount
		progress := Progress{Group: group.key}
		switch class {
		case inputMessage:
			item, ok := group.messages.pop()
			if !ok {
				continue
			}
			host.releaseInput(group, item.size)
			group.nextClass = (class + 1) % inputClassCount
			progress.Kind = ProgressMessage
			if item.authority != nil {
				if item.release != nil {
					defer item.release()
				}
				runtime, ok := group.runtime.(authorityRuntime)
				if !ok {
					return progress, true, raftauthority.ErrPolicyDisabled
				}
				var outbound raftmember.OutboundMessage
				var produced bool
				var err error
				if item.authoritySource != 0 {
					if authenticated, ok := group.runtime.(authenticatedAuthorityRuntime); ok {
						outbound, produced, err = authenticated.StepAuthorityMessageFrom(
							item.authoritySource, item.authority,
						)
					} else {
						err = raftauthority.ErrPolicyDisabled
					}
				} else {
					outbound, produced, err = runtime.StepAuthorityMessage(item.authority)
				}
				if errors.Is(err, raftauthority.ErrPolicyDisabled) {
					err = nil
				}
				if err != nil {
					return progress, true, err
				}
				if produced {
					if err := host.enqueueOutbound(group, outbound); err != nil {
						return progress, true, err
					}
				}
				return progress, true, nil
			}
			var stepErr error
			heartbeatResp := item.message != nil && item.message.GetType() == pb.MsgHeartbeatResp
			markedFrom := uint64(0)
			var marker raftmember.QuiescenceMarker
			if item.message != nil && item.message.GetType() == pb.MsgHeartbeat &&
				item.quiescence.Present() &&
				item.quiescence == group.agreement.offered &&
				raftmember.CarriesQuiescence(item.message) {
				marker, markedFrom = item.quiescence, item.message.GetFrom()
			}
			if ownedStepper, ok := group.runtime.(interface{ StepOwnedMessage(*pb.Message) error }); ok {
				stepErr = ownedStepper.StepOwnedMessage(item.message)
			} else {
				stepErr = group.runtime.StepMessage(item.message)
			}
			if item.release != nil {
				item.release()
			}
			if errors.Is(stepErr, raftmember.ErrAuthorityElectionBlocked) {
				// A voter promise intentionally refuses election-bearing
				// messages. The refusal is a benign protocol drop; returning it
				// would put the whole Host into a Ready retry state.
				stepErr = nil
			}
			if heartbeatResp && errors.Is(stepErr, raft.ErrStepPeerNotFound) {
				// A heartbeat response, or a woken follower's probe, from a
				// member the leader no longer tracks is dropped; it must not
				// put the lane into a Ready retry state.
				stepErr = nil
			}
			if stepErr == nil && markedFrom != 0 {
				host.agreeQuiescence(group, marker, markedFrom)
			}
			return progress, true, stepErr
		case inputProposal:
			item, ok := group.proposals.peek()
			if !ok {
				continue
			}
			if gated, ok := group.runtime.(applyGatedRuntime); ok && gated.ApplyGated() {
				continue
			}
			if held, ok := group.runtime.(leaderTransferHoldRuntime); ok && held.LeaderTransferHoldsProposals() {
				continue
			}
			// Adaptive write coalescing: while this group already has an
			// in-flight NodeSubmissionSequencer fdatasync wave, let arriving
			// tracked normal proposals accumulate in group.proposals up to one
			// full multi-entry ProposeBatch (or half the queue budget) instead
			// of fragmenting into 1-entry Ready waves. When the in-flight wave
			// completes, WakePipelined re-wakes this group and drains the full
			// coalesced batch into one ProposeBatch and one fdatasync wave.
			// Single-client traffic has no in-flight submission and is never
			// deferred.
			if !enforceProposalCapacity && item.tracked &&
				group.proposals.len() < raftmodel.MaxProposalBatchEntries &&
				group.bytes < raftmodel.MaxProposalBatchBytes &&
				group.bytes < host.limits.MaxGroupBytes/2 &&
				host.queueBytes < host.limits.MaxQueueBytes/2 {
				if inFlight, ok := group.runtime.(inFlightNodeSubmissionRuntime); ok &&
					inFlight.HasInFlightNodeSubmission() {
					continue
				}
			}
			group.nextClass = (class + 1) % inputClassCount
			progress.Kind = ProgressProposal
			// Real runtimes can place a bounded queue prefix into one local
			// multi-entry MsgProp. This preserves per-command log/result identity
			// while producing one AppendEntries message and one durable Ready cut.
			if batchRuntime, batchCapable := group.runtime.(proposalBatchRuntime); batchCapable {
				available := group.proposals.items[group.proposals.head:]
				var commands [raftmodel.MaxProposalBatchEntries][]byte
				batchEntries := 0
				batchBytes := int64(0)
				for batchEntries < len(available) && batchEntries < len(commands) &&
					batchEntries < proposalLimit {
					candidate := available[batchEntries]
					candidateBytes := int64(len(candidate.data))
					if !candidate.tracked || candidateBytes > proposalBytesLimit-batchBytes {
						break
					}
					commands[batchEntries] = candidate.data
					batchEntries++
					batchBytes += candidateBytes
				}
				if batchEntries >= 2 {
					leaderTerm := verifiedLeaderTerm
					var leadershipErr error
					if !leaderVerified {
						leaderTerm, leadershipErr = host.preflightTrackedProposal(group)
					}
					if leadershipErr == nil {
						if batchRuntime.ProposeBatch(commands[:batchEntries]) == nil {
							for range batchEntries {
								consumed, _ := group.proposals.pop()
								host.releaseInput(group, int64(len(consumed.data)))
								host.finishTrackedProposal(group, consumed, nil)
							}
							progress.ProposalCount = batchEntries
							progress.ProposalBytes = batchBytes
							group.trackedLeaderTerm = leaderTerm
							host.refreshTrackedPending(group)
							return progress, true, nil
						}
						leaderVerified = false
					}
				}
			}
			batchEntries := 0
			batchBytes := int64(0)
			trackedChecked := false
			trackedLeaderTerm := uint64(0)
			var trackedLeadershipErr error
			for batchEntries < proposalLimit {
				dataBytes := int64(len(item.data))
				if batchEntries != 0 && (batchBytes >= proposalBytesLimit ||
					dataBytes > proposalBytesLimit-batchBytes) {
					break
				}
				if batchEntries == 0 && enforceProposalCapacity && dataBytes > proposalBytesLimit {
					break
				}
				consumed, popped := group.proposals.pop()
				if !popped {
					break
				}
				host.releaseInput(group, dataBytes)
				batchEntries++
				batchBytes += dataBytes
				progress.ProposalCount = batchEntries
				progress.ProposalBytes = batchBytes
				if consumed.tracked {
					if !trackedChecked {
						trackedChecked = true
						if leaderVerified {
							trackedLeaderTerm = verifiedLeaderTerm
						} else {
							trackedLeaderTerm, trackedLeadershipErr =
								host.preflightTrackedProposal(group)
						}
					}
					if trackedLeadershipErr != nil {
						host.finishTrackedProposal(group, consumed, trackedLeadershipErr)
						if !errors.Is(trackedLeadershipErr, raftmodel.ErrNotLeader) {
							host.refreshTrackedPending(group)
							return progress, true, trackedLeadershipErr
						}
						if batchBytes >= proposalBytesLimit {
							break
						}
						item, ok = group.proposals.peek()
						if !ok {
							break
						}
						continue
					}
				}
				proposalErr := group.runtime.Propose(consumed.data)
				host.finishTrackedProposal(group, consumed, proposalErr)
				if proposalErr != nil {
					host.refreshTrackedPending(group)
					if errors.Is(proposalErr, nodemem.ErrRaftMemory) {
						// ShareRaft refused only this over-budget proposal before
						// local core admission. Keep the lane unblocked so Ready
						// capture and commit processing drain in-flight memory.
						return progress, true, nil
					}
					return progress, true, proposalErr
				}
				if consumed.tracked {
					group.trackedLeaderTerm = trackedLeaderTerm
				}
				if batchBytes >= proposalBytesLimit {
					break
				}
				item, ok = group.proposals.peek()
				if !ok {
					break
				}
			}
			host.refreshTrackedPending(group)
			return progress, batchEntries != 0, nil
		case inputTick:
			if group.ticks == 0 {
				continue
			}
			group.ticks--
			host.releaseInput(group, 0)
			group.nextClass = (class + 1) % inputClassCount
			progress.Kind = ProgressTick
			tickErr := group.runtime.Tick()
			if errors.Is(tickErr, raftmember.ErrAuthorityElectionBlocked) {
				tickErr = nil
			}
			if tickErr == nil {
				host.noteIdleTick(group)
			}
			return progress, true, tickErr
		case inputCampaign:
			if group.campaigns == 0 {
				continue
			}
			group.campaigns--
			host.releaseInput(group, 0)
			group.nextClass = (class + 1) % inputClassCount
			progress.Kind = ProgressCampaign
			host.recordActivity(group)
			return progress, true, group.runtime.Campaign()
		}
	}
	return Progress{}, false, nil
}

func (host *Host) observeCommitProgress(group *groupState, progress *Progress) {
	if group == nil || progress == nil || group.runtime == nil {
		return
	}
	provider, ok := group.runtime.(commitMetricsRuntime)
	if !ok {
		return
	}
	current := provider.CommitMetrics()
	if current.Advancements >= group.commitMetrics.Advancements {
		progress.CommitAdvancements = current.Advancements - group.commitMetrics.Advancements
	}
	if current.Entries >= group.commitMetrics.Entries {
		progress.CommittedEntries = current.Entries - group.commitMetrics.Entries
	}
	group.commitMetrics = current
}
