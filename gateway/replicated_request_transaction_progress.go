package gateway

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

type durableDistributedProgress struct {
	held      []heldParticipant
	runner    *DurableRequestDistributedRunner
	execution DurableRequestTypedExecutionContext
	authority DurableRequestTerminalAuthority
	next      uint64
	ordinal   uint64
	state     durableDistributedState
	encoder   replicatedTransactionCommandEncoder
	// pinHold keeps the request's lease renewed while waves run.
	pinHold *DurableRequestPinHold
	// nextObservation is the head and build state the previous wave's
	// verified cleanup left for the next ordinal.
	nextObservation *DurableRequestPayloadObservation
	// beginWall is the transaction's begin wall: the one its coordinator
	// begin carried, from the staged wave or the recovered coordinator.
	// Every participant stage and abort fence carries the same wall, so a
	// fence never names a begin below its target's and a rebuilt wave keeps
	// its staged bytes.
	beginWall int64
}

func (progress *durableDistributedProgress) prepare(
	ctx context.Context,
	coordinator DurableRequestLogicalTarget,
	coordinatorRoute ReplicatedRoute,
) error {
	if err := progress.execution.Targets.Reset(); err != nil {
		return err
	}
	var ordinal, index uint64
	for progress.execution.Targets.Next() {
		logical := progress.execution.Targets.Current()
		if ordinal == uint64(progress.execution.Recipe.Identity.CoordinatorOrdinal) {
			ordinal++
			continue
		}
		first := progress.holdForBatch(index, progress.execution.Recipe.TargetCount-1)
		index++
		if progress.ordinal < progress.next {
			if !first {
				progress.ordinal++
			}
			ordinal++
			continue
		}
		route, _, err := progress.resolve(ctx, logical)
		if err != nil {
			return err
		}
		control := distributedtxn.ReplicatedCommand{
			Role:        distributedtxn.ReplicatedRoleTarget,
			Operation:   distributedtxn.ReplicatedStagePrepareTarget,
			ID:          progress.execution.Recipe.Identity.ID,
			PayloadKind: distributedtxn.ReplicatedPayloadTargetStage,
			BeginWall:   progress.beginWall,
			Target:      progress.targetStage(logical, coordinatorRoute, uint32(ordinal)),
		}
		if first {
			progress.holdParticipant(logical, control)
			ordinal++
			continue
		}
		_, err = progress.command(ctx, logical, route, control, logical.Batches,
			func(code uint32, value replicatedstate.TransactionCompletionResult) error {
				switch code {
				case replicatedstate.ResultApplied:
					return progress.state.notePrepare(value.Timestamp)
				case replicatedstate.ResultIndexConflict, replicatedstate.ResultWrongShard,
					replicatedstate.ResultTransactionReclaimed:
					// A wrong-shard vote is a group that no longer owns the
					// wave's keys: a split moved them to a child after the wave
					// was sealed. The group kept only a vote witness and wrote
					// nothing, so the request takes the abort branch. A
					// reclaimed refusal is a group that reclaimed controls newer
					// than this begin: it recorded nothing and votes no, and the
					// refusal is kept so the statement re-plans under a new begin.
					if code == replicatedstate.ResultTransactionReclaimed {
						progress.state.recordRefusal(code)
						return nil
					}
					progress.state.conflict = true
					return nil
				default:
					if replicatedstate.ResultDataRefusal(code) {
						progress.state.recordRefusal(code)
						return nil
					}
					return durableRequestParticipantRefusal(code)
				}
			}, false)
		if err != nil {
			return err
		}
		ordinal++
	}
	return errors.Join(progress.execution.Targets.Err())
}

const recoverPreparedPrefixWindow = 32

// A recovery window retains only scratch capacity between scans. No
// routes, authorization context or target records survive a handoff.
type preparedPrefixProbe struct {
	route    ReplicatedRoute
	replicas [ServingReplicaCount]ReplicatedEndpoint
	result   ReplicatedTransactionRecoveryResult
	err      error
}
type preparedPrefixScan struct {
	ctx     context.Context
	reader  durableDistributedRecoveryReader
	request replicatedstate.TransactionRecoveryReadRequest
	probes  []preparedPrefixProbe
	wg      sync.WaitGroup
}

var preparedPrefixScans memlife.Pool[preparedPrefixScan]

func (s *preparedPrefixScan) release() {
	s.probes = memlife.ResetSlice(s.probes[:cap(s.probes)], recoverPreparedPrefixWindow)
	s.ctx, s.reader = nil, nil
	s.request = replicatedstate.TransactionRecoveryReadRequest{}
	preparedPrefixScans.Put(s)
}

func (s *preparedPrefixScan) probe(i int) {
	p := &s.probes[i]
	p.result, p.err = s.reader.ReadTransactionRecovery(s.ctx, p.route, s.request)
	s.wg.Done()
}

func (progress *durableDistributedProgress) recoverPreparedPrefix(
	ctx context.Context,
	manifestCommands uint64,
) error {
	if progress.runner.recovery == nil {
		return ErrDurableRequestUnresolved
	}
	completed := min((progress.next-manifestCommands)*participantWidth(progress.execution.Recipe.Contract), progress.execution.Recipe.TargetCount-1)
	if completed == 0 {
		return nil
	}
	if err := progress.execution.Targets.Reset(); err != nil {
		return err
	}
	windowCap := int(min(completed, recoverPreparedPrefixWindow))
	scan := preparedPrefixScans.Get()
	defer scan.release()
	scan.ctx, scan.reader = ctx, progress.runner.recovery
	if cap(scan.probes) < windowCap {
		scan.probes = make([]preparedPrefixProbe, 0, windowCap)
	}
	scan.request = replicatedstate.TransactionRecoveryReadRequest{
		Kind:           replicatedstate.TransactionRecoveryLookupTarget,
		ID:             progress.execution.Recipe.Identity.ID,
		MinimumApplied: 1,
		MaxRows:        1,
		MaxBytes:       replicatedstate.TransactionRecoverySummaryBytes,
	}
	flushWindow := func() error {
		n := len(scan.probes)
		if n == 0 {
			return nil
		}
		scan.wg.Add(n)
		if n == 1 {
			scan.probe(0)
		} else {
			leaveShared := enterSharedContext(ctx)
			for i := 1; i < n; i++ {
				go scan.probe(i)
			}
			scan.probe(0)
			scan.wg.Wait()
			leaveShared()
		}
		outcomes := scan.probes
		for i := range n {
			if outcomes[i].err != nil {
				return outcomes[i].err
			}
			result := outcomes[i].result
			if len(result.Records) == 0 {
				progress.state.conflict = true
			} else if len(result.Records) != 1 || result.Records[0].ID != progress.execution.Recipe.Identity.ID ||
				result.Records[0].Role != distributedtxn.ReplicatedRoleTarget {
				return ErrDurableRequestConflict
			} else {
				switch distributedtxn.TargetState(result.Records[0].State) {
				case distributedtxn.TargetPrepared:
					if err := progress.state.notePrepare(result.Records[0].PrepareTimestamp); err != nil {
						return err
					}
				case distributedtxn.TargetReleased:
					// A fused prepare conflict (ResultIndexConflict) persists a
					// compact TargetReleased witness (rev=3), and a partial abort
					// may already have released a target. Preserve the abort
					// branch so decide() aborts the coordinator and finish()
					// unlocks earlier prepared targets.
					progress.state.conflict = true
				default:
					return ErrDurableRequestConflict
				}
			}
		}
		scan.probes = scan.probes[:0]
		return nil
	}
	var ordinal, checked uint64
	for progress.execution.Targets.Next() && checked < completed {
		logical := progress.execution.Targets.Current()
		if ordinal == uint64(progress.execution.Recipe.Identity.CoordinatorOrdinal) {
			ordinal++
			continue
		}
		route, _, err := progress.resolve(ctx, logical)
		if err != nil {
			if flushErr := flushWindow(); flushErr != nil {
				return flushErr
			}
			return err
		}
		i := len(scan.probes)
		scan.probes = scan.probes[:i+1]
		probe := &scan.probes[i]
		route.Distribution = distribution.DistributionName(strings.Clone(string(route.Distribution)))
		route.Shard = distribution.ShardID(strings.Clone(string(route.Shard)))
		route.Replicas = append(probe.replicas[:0], route.Replicas...)
		probe.route = route
		checked++
		ordinal++
		if len(scan.probes) == windowCap {
			if err = flushWindow(); err != nil {
				return err
			}
		}
	}
	if err := flushWindow(); err != nil {
		return err
	}
	if err := progress.execution.Targets.Err(); err != nil {
		return err
	}
	if checked != completed {
		return ErrDurableRequestConflict
	}
	return nil
}

func (progress *durableDistributedProgress) decide(
	ctx context.Context,
	coordinator DurableRequestLogicalTarget,
	route ReplicatedRoute,
	decisionRevision uint64,
) error {
	operation := distributedtxn.ReplicatedCommitCoordinator
	branch := durableDistributedCommitted
	if progress.state.conflict {
		operation, branch = distributedtxn.ReplicatedAbortCoordinator, durableDistributedAborted
	}
	control := distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: operation,
		ID: progress.execution.Recipe.Identity.ID, ExpectedRevision: decisionRevision,
		PayloadKind: distributedtxn.ReplicatedPayloadNone,
	}
	if progress.state.refusedBegin != 0 {
		if branch != durableDistributedAborted {
			return ErrDurableRequestConflict
		}
		// No coordinator exists: the abort settles below the floor.
		control.BeginWall = progress.state.refusedBegin
	}
	if branch == durableDistributedCommitted {
		// Only replicated prepare timestamps feed the decision, the same set
		// on the first attempt and on any recovery, so a rebuilt decision has
		// identical bytes. The coordinator group adds its own participant's.
		control.CommitTimestamp = progress.state.prepareMax
	}
	_, err := progress.command(ctx, coordinator, route, control, nil,
		func(code uint32, value replicatedstate.TransactionCompletionResult) error {
			if code != replicatedstate.ResultApplied {
				return durableRequestParticipantRefusal(code)
			}
			if branch == durableDistributedCommitted {
				if err := progress.state.noteCommit(value.Timestamp); err != nil {
					return err
				}
			}
			progress.state.branch = branch
			return nil
		}, false)
	return err
}

func (progress *durableDistributedProgress) finish(
	ctx context.Context,
	_ DurableRequestLogicalTarget,
	coordinatorRoute ReplicatedRoute,
) error {
	if progress.state.branch == durableDistributedUndecided {
		return ErrDurableRequestConflict
	}
	if err := progress.execution.Targets.Reset(); err != nil {
		return err
	}
	wavesPerTarget := uint64(1)
	if progress.state.branch == durableDistributedAborted {
		wavesPerTarget = 2
	}
	var ordinal uint32
	for progress.execution.Targets.Next() {
		logical := progress.execution.Targets.Current()
		first := progress.state.branch == durableDistributedCommitted && progress.holdForBatch(uint64(ordinal), progress.execution.Recipe.TargetCount)
		if progress.ordinal+wavesPerTarget <= progress.next {
			if !first {
				progress.ordinal += wavesPerTarget
			}
			ordinal++
			continue
		}
		route, _, err := progress.resolve(ctx, logical)
		if err != nil {
			return err
		}
		if progress.state.branch == durableDistributedAborted {
			fence := distributedtxn.ReplicatedCommand{
				Role:      distributedtxn.ReplicatedRoleTarget,
				Operation: distributedtxn.ReplicatedAbortReleaseTarget,
				ID:        progress.execution.Recipe.Identity.ID, ExpectedRevision: 0,
				PayloadKind: distributedtxn.ReplicatedPayloadTargetStage,
				BeginWall:   progress.beginWall,
				Target: distributedtxn.TransactionTargetStage{
					CoordinatorGroup:            distributedtxn.ID(coordinatorRoute.Group.GroupID),
					CoordinatorShardIncarnation: distributedtxn.ID(coordinatorRoute.Group.ShardIncarnation),
					CoordinatorAllocation:       coordinatorRoute.AllocationGeneration,
					MutationDigest:              logical.MutationDigest, TargetOrdinal: ordinal,
				},
			}
			if _, err = progress.command(ctx, logical, route, fence, nil,
				func(code uint32, _ replicatedstate.TransactionCompletionResult) error {
					if code != replicatedstate.ResultApplied && code != replicatedstate.ResultTransactionConflict {
						return durableRequestParticipantRefusal(code)
					}
					return nil
				}, false); err != nil {
				return err
			}
		}
		operation := distributedtxn.ReplicatedApplyReleaseTarget
		if progress.state.branch == durableDistributedAborted {
			operation = distributedtxn.ReplicatedAbortReleaseTarget
		}
		release := distributedtxn.ReplicatedCommand{
			Role: distributedtxn.ReplicatedRoleTarget, Operation: operation,
			ID: progress.execution.Recipe.Identity.ID, ExpectedRevision: 2,
			PayloadKind: distributedtxn.ReplicatedPayloadNone,
		}
		if progress.state.branch == durableDistributedAborted {
			// A fence below the target group's floor settled without a
			// witness, leaving no target to release. The release carries the
			// begin, so the group settles it the same way instead of
			// answering a conflict it can retain no completion for.
			release.BeginWall = progress.beginWall
		}
		if progress.state.branch == durableDistributedCommitted {
			// A multi-group commit never publishes without the decision's
			// timestamp.
			if progress.state.commitTS.IsEmpty() {
				return ErrDurableRequestConflict
			}
			release.CommitTimestamp = progress.state.commitTS
		}
		if first {
			logical.Batches = nil
			progress.holdParticipant(logical, release)
			ordinal++
			continue
		}
		if _, err = progress.command(ctx, logical, route, release, nil,
			func(code uint32, value replicatedstate.TransactionCompletionResult) error {
				accepted := code == replicatedstate.ResultApplied ||
					progress.state.branch == durableDistributedAborted && code == replicatedstate.ResultTransactionConflict
				if !accepted {
					return durableRequestParticipantRefusal(code)
				}
				if progress.state.branch == durableDistributedCommitted {
					if !value.AffectedRowsValid || value.AffectedRows > math.MaxInt64-progress.state.affected ||
						value.Timestamp != progress.state.commitTS {
						return ErrReplicatedTransaction
					}
					progress.state.affected += value.AffectedRows
				}
				return nil
			}, false); err != nil {
			return err
		}
		ordinal++
	}
	return errors.Join(progress.execution.Targets.Err())
}

func (progress *durableDistributedProgress) retire(
	ctx context.Context,
	coordinator DurableRequestLogicalTarget,
	route ReplicatedRoute,
	decisionRevision uint64,
) error {
	var storage [distributedtxn.ReplicatedRetirementSummaryBytes]byte
	summary := distributedtxn.ReplicatedRetirementSummary{}
	if progress.state.branch == durableDistributedCommitted {
		summary.AffectedRows, summary.AffectedRowsValid = progress.state.affected, true
	}
	payload, err := distributedtxn.AppendReplicatedRetirementSummary(storage[:0], summary)
	if err != nil {
		return err
	}
	control := distributedtxn.ReplicatedCommand{
		Role:      distributedtxn.ReplicatedRoleCoordinator,
		Operation: distributedtxn.ReplicatedRetireCoordinator,
		ID:        progress.execution.Recipe.Identity.ID, ExpectedRevision: decisionRevision + 1,
		PayloadKind: distributedtxn.ReplicatedPayloadRetirement, Payload: payload,
		BeginWall: progress.state.refusedBegin,
	}
	_, err = progress.command(ctx, coordinator, route, control, nil,
		func(code uint32, value replicatedstate.TransactionCompletionResult) error {
			if code != replicatedstate.ResultApplied {
				return durableRequestParticipantRefusal(code)
			}
			if value.AffectedRowsValid != summary.AffectedRowsValid || value.AffectedRows != summary.AffectedRows {
				return ErrReplicatedTransaction
			}
			if summary.AffectedRowsValid {
				return progress.state.noteCommit(value.Timestamp)
			}
			return nil
		}, true)
	return err
}

func (progress *durableDistributedProgress) result() ([]byte, error) {
	committed := progress.state.branch == durableDistributedCommitted
	var commitTS hlc.Timestamp
	if committed {
		if progress.state.commitTS.IsEmpty() {
			return nil, ErrDurableRequestConflict
		}
		commitTS = progress.state.commitTS
	}
	transition := progress.execution.Recipe.Contract.AbortTransitionTag
	stateDigest := progress.execution.Recipe.Contract.AbortTerminalStateDigest
	if committed {
		transition = progress.execution.Recipe.Contract.CommitTransitionTag
		stateDigest = progress.execution.Recipe.Contract.CommitTerminalStateDigest
	}
	return AppendDurableRequestResult(nil, DurableRequestResult{
		Committed: committed, AffectedRows: progress.state.affected,
		Transaction:       progress.execution.Recipe.Identity.ID,
		CatalogGeneration: progress.execution.Recipe.CatalogGeneration,
		ShardsFanned:      progress.execution.Recipe.TargetCount,
		TransitionTag:     transition, TerminalStateDigest: stateDigest,
		TerminalContractDigest:  progress.execution.Recipe.Contract.TerminalContractDigest,
		RetirementWitnessDigest: progress.execution.Recipe.Contract.RetirementWitnessDigest,
		CommitTimestamp:         commitTS,
	})
}
