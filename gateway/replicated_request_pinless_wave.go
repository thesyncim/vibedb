package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// runPinlessWave executes one admitted wave without a route-gate pin:
//
//	pending work -> participant command -> continuation (Advance)
//
// The participant command carries its group's schema, ownership, routing and
// membership fences, and the participant state machine refuses it while that
// group's route gate is draining. A prepared transaction therefore holds its
// group's drain by itself, and no wave of a prepared transaction ever waits
// behind a drain. Payload cleanup of a staged wave follows through the
// returned verified head. Reopening the lifecycle rows first makes a call
// after any ambiguous return resume the persisted phase; once Pending exists
// its command bytes are never replaced.
func (runner *DurableRequestLifecycleRunner) runPinlessWave(
	ctx context.Context, wave DurableRequestWave, keyDigest requestledger.Digest,
) (_ DurableRequestWaveResult, failure error) {
	stage := "open rows"
	defer func() {
		if failure != nil {
			failure = fmt.Errorf("gateway: wave %d %s: %w", wave.Ordinal, stage, failure)
		}
	}()
	head, pending, readApplied, err := runner.openWaveRows(ctx, wave, keyDigest)
	if err != nil {
		return DurableRequestWaveResult{}, err
	}
	if head.PinID != wave.PinID || head.RequestDigest == (requestledger.Digest{}) ||
		head.PlanRoot == (requestledger.Digest{}) {
		return DurableRequestWaveResult{}, ErrDurableRequestConflict
	}
	if pending.Revision == 0 && wave.Ordinal != ^uint64(0) && head.NextStepOrdinal == wave.Ordinal+1 {
		stage = "settled observation"
		// A concurrent controller can advance after payload staging. The
		// single continuation observation only proves the last command.
		// Reopen progress to recover both votes and their aggregate cursor.
		if wave.first != nil {
			return DurableRequestWaveResult{}, ErrDurableRequestConflict
		}
		return runner.settledPinlessWave(ctx, wave, head, readApplied)
	}
	if head.NextStepOrdinal != wave.Ordinal {
		return DurableRequestWaveResult{}, ErrDurableRequestConflict
	}
	// The live route must still name the wave's group, with fences that
	// cover the sealed ones, before any of its work becomes durable. The
	// wave is proposed under the route's fences (durableRequestWaveProposal).
	stage = "route"
	route, proposal, err := runner.resolvePersistedRoute(ctx, wave, wave.Command)
	if err != nil {
		return DurableRequestWaveResult{}, err
	}
	var firstRoute ReplicatedRoute
	var firstProposal []byte
	if wave.first != nil {
		firstRoute, firstProposal, err = runner.resolvePersistedRoute(ctx, *wave.first, wave.first.Command)
		if err != nil {
			return DurableRequestWaveResult{}, err
		}
	}
	if pending.Revision == 0 {
		stage = "pending work"
		pending, err = requestledger.NewPendingWave(
			head, wave.Build, head.Revision+1, wave.steps(),
		)
		if err != nil {
			return DurableRequestWaveResult{}, errors.Join(err, ErrDurableRequestConflict)
		}
		result, applyErr := runner.ledger.ApplyCAS(ctx, wave.Home, wave.Key, DurableRequestLifecycleCAS{
			Operation:        requestledger.OperationPutPending,
			ExpectedRevision: head.Revision, Revision: pending.Revision, Pending: pending,
		})
		if applyErr != nil {
			return DurableRequestWaveResult{}, applyErr
		}
		if result.Ledger.ResultCode != replicatedstate.ResultApplied {
			return DurableRequestWaveResult{}, durableRequestLedgerRefusal(result.Ledger.ResultCode)
		}
		head, err = requestledger.InstallPendingWave(head, pending, wave.Build)
		if err != nil {
			return DurableRequestWaveResult{}, errors.Join(err, ErrDurableRequestConflict)
		}
	}

	stage = "participant work"
	var settled ReplicatedResult
	if wave.first == nil {
		settled, err = runner.proposer.Propose(ctx, route, proposal)
	} else {
		var left ReplicatedResult
		left, settled, err = proposeParticipantPair(ctx, runner.proposer, firstRoute, route, firstProposal, proposal)
		if err == nil {
			if !validDurableRequestSettlement(firstProposal, left) {
				return DurableRequestWaveResult{}, ErrDurableRequestConflict
			}
			_, _, err = wave.Settle(firstProposal, left.Completion)
		}
	}
	if err != nil {
		return DurableRequestWaveResult{}, err
	}
	if !validDurableRequestSettlement(proposal, settled) {
		return DurableRequestWaveResult{}, ErrDurableRequestConflict
	}
	observation := bytes.Clone(settled.Completion)
	transition, cursor := wave.Transition, wave.Cursor
	if wave.Settle != nil {
		transition, cursor, err = wave.Settle(proposal, observation)
		if reason := ClassifyDurableRequestStall(err); reason != DurableRequestStallNone &&
			reason != DurableRequestStallIdentityConflict {
			return DurableRequestWaveResult{}, err
		}
		if err != nil || transition == 0 || len(cursor) == 0 ||
			len(cursor) > requestledger.MaxContinuationCursorBytes {
			return DurableRequestWaveResult{}, errors.Join(err, ErrDurableRequestConflict)
		}
	}

	stage = "continuation"
	continuation, err := requestledger.NewContinuation(
		head, pending, head.Revision+1, transition, cursor, observation,
	)
	if err != nil {
		return DurableRequestWaveResult{}, errors.Join(err, ErrDurableRequestConflict)
	}
	result, err := runner.ledger.ApplyCAS(ctx, wave.Home, wave.Key, DurableRequestLifecycleCAS{
		Operation:        requestledger.OperationAdvance,
		ExpectedRevision: head.Revision, Revision: continuation.Revision, Continuation: continuation,
	})
	if err != nil {
		return DurableRequestWaveResult{}, err
	}
	if result.Ledger.ResultCode != replicatedstate.ResultApplied {
		return DurableRequestWaveResult{}, durableRequestLedgerRefusal(result.Ledger.ResultCode)
	}
	if wave.Build != (requestledger.PayloadBuildRecord{}) {
		head, err = requestledger.AdvancePendingWithBuild(head, pending, continuation, wave.Build)
	} else {
		head, err = requestledger.AdvancePending(head, pending, continuation)
	}
	if err != nil {
		return DurableRequestWaveResult{}, errors.Join(err, ErrDurableRequestConflict)
	}
	verified, _ := durableRequestVerifiedHead(result, head)
	return DurableRequestWaveResult{Observation: observation, Revision: head.Revision, Head: verified}, nil
}

// settledPinlessWave answers a wave whose Advance already applied, from the
// continuation it installed. The wave's own command authenticates the
// retained completion, so the answer needs neither the payload rows, which
// cleanup may already have removed, nor a new proposal.
func (runner *DurableRequestLifecycleRunner) settledPinlessWave(
	ctx context.Context, wave DurableRequestWave, head requestledger.HeadRecord, applied uint64,
) (DurableRequestWaveResult, error) {
	row, err := runner.ledger.ReadRow(ctx, wave.Home, DurableRequestLifecycleRead{
		Key: wave.Key, Kind: replicatedstate.RequestLedgerReadContinuation, MinimumApplied: applied,
	})
	if err != nil || !row.Found || row.Kind != replicatedstate.RequestLedgerReadContinuation {
		return DurableRequestWaveResult{}, errors.Join(err, ErrDurableRequestConflict)
	}
	continuation := row.Continuation
	command, commandErr := replication.OpenCommand(wave.Command)
	completion, completionErr := replication.OpenCompletion(continuation.Observation)
	if commandErr != nil || completionErr != nil ||
		continuation.SettledOrdinal != wave.Ordinal ||
		continuation.KeyDigest != head.KeyDigest || continuation.RequestDigest != head.RequestDigest ||
		continuation.PlanRoot != head.PlanRoot || continuation.ContinuationDigest != head.ContinuationDigest ||
		continuation.WaveRevision != head.ContinuationRevision ||
		!durableRequestWaveCompletionMatches(command, completion) {
		return DurableRequestWaveResult{}, errors.Join(commandErr, completionErr, ErrDurableRequestConflict)
	}
	raw, err := requestledger.AppendHead(nil, head)
	if err != nil {
		return DurableRequestWaveResult{}, errors.Join(err, ErrDurableRequestConflict)
	}
	return DurableRequestWaveResult{
		Observation: bytes.Clone(continuation.Observation), Revision: head.Revision,
		Head: DurableRequestLifecycleRow{
			Applied: applied, Found: true, Kind: replicatedstate.RequestLedgerReadHead, Raw: raw, Head: head,
		},
	}, nil
}
