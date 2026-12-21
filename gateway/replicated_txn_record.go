package gateway

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// The interactive transaction record is the replicated coordinator control
// of one interactive RF3 transaction in its anchor group. It carries the
// participant groups and a lease, and it decides the transaction: whoever
// moves it out of Staging first (the owner's commit or abort, or another
// gateway's push-abort after the lease expired) wins, by compare-and-set on
// the control's revision. Every gateway derives the same execution pin for
// an ID, so any gateway can drive the record and the targets it names.

// txnRecordStatus is the decoded state of an interactive record.
type txnRecordStatus uint8

const (
	txnRecordPending txnRecordStatus = iota + 1
	txnRecordCommitted
	txnRecordAborted
	txnRecordRetired
)

// txnRecordState is one fenced read of an interactive record.
type txnRecordState struct {
	Found    bool
	Status   txnRecordStatus
	Revision uint64
	// CommitTS is the decided commit timestamp of a committed record.
	CommitTS hlc.Timestamp
	// Committed reports, for a retired record, whether it retired a commit.
	Committed bool
	// ExpiryWall and LeaseNanos are present until the record retires.
	ExpiryWall int64
	LeaseNanos uint64
	// Digest is the record's expiry-independent VTCI digest.
	Digest distributedtxn.Digest
	// BeginWall is the record's begin wall. Every participant of the
	// transaction staged after the record was created, at a begin wall no
	// greater, so a cold resolver fences an absent target with it.
	BeginWall int64
	// Participants is decoded into the caller's slice until the record
	// retires; a retired record keeps only its summary.
	Participants []uint64
}

var (
	// errTxnRecordDecided reports a heartbeat on a record that has already
	// left Staging: it was decided, by its owner or by a push.
	errTxnRecordDecided = errors.New("gateway: interactive transaction record is already decided")
	// errTxnRecordUnknown reports a record command whose outcome a
	// follow-up read could not settle.
	errTxnRecordUnknown = errors.New("gateway: interactive transaction record outcome unknown")
)

// txnRecordControl builds a coordinator command for id. The execution pin
// is derived from the ID alone, so every gateway builds the same bytes.
func (s *ReplicatedShardParticipantStore) txnRecordControl(
	id distributedtxn.ID,
	op distributedtxn.ReplicatedOperation,
	revision uint64,
) distributedtxn.ReplicatedCommand {
	return distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: op, ID: id,
		ExpectedRevision: revision, PayloadKind: distributedtxn.ReplicatedPayloadNone,
		ControllerEpoch: 1, ExecutionPinDigest: s.deriveExecutionPinDigest(id),
	}
}

// proposeTxnRecord proposes one coordinator command to the anchor group and
// returns its durable completion. A stale route is refreshed and retried.
func (s *ReplicatedShardParticipantStore) proposeTxnRecord(
	ctx context.Context,
	anchor uint64,
	control distributedtxn.ReplicatedCommand,
) (uint32, replicatedstate.TransactionCompletionResult, error) {
	if err := ctx.Err(); err != nil {
		return 0, replicatedstate.TransactionCompletionResult{}, err
	}
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return 0, replicatedstate.TransactionCompletionResult{}, err
	}
	snap := s.catalog.Current()
	if snap == nil {
		return 0, replicatedstate.TransactionCompletionResult{}, ErrNoCatalog
	}
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, anchor)
		if routeErr != nil {
			return 0, replicatedstate.TransactionCompletionResult{}, routeErr
		}
		cmd, encErr := s.encodeTargetCommand(route, control, nil)
		if encErr != nil {
			return 0, replicatedstate.TransactionCompletionResult{}, encErr
		}
		s.invokeBeforePropose(control.Operation, anchor, cmd)
		proposal, propErr := s.executor.Propose(authCtx, route, cmd)
		if propErr != nil {
			if next, ok := s.maybeRefresh(authCtx, snap, propErr); ok {
				snap = next
				continue
			}
			return 0, replicatedstate.TransactionCompletionResult{}, propErr
		}
		return durableDistributedCompletion(cmd, control, proposal.Completion)
	}
	return 0, replicatedstate.TransactionCompletionResult{}, ErrStaleGeneration
}

// beginTxnRecord creates the interactive record for id in the anchor group
// and returns its revision. Participants must be sorted and unique.
func (s *ReplicatedShardParticipantStore) beginTxnRecord(
	ctx context.Context,
	anchor uint64,
	id distributedtxn.ID,
	participants []uint64,
	lease time.Duration,
	beginWall int64,
) (uint64, error) {
	if lease <= 0 {
		return 0, fmt.Errorf("%w: interactive lease %v", ErrReplicatedTransaction, lease)
	}
	payload, err := distributedtxn.AppendInteractiveCoordinator(nil, distributedtxn.InteractiveCoordinatorRecord{
		ID: id, LeaseNanos: uint64(lease), Participants: participants,
	})
	if err != nil {
		return 0, err
	}
	view, err := distributedtxn.OpenInteractiveCoordinator(payload)
	if err != nil {
		return 0, err
	}
	control := s.txnRecordControl(id, distributedtxn.ReplicatedBeginInteractiveCoordinator, 0)
	control.PayloadKind = distributedtxn.ReplicatedPayloadInteractiveCoordinator
	control.Payload = payload
	control.BeginWall = beginWall
	code, result, propErr := s.proposeTxnRecord(ctx, anchor, control)
	if propErr == nil && code == replicatedstate.ResultApplied {
		return result.Revision, nil
	}
	if errors.Is(propErr, ErrReplicatedRouteGateDraining) {
		return 0, propErr
	}
	if propErr == nil && code == replicatedstate.ResultIndexConflict {
		// The begin met the anchor's route drain at apply and kept nothing.
		return 0, ErrReplicatedRouteGateDraining
	}
	// The begin may have applied with its acknowledgment lost: the record
	// is ours exactly when it is staging with this begin's digest.
	state, readErr := s.lookupTxnRecord(ctx, anchor, id, len(participants), nil)
	if readErr == nil && state.Found && state.Status == txnRecordPending && state.Digest == view.Digest() {
		return state.Revision, nil
	}
	return 0, errors.Join(errTxnRecordUnknown, propErr, readErr, txnRecordCodeError(code))
}

// heartbeatTxnRecord extends the lease of a staging record at revision rev
// and returns the new revision. errTxnRecordDecided reports a record that
// has left Staging.
func (s *ReplicatedShardParticipantStore) heartbeatTxnRecord(
	ctx context.Context,
	anchor uint64,
	id distributedtxn.ID,
	rev uint64,
	participants int,
) (uint64, error) {
	control := s.txnRecordControl(id, distributedtxn.ReplicatedHeartbeatInteractiveCoordinator, rev)
	code, result, propErr := s.proposeTxnRecord(ctx, anchor, control)
	if propErr == nil && code == replicatedstate.ResultApplied {
		return result.Revision, nil
	}
	state, readErr := s.lookupTxnRecord(ctx, anchor, id, participants, nil)
	switch {
	case readErr != nil:
		return rev, errors.Join(errTxnRecordUnknown, propErr, readErr)
	case !state.Found || state.Status != txnRecordPending:
		return rev, errTxnRecordDecided
	case state.Revision != rev:
		// Only the owner heartbeats, so a newer staging revision is this
		// heartbeat having applied with its acknowledgment lost.
		return state.Revision, nil
	default:
		return rev, errors.Join(errTxnRecordUnknown, propErr, txnRecordCodeError(code))
	}
}

// raiseTxnRecordBegin heartbeats a staging record at revision rev with
// begin wall begin, raising the record's begin to at least it, and returns
// the new revision. errTxnRecordDecided reports a record that has left
// Staging.
func (s *ReplicatedShardParticipantStore) raiseTxnRecordBegin(
	ctx context.Context,
	anchor uint64,
	id distributedtxn.ID,
	rev uint64,
	participants int,
	begin int64,
) (uint64, error) {
	control := s.txnRecordControl(id, distributedtxn.ReplicatedHeartbeatInteractiveCoordinator, rev)
	control.BeginWall = begin
	code, result, propErr := s.proposeTxnRecord(ctx, anchor, control)
	if propErr == nil && code == replicatedstate.ResultApplied {
		return result.Revision, nil
	}
	state, readErr := s.lookupTxnRecord(ctx, anchor, id, participants, nil)
	switch {
	case readErr != nil:
		return rev, errors.Join(errTxnRecordUnknown, propErr, readErr)
	case !state.Found || state.Status != txnRecordPending:
		return rev, errTxnRecordDecided
	case state.Revision != rev && state.BeginWall >= begin:
		// Only the owner heartbeats: a newer staging revision carrying this
		// begin is this raise having applied with its acknowledgment lost.
		return state.Revision, nil
	default:
		return rev, errors.Join(errTxnRecordUnknown, propErr, txnRecordCodeError(code))
	}
}

// decideTxnRecord moves a staging record to Committed (at commitTS) or
// Aborted. It returns the decided revision. ErrDecisionConflict reports
// that the record was decided the other way first. A revision moved by a
// heartbeat whose acknowledgment was lost is resynchronized and retried.
func (s *ReplicatedShardParticipantStore) decideTxnRecord(
	ctx context.Context,
	anchor uint64,
	id distributedtxn.ID,
	rev uint64,
	participants int,
	commit bool,
	commitTS hlc.Timestamp,
) (uint64, error) {
	op := distributedtxn.ReplicatedAbortCoordinator
	if commit {
		op = distributedtxn.ReplicatedCommitCoordinator
		if commitTS.IsEmpty() {
			return rev, fmt.Errorf("%w: commit decision without a timestamp", ErrReplicatedTransaction)
		}
	}
	var joined error
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		control := s.txnRecordControl(id, op, rev)
		if commit {
			control.CommitTimestamp = commitTS
		}
		code, result, propErr := s.proposeTxnRecord(ctx, anchor, control)
		if propErr == nil && code == replicatedstate.ResultApplied {
			if commit && result.Timestamp != commitTS {
				// The anchor raised the timestamp past every prepare vote the
				// owner already folded in: a release at the owner's timestamp
				// would not match the record. Report the outcome unknown so
				// the owner settles from the record.
				return result.Revision, fmt.Errorf("%w: decided at %v, not %v",
					errTxnRecordUnknown, result.Timestamp, commitTS)
			}
			return result.Revision, nil
		}
		joined = errors.Join(joined, propErr, txnRecordCodeError(code))
		state, readErr := s.lookupTxnRecord(ctx, anchor, id, participants, nil)
		if readErr != nil {
			return rev, errors.Join(errTxnRecordUnknown, joined, readErr)
		}
		switch {
		case !state.Found:
			return rev, errors.Join(errTxnRecordUnknown, joined)
		case state.Status == txnRecordPending:
			if state.Revision == rev {
				return rev, errors.Join(errTxnRecordUnknown, joined)
			}
			rev = state.Revision
			continue
		case state.Status == txnRecordCommitted:
			if commit && state.CommitTS == commitTS {
				return state.Revision, nil
			}
			return state.Revision, distributedtxn.ErrDecisionConflict
		case state.Status == txnRecordAborted:
			if !commit {
				return state.Revision, nil
			}
			return state.Revision, distributedtxn.ErrDecisionConflict
		default: // Retired: decided and released long ago.
			if state.Committed == commit {
				return state.Revision, nil
			}
			return state.Revision, distributedtxn.ErrDecisionConflict
		}
	}
	return rev, errors.Join(errTxnRecordUnknown, joined)
}

// pushAbortTxnRecord aborts a staging record at revision rev once its lease
// has expired. live reports a lease still running at the anchor leader's
// clock; aborted reports that the record is now aborted, by this push or an
// earlier decision. A committed record reports neither.
func (s *ReplicatedShardParticipantStore) pushAbortTxnRecord(
	ctx context.Context,
	anchor uint64,
	id distributedtxn.ID,
	rev uint64,
	participants int,
) (aborted, live bool, err error) {
	control := s.txnRecordControl(id, distributedtxn.ReplicatedPushAbortCoordinator, rev)
	code, _, propErr := s.proposeTxnRecord(ctx, anchor, control)
	if propErr == nil && code == replicatedstate.ResultApplied {
		return true, false, nil
	}
	if errors.Is(propErr, ErrReplicatedTransactionLive) {
		return false, true, nil
	}
	state, readErr := s.lookupTxnRecord(ctx, anchor, id, participants, nil)
	switch {
	case readErr != nil:
		return false, false, errors.Join(errTxnRecordUnknown, propErr, readErr)
	case !state.Found:
		return false, false, errors.Join(errTxnRecordUnknown, propErr, txnRecordCodeError(code))
	case state.Status == txnRecordAborted || (state.Status == txnRecordRetired && !state.Committed):
		return true, false, nil
	case state.Status == txnRecordCommitted || state.Status == txnRecordRetired:
		return false, false, nil
	case state.Revision != rev:
		// The owner heartbeat first: the lease was renewed.
		return false, true, nil
	default:
		// A live push that reached apply records nothing.
		return false, true, nil
	}
}

// retireTxnRecord retires a decided record at revision rev after every
// participant target was released. A record already retired, or reclaimed
// after retirement, is done.
func (s *ReplicatedShardParticipantStore) retireTxnRecord(
	ctx context.Context,
	anchor uint64,
	id distributedtxn.ID,
	rev uint64,
	participants int,
	committed bool,
) error {
	payload, err := distributedtxn.AppendReplicatedRetirementSummary(nil,
		distributedtxn.ReplicatedRetirementSummary{AffectedRowsValid: committed})
	if err != nil {
		return err
	}
	control := s.txnRecordControl(id, distributedtxn.ReplicatedRetireCoordinator, rev)
	control.PayloadKind = distributedtxn.ReplicatedPayloadRetirement
	control.Payload = payload
	code, _, propErr := s.proposeTxnRecord(ctx, anchor, control)
	if propErr == nil && code == replicatedstate.ResultApplied {
		return nil
	}
	state, readErr := s.lookupTxnRecord(ctx, anchor, id, participants, nil)
	if readErr == nil && (!state.Found || state.Status == txnRecordRetired) {
		return nil
	}
	return errors.Join(errTxnRecordUnknown, propErr, readErr, txnRecordCodeError(code))
}

// recoveryContext runs a recovery read under the gateway's own recovery
// authority, not a session's.
func (s *ReplicatedShardParticipantStore) recoveryContext(ctx context.Context) (context.Context, error) {
	if s.recovery != (serviceauthz.Authority{}) {
		return serviceauthz.WithAuthority(ctx, s.recovery)
	}
	return s.withAuthority(ctx)
}

// lookupTxnRecord reads the interactive record for id from the anchor
// group. participants sizes the response for the record's VTCI; zero reads
// up to the largest record. The participants are decoded into dst.
func (s *ReplicatedShardParticipantStore) lookupTxnRecord(
	ctx context.Context,
	anchor uint64,
	id distributedtxn.ID,
	participants int,
	dst []uint64,
) (txnRecordState, error) {
	maxBytes := uint32(replicatedstate.MaxTransactionRecoveryReadBytes)
	if participants > 0 {
		if need := replicatedstate.TransactionRecoverySummaryBytes +
			distributedtxn.InteractiveCoordinatorRecordBytes(participants); need > 0 && need < int(maxBytes) {
			maxBytes = uint32(need)
		}
	}
	readCtx, err := s.recoveryContext(ctx)
	if err != nil {
		return txnRecordState{}, err
	}
	snap := s.catalog.Current()
	if snap == nil {
		return txnRecordState{}, ErrNoCatalog
	}
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, anchor)
		if routeErr != nil {
			return txnRecordState{}, routeErr
		}
		result, readErr := s.executor.ReadTransactionRecovery(readCtx, route, replicatedstate.TransactionRecoveryReadRequest{
			Kind: replicatedstate.TransactionRecoveryLookupCoordinator, ID: id,
			MinimumApplied: 1, MaxRows: 1, MaxBytes: maxBytes,
		})
		if readErr != nil {
			if next, ok := s.maybeRefresh(readCtx, snap, readErr); ok {
				snap = next
				continue
			}
			return txnRecordState{}, readErr
		}
		if len(result.Records) == 0 {
			return txnRecordState{}, nil
		}
		return decodeTxnRecord(result.Records[0], dst)
	}
	return txnRecordState{}, ErrStaleGeneration
}

// decodeTxnRecord decodes one coordinator recovery record.
func decodeTxnRecord(record replicatedstate.TransactionRecoveryRecord, dst []uint64) (txnRecordState, error) {
	if record.Role != distributedtxn.ReplicatedRoleCoordinator ||
		record.PayloadKind != distributedtxn.ReplicatedPayloadInteractiveCoordinator {
		return txnRecordState{}, fmt.Errorf("%w: coordinator %x is not interactive", ErrReplicatedTransaction, record.ID[:4])
	}
	state := txnRecordState{Found: true, Revision: record.Revision, BeginWall: record.BeginWall}
	switch distributedtxn.CoordinatorState(record.State) {
	case distributedtxn.CoordinatorStaging:
		state.Status = txnRecordPending
	case distributedtxn.CoordinatorCommitted:
		state.Status = txnRecordCommitted
		state.CommitTS = record.CommitTimestamp
	case distributedtxn.CoordinatorAborted:
		state.Status = txnRecordAborted
	case distributedtxn.CoordinatorRetired:
		state.Status = txnRecordRetired
		state.Committed = record.AffectedRowsValid
		state.CommitTS = record.CommitTimestamp
		return state, nil
	default:
		return txnRecordState{}, fmt.Errorf("%w: coordinator state %d", ErrReplicatedTransaction, record.State)
	}
	view, err := distributedtxn.OpenInteractiveCoordinator(record.Payload)
	if err != nil {
		return txnRecordState{}, err
	}
	if view.ID() != record.ID || uint64(view.ParticipantCount()) != record.PayloadCount {
		return txnRecordState{}, fmt.Errorf("%w: interactive record does not match its summary", ErrReplicatedTransaction)
	}
	state.ExpiryWall = view.ExpiryWall()
	state.LeaseNanos = view.LeaseNanos()
	state.Digest = view.Digest()
	dst = dst[:0]
	for i := range view.ParticipantCount() {
		dst = append(dst, view.Participant(i))
	}
	state.Participants = dst
	return state, nil
}

// scanTxnRecords reads one page of coordinator summaries from group after
// the exclusive cursor and calls fn for each interactive one. It returns
// the next cursor and whether the scan reached the end.
func (s *ReplicatedShardParticipantStore) scanTxnRecords(
	ctx context.Context,
	group uint64,
	after distributedtxn.ID,
	fn func(replicatedstate.TransactionRecoveryRecord) error,
) (distributedtxn.ID, bool, error) {
	readCtx, err := s.recoveryContext(ctx)
	if err != nil {
		return after, false, err
	}
	snap := s.catalog.Current()
	if snap == nil {
		return after, false, ErrNoCatalog
	}
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, group)
		if routeErr != nil {
			return after, false, routeErr
		}
		result, readErr := s.executor.ReadTransactionRecovery(readCtx, route, replicatedstate.TransactionRecoveryReadRequest{
			Kind: replicatedstate.TransactionRecoveryScanCoordinator, ID: after,
			MinimumApplied: 1, MaxRows: replicatedstate.MaxTransactionRecoveryScanRows,
			MaxBytes: replicatedstate.MaxTransactionRecoveryScanBytes,
		})
		if readErr != nil {
			if next, ok := s.maybeRefresh(readCtx, snap, readErr); ok {
				snap = next
				continue
			}
			return after, false, readErr
		}
		next := after
		for i := range result.Records {
			record := result.Records[i]
			next = record.ID
			if record.PayloadKind != distributedtxn.ReplicatedPayloadInteractiveCoordinator {
				continue
			}
			if err := fn(record); err != nil {
				return next, false, err
			}
		}
		if !result.Complete && len(result.Records) == 0 {
			return after, false, fmt.Errorf("%w: empty incomplete coordinator scan page", ErrReplicatedTransaction)
		}
		return next, result.Complete, nil
	}
	return after, false, ErrStaleGeneration
}

func txnRecordCodeError(code uint32) error {
	if code == 0 || code == replicatedstate.ResultApplied {
		return nil
	}
	return fmt.Errorf("%w: interactive record result code %d", ErrReplicatedTransaction, code)
}
