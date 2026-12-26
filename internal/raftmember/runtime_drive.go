package raftmember

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

func (runtime *Runtime) checkNoPendingSettlement() error {
	if err := runtime.checkUsable(); err != nil {
		return err
	}
	if _, pending := runtime.pendingAppliedResults(); pending {
		return ErrResultSettlementPending
	}
	return nil
}

func (runtime *Runtime) requireEmptyInputWindow() error {
	if err := runtime.checkNoPendingSettlement(); err != nil {
		return err
	}
	if runtime.node.Phase() != raftmodel.PhaseIdle || runtime.pipelined.applyBetweenTasks() {
		return fmt.Errorf("raftmember: drain captured Ready before protocol input: %w", raftmodel.ErrReadyPending)
	}
	hasReady, err := runtime.node.HasReady()
	if err != nil {
		return err
	}
	if hasReady {
		return fmt.Errorf("raftmember: capture and drain Ready before protocol input: %w", raftmodel.ErrReadyPending)
	}
	return nil
}

// NormalProposalWindow reports the remaining capacity in the current
// uncaptured normal-proposal batch. It is a read-only owner-lane query: the
// caller must still serialize any subsequent proposal admission and Ready
// capture through Runtime. Open is true only while the Runtime is idle, has
// admitted at least one normal proposal, and both coalescing bounds retain
// room for another entry.
func (runtime *Runtime) NormalProposalWindow() (open bool, remainingEntries int, remainingBytes int64) {
	if runtime == nil || runtime.state.isStoppingOrClosed() || runtime.failure != nil ||
		runtime.node == nil || runtime.node.Phase() != raftmodel.PhaseIdle ||
		runtime.proposalBatchEntries <= 0 {
		return false, 0, 0
	}
	remainingEntries = raftmodel.MaxProposalBatchEntries - runtime.proposalBatchEntries
	remainingBytes = raftmodel.MaxProposalBatchBytes - runtime.proposalBatchBytes
	if remainingEntries < 0 {
		remainingEntries = 0
	}
	if remainingBytes < 0 {
		remainingBytes = 0
	}
	return remainingEntries > 0 && remainingBytes > 0, remainingEntries, remainingBytes
}

// Propose admits one already-encoded replicated command. Consecutive normal
// proposals may share one bounded uncaptured Ready window. The first proposal
// reserves worst-case WAL headroom; later proposals are admitted only while
// the entry and coalescing-byte limits still fit that same reservation. A first
// proposal above the coalescing target remains valid, but closes the batch.
// Every other protocol input remains an empty-window barrier. Nil means only
// that the local core accepted the proposal; it grants no serving or result
// claim.
func (runtime *Runtime) Propose(data []byte) error {
	if err := runtime.checkUsable(); err != nil {
		return err
	}
	if runtime.applyGate.Load() {
		return ErrWALMaintenanceInProgress
	}
	dataBytes := int64(len(data))
	continuing := runtime.proposalBatchEntries != 0
	if continuing {
		if runtime.node.Phase() != raftmodel.PhaseIdle || runtime.pipelined.applyBetweenTasks() ||
			runtime.proposalBatchEntries >= raftmodel.MaxProposalBatchEntries ||
			runtime.proposalBatchBytes >= raftmodel.MaxProposalBatchBytes ||
			dataBytes > raftmodel.MaxProposalBatchBytes-runtime.proposalBatchBytes {
			return errors.Join(raftmodel.ErrReadyPending, raftmodel.ErrAdmissionBound)
		}
	} else if err := runtime.requireEmptyInputWindow(); err != nil {
		return err
	}
	if err := runtime.apply.AdmitCommandAt(data, runtime.node.StampEstimate()); err != nil {
		if errors.Is(err, replicatedstate.ErrApplyPoisoned) ||
			errors.Is(err, sqldriver.ErrReplicatedApplyClosed) {
			return runtime.fail(err)
		}
		return err
	}
	if !continuing {
		if err := runtime.reserveProtocolInput(); err != nil {
			if deterministicPersistFailure(err) {
				return runtime.fail(err)
			}
			return err
		}
	}
	if err := runtime.reserveProposalMemory(dataBytes); err != nil {
		return err
	}
	runtime.node.AbsorbStampFloor(replication.CommandCommitTimestampFloor(data))
	if err := runtime.node.Propose(data); err != nil {
		if runtime.memory != nil && dataBytes > 0 {
			runtime.memory.Raft.Release(dataBytes)
			runtime.proposalMemoryReserved -= dataBytes
		}
		return err
	}
	runtime.proposalBatchEntries++
	runtime.proposalBatchBytes += dataBytes
	return nil
}

// ProposeClockTick appends one clock tick, an entry that carries only the
// leader's stamp, and returns the stamp. It admits no command, so the apply
// path sees a no-op whose only effect is to raise the commit clock.
func (runtime *Runtime) ProposeClockTick() (hlc.Timestamp, error) {
	if err := runtime.checkUsable(); err != nil {
		return hlc.Timestamp{}, err
	}
	if runtime.applyGate.Load() {
		return hlc.Timestamp{}, ErrWALMaintenanceInProgress
	}
	if runtime.proposalBatchEntries != 0 {
		return hlc.Timestamp{}, raftmodel.ErrReadyPending
	}
	if err := runtime.requireEmptyInputWindow(); err != nil {
		return hlc.Timestamp{}, err
	}
	if err := runtime.reserveProtocolInput(); err != nil {
		if deterministicPersistFailure(err) {
			return hlc.Timestamp{}, runtime.fail(err)
		}
		return hlc.Timestamp{}, err
	}
	stamp, err := runtime.node.ProposeClockTick()
	if err != nil {
		return hlc.Timestamp{}, err
	}
	runtime.proposalBatchEntries++
	return stamp, nil
}

// ProposeBatch admits independent canonical commands and submits them as one
// multi-entry Raft proposal message. Admission is all-or-none, so callers may
// safely fall back to individual proposal handling on any error.
func (runtime *Runtime) ProposeBatch(commands [][]byte) error {
	if err := runtime.checkUsable(); err != nil {
		return err
	}
	if runtime.applyGate.Load() {
		return ErrWALMaintenanceInProgress
	}
	if len(commands) < 2 || len(commands) > raftmodel.MaxProposalBatchEntries {
		return raftmodel.ErrAdmissionBound
	}
	if err := runtime.requireEmptyInputWindow(); err != nil {
		return err
	}
	total := int64(0)
	for _, data := range commands {
		dataBytes := int64(len(data))
		if len(data) == 0 || dataBytes > raftmodel.MaxProposalBatchBytes-total {
			return raftmodel.ErrAdmissionBound
		}
		total += dataBytes
		if err := runtime.apply.AdmitCommandAt(data, runtime.node.StampEstimate()); err != nil {
			if errors.Is(err, replicatedstate.ErrApplyPoisoned) ||
				errors.Is(err, sqldriver.ErrReplicatedApplyClosed) {
				return runtime.fail(err)
			}
			return err
		}
	}
	// Absorbing every commit timestamp before the first stamp keeps each
	// entry's stamp at or above the timestamp it publishes at.
	for _, data := range commands {
		runtime.node.AbsorbStampFloor(replication.CommandCommitTimestampFloor(data))
	}
	if err := runtime.reserveProtocolInput(); err != nil {
		if deterministicPersistFailure(err) {
			return runtime.fail(err)
		}
		return err
	}
	if err := runtime.reserveProposalMemory(total); err != nil {
		return err
	}
	if err := runtime.node.ProposeBatch(commands); err != nil {
		if runtime.memory != nil && total > 0 {
			runtime.memory.Raft.Release(total)
			runtime.proposalMemoryReserved -= total
		}
		return err
	}
	runtime.proposalBatchEntries = len(commands)
	runtime.proposalBatchBytes = total
	return nil
}

// ProposeConfChange admits one topology-authorized configuration change into
// the existing model-checked Raft path. Runtime does not itself authorize
// membership or grant serving authority. Nil means only local core admission.
func (runtime *Runtime) ProposeConfChange(change pb.ConfChangeI) error {
	if err := runtime.requireEmptyInputWindow(); err != nil {
		return err
	}
	if err := runtime.reserveProtocolInput(); err != nil {
		if deterministicPersistFailure(err) {
			return runtime.fail(err)
		}
		return err
	}
	runtime.invalidateAuthority()
	return runtime.node.ProposeConfChange(change)
}

// ReadIndex starts one quorum-confirmed linearizable-read barrier. Context is
// copied by the Node before return. Completion is surfaced exactly once in a
// later DriveResult.ReadOutcomes value; it does not itself expose SQL data.
func (runtime *Runtime) ReadIndex(context []byte) error {
	if err := runtime.requireEmptyInputWindow(); err != nil {
		return err
	}
	// ReadIndex cannot append an entry or advance HardState. Its Ready contains
	// only messages/read states, so pessimistic worst-case WAL reservation would
	// incorrectly make linearizable reads unavailable at a sealed log limit.
	// PersistReady still performs the empty-batch namespace proof before send.
	return runtime.node.ReadIndex(context)
}

// StepMessage admits one ordinary, non-snapshot peer message. The message is
// detached by raftmodel.Node before this method returns.
func (runtime *Runtime) StepMessage(message *pb.Message) error {
	return runtime.stepMessage(message, false)
}

// StepOwnedMessage admits one already-detached ordinary, non-snapshot peer
// message without cloning it. The caller must not retain or mutate message.
func (runtime *Runtime) StepOwnedMessage(message *pb.Message) error {
	return runtime.stepMessage(message, true)
}

func (runtime *Runtime) stepMessage(message *pb.Message, owned bool) error {
	if err := runtime.requireEmptyInputWindow(); err != nil {
		return err
	}
	if _, err := validateOrdinaryMessage(message); err != nil {
		return err
	}
	if message.GetTo() != runtime.identity.MemberID {
		return errors.New("raftmember: ordinary message targets another member")
	}
	if err := runtime.reserveProtocolInput(); err != nil {
		if deterministicPersistFailure(err) {
			return runtime.fail(err)
		}
		return err
	}
	// A pre-vote message carries a term its sender has not adopted, so it is
	// no evidence that the sender has left an earlier term.
	from, term := message.GetFrom(), message.GetTerm()
	if kind := message.GetType(); kind == pb.MsgPreVote || kind == pb.MsgPreVoteResp {
		from = 0
	}
	var err error
	if owned {
		err = runtime.node.StepOwned(message)
	} else {
		err = runtime.node.Step(message)
	}
	runtime.refreshAuthority()
	if err == nil {
		runtime.observeTransferPeer(from, term)
		runtime.tracePeerStage("receive", message)
	}
	return err
}

// Tick advances exactly one logical Raft tick. Runtime supplies no wall-clock
// cadence and owns no timer.
func (runtime *Runtime) Tick() error {
	if err := runtime.requireEmptyInputWindow(); err != nil {
		return err
	}
	if err := runtime.reserveProtocolInput(); err != nil {
		if deterministicPersistFailure(err) {
			return runtime.fail(err)
		}
		return err
	}
	if err := runtime.driveNodeCheckpoint(true); err != nil {
		return runtime.fail(err)
	}
	runtime.tickWALGeneration()
	err := runtime.node.Tick()
	runtime.refreshAuthority()
	// The transfer bound counts every Host tick, including one the election
	// gate refused, so a gated tick cannot extend it.
	if transferErr := runtime.tickLeaderTransfer(); transferErr != nil {
		return errors.Join(err, transferErr)
	}
	return err
}

// Campaign starts one local election attempt after Ready and WAL admission.
func (runtime *Runtime) Campaign() error {
	if err := runtime.requireEmptyInputWindow(); err != nil {
		return err
	}
	if err := runtime.reserveProtocolInput(); err != nil {
		if deterministicPersistFailure(err) {
			return runtime.fail(err)
		}
		return err
	}
	err := runtime.node.Campaign()
	runtime.refreshAuthority()
	return err
}

// DriveReady performs at most one explicit Ready lifecycle operation. Message
// callbacks run only after the Ready's stable-storage boundary. A callback
// error leaves the exact message position unchanged for explicit retry.
// Result settlement runs synchronously after a normal apply publishes and
// before this Ready can release read states or advance. A failure marked by
// RetryResultSettlement retries the identical ReadyID and range on the next
// call. Any other settlement failure is terminal.
func (runtime *Runtime) DriveReady(
	workspace *ReadyWorkspace,
	send func(OutboundMessage) error,
	settle ResultSettlementSink,
) (DriveResult, error) {
	if err := runtime.checkUsable(); err != nil {
		return DriveResult{}, err
	}
	defer runtime.refreshAuthority()
	if err := runtime.driveNodeCheckpoint(false); err != nil {
		return DriveResult{}, runtime.fail(err)
	}
	if runtime.pipelined != nil {
		return runtime.drivePipelinedReady(workspace, send, settle)
	}
	if _, pending := runtime.pendingAppliedResults(); pending {
		return runtime.settleAppliedResults(settle)
	}
	switch runtime.node.Phase() {
	case raftmodel.PhaseIdle:
		proposalCount := runtime.proposalBatchEntries
		proposalBytes := runtime.proposalBatchBytes
		captured, err := runtime.node.CaptureReady()
		if err != nil || !captured {
			if err == nil && runtime.proposalBatchEntries != 0 {
				return DriveResult{}, runtime.fail(raftmodel.ErrReadyPending)
			}
			return DriveResult{}, err
		}
		runtime.proposalBatchEntries = 0
		runtime.proposalBatchBytes = 0
		runtime.releaseProposalMemory()
		progress, ok := runtime.node.CurrentReady()
		if !ok {
			return DriveResult{}, runtime.fail(errors.New("captured Ready has no progress record"))
		}
		if progress.HasSnapshot {
			return DriveResult{}, runtime.fail(&raftmodel.UnsupportedError{
				Feature: "in-band Ready snapshots in the immutable-base WAL kernel",
			})
		}
		return DriveResult{Kind: DriveCaptured, ReadyID: progress.ReadyID,
			ProposalCount: proposalCount, ProposalBytes: proposalBytes}, nil

	case raftmodel.PhaseCaptured:
		readyID := runtime.node.ReadyID()
		if err := runtime.node.PersistReady(); err != nil {
			if deterministicPersistFailure(err) {
				return DriveResult{}, runtime.fail(err)
			}
			return DriveResult{}, err
		}
		return DriveResult{Kind: DrivePersisted, ReadyID: readyID}, nil

	case raftmodel.PhasePersisted:
		progress, ok := runtime.node.CurrentReady()
		if !ok {
			return DriveResult{}, runtime.fail(errors.New("persisted Ready has no progress record"))
		}
		if progress.MessagesSent == progress.MessageCount {
			if err := runtime.node.FinishMessages(); err != nil {
				return DriveResult{}, runtime.fail(err)
			}
			return DriveResult{Kind: DriveMessagesFinished, ReadyID: progress.ReadyID}, nil
		}
		var sinkErr error
		sent, err := runtime.node.SendNextMessage(func(message *pb.Message) error {
			if _, validationErr := validateOrdinaryMessage(message); validationErr != nil {
				return validationErr
			}
			if message.GetFrom() != runtime.identity.MemberID || message.GetTo() == raft.None ||
				message.GetTo() == runtime.identity.MemberID {
				return errors.New("raftmember: invalid outbound message identity")
			}
			if send == nil {
				sinkErr = errors.New("raftmember: nil outbound sink")
				return errors.Join(errOutboundRejected, sinkErr)
			}
			sinkErr = send(OutboundMessage{
				Group: runtime.identity.Group, From: message.GetFrom(), To: message.GetTo(), Message: message,
			})
			if sinkErr != nil {
				return errors.Join(errOutboundRejected, sinkErr)
			}
			return nil
		})
		if err != nil {
			if errors.Is(err, errOutboundRejected) {
				return DriveResult{}, sinkErr
			}
			return DriveResult{}, runtime.fail(err)
		}
		if !sent {
			return DriveResult{}, runtime.fail(errors.New("ready message position made no progress"))
		}
		return DriveResult{Kind: DriveMessage, ReadyID: progress.ReadyID}, nil

	case raftmodel.PhaseMessagesDrained:
		readyID := runtime.node.ReadyID()
		if err := runtime.node.InstallSnapshot(); err != nil {
			return DriveResult{}, runtime.fail(err)
		}
		return DriveResult{Kind: DriveSnapshotFinished, ReadyID: readyID}, nil

	case raftmodel.PhaseSnapshotInstalled:
		readyID := runtime.node.ReadyID()
		requiresSettlement, err := runtime.node.NextApplyRequiresResultSettlement()
		if err != nil {
			return DriveResult{}, runtime.fail(err)
		}
		if requiresSettlement && settle == nil {
			return DriveResult{}, ErrResultSettlementRequired
		}
		if requiresSettlement && workspace == nil {
			return DriveResult{}, ErrReadyWorkspaceRequired
		}
		var normalWorkspace *raftmodel.NormalApplyBatchWorkspace
		if workspace != nil {
			normalWorkspace = &workspace.normal
		}
		appliedResult, err := runtime.node.ApplyNextBatch(normalWorkspace)
		if err != nil {
			return DriveResult{}, runtime.fail(err)
		}
		kind := DriveEntriesFinished
		if appliedResult.Applied != 0 {
			kind = DriveEntry
		}
		if appliedResult.Normal.Len() != 0 {
			return runtime.settleAppliedResults(settle)
		}
		return DriveResult{Kind: kind, ReadyID: readyID}, nil

	case raftmodel.PhaseEntriesApplied:
		progress, ok := runtime.node.CurrentReady()
		if !ok {
			return DriveResult{}, runtime.fail(errors.New("applied Ready has no progress record"))
		}
		if progress.ReadStatesRecorded < progress.ReadStateCount {
			recorded, err := runtime.node.RecordNextReadState()
			if err != nil {
				return DriveResult{}, runtime.fail(err)
			}
			if !recorded {
				return DriveResult{}, runtime.fail(errors.New("ready read-state position made no progress"))
			}
			return DriveResult{Kind: DriveReadState, ReadyID: progress.ReadyID}, nil
		}
		outcomes, err := runtime.node.FinishReadStates()
		if err != nil {
			return DriveResult{}, runtime.fail(err)
		}
		return DriveResult{
			Kind: DriveReadStatesFinished, ReadyID: progress.ReadyID,
			ReadOutcomes: outcomes,
		}, nil

	case raftmodel.PhaseReadStatesRecorded:
		readyID := runtime.node.ReadyID()
		if err := runtime.node.AdvanceReady(); err != nil {
			return DriveResult{}, runtime.fail(err)
		}
		return DriveResult{Kind: DriveAdvanced, ReadyID: readyID}, nil

	case raftmodel.PhaseFailed:
		return DriveResult{}, runtime.fail(runtime.node.Failure())
	default:
		return DriveResult{}, runtime.fail(fmt.Errorf("unknown Ready phase %d", runtime.node.Phase()))
	}
}

func deterministicPersistFailure(err error) bool {
	return errors.Is(err, raftstore.ErrUnsupportedSnapshot) ||
		errors.Is(err, raftstore.ErrRetryConflict) ||
		errors.Is(err, raftstore.ErrInvalid) ||
		errors.Is(err, raftstore.ErrBounds) ||
		errors.Is(err, raftstore.ErrFull) ||
		errors.Is(err, raftstore.ErrClosed) ||
		errors.Is(err, raftstore.ErrCorrupt) ||
		errors.Is(err, raftstore.ErrIdentityMismatch) ||
		errors.Is(err, raftstore.ErrKeyMismatch) ||
		errors.Is(err, raftstore.ErrNamespaceChanged) ||
		errors.Is(err, raftstore.ErrPlatformUnsupported)
}
