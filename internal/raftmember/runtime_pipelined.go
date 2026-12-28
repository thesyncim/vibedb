package raftmember

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime/trace"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	pb "go.etcd.io/raft/v3/raftpb"
)

type pipelinedWake struct {
	fn func()
}

type pipelinedRuntime struct {
	runtime *Runtime

	appendWork   pipelinedAppendRing
	appendDone   pipelinedResultRing
	workerWake   chan struct{}
	resultSpace  chan struct{}
	stop         chan struct{}
	done         chan struct{}
	stopOnce     sync.Once
	retryRequest atomic.Bool
	// persistHold keeps the append worker from reaching the WAL store while a
	// WAL settlement worker owns it. The lane sets it before the settlement
	// starts (with no append in flight) and clears it, then signals
	// workerWake, when the settlement completes.
	persistHold atomic.Bool
	wake        atomic.Pointer[pipelinedWake]
	// beforePersist is a test seam the append worker runs immediately before
	// each PersistGroup. It is nil outside tests.
	beforePersist atomic.Pointer[func()]

	applyQueue               pipelinedApplyQueue
	directQueue              pipelinedMessageQueue
	appendCompleted          pipelinedAppendCompletionQueue
	appendOutstanding        int
	appendRetry              bool
	appendRetryReadyID       uint64
	appendReadyID            uint64
	lastDurableAppendReadyID uint64
	appendProcessedID        uint64
	applyCurrent             pipelinedApplyTask
	// applyBegun counts applyCurrent's committed entries already handed to
	// the Node. Raft bounds one Ready's committed entries by bytes, not count,
	// so a message may carry more than raftmodel.MaxMessageEntries; it is
	// applied as consecutive tasks of at most that many entries, and its
	// responses are delivered only after the last one.
	applyBegun     int
	applyTaskStart int
	// applyHeld latches a task its state machine deferred (a schema-fenced
	// source facing a command-free entry after the transition). The task is
	// suspended at that entry with the Node idle, so Raft keeps persisting,
	// voting, and acknowledging while apply waits. Only InstallSQLGeneration
	// clears it; the fenced source can never apply the entry itself.
	applyHeld          bool
	applyResponseIndex int
	applyFinished      bool
	applyReadyID       uint64
	// reserved is the sum of WAL reservations held by captured appends whose
	// completion the owner has not consumed yet.
	reserved       raftstore.ReadyReservation
	appendTerm     uint64
	appendVote     uint64
	appendCommit   uint64
	durableTerm    uint64
	durableVote    uint64
	nodeSubmission bool
	nodeWorks      [raftstore.MaxPersistGroupBatches]pipelinedAppendWork
	nodeWorkCount  uint8
}

func newPipelinedRuntime(runtime *Runtime) (*pipelinedRuntime, error) {
	if runtime == nil || runtime.stableStore() == nil {
		return nil, ErrRuntimeOwnership
	}
	hard, _, err := runtime.stableStore().InitialState()
	if err != nil {
		return nil, err
	}
	commit := max(hard.GetCommit(), runtime.node.PublishedApplied())
	p := &pipelinedRuntime{
		runtime:    runtime,
		appendTerm: hard.GetTerm(), appendVote: hard.GetVote(), appendCommit: commit,
		durableTerm: hard.GetTerm(), durableVote: hard.GetVote(),
	}
	if runtime.nodePersistence != nil {
		incarnation, readyID, err := runtime.nodePersistence.stable.ReadyCursor()
		if err != nil || incarnation != runtime.identity.NodeIncarnation {
			return nil, errors.Join(ErrNodePersistenceBinding, err)
		}
		// A dynamically installed replica keeps the physical incarnation
		// certified by the directory on restart. Its append sequence therefore
		// resumes after the authenticated cursor instead of restarting at one.
		p.appendReadyID, p.lastDurableAppendReadyID, p.appendProcessedID = readyID, readyID, readyID
	}
	if runtime.nodePersistence == nil {
		p.workerWake = make(chan struct{}, 1)
		p.resultSpace = make(chan struct{}, 1)
		p.stop = make(chan struct{})
		p.done = make(chan struct{})
		go p.runAppendWorker()
	}
	return p, nil
}

// SetPipelinedWake installs the nonblocking scheduler notification used by the
// append lane. Installation is cold-path and may replace a prior Host during
// ownership setup; the worker loads the immutable callback atomically.
func (runtime *Runtime) SetPipelinedWake(wake func()) {
	if runtime == nil || runtime.pipelined == nil {
		return
	}
	if runtime.nodePersistence != nil {
		runtime.nodePersistence.sequencer.SetWakeFor(&runtime.nodePersistence.cell, wake)
		runtime.nodePersistence.sequencer.SetWakeFor(&runtime.nodePersistence.checkpoint, wake)
		return
	}
	if wake == nil {
		runtime.pipelined.wake.Store(nil)
		return
	}
	runtime.pipelined.wake.Store(&pipelinedWake{fn: wake})
}

// Pipelined reports whether this Runtime uses ordered asynchronous local
// storage messages.
func (runtime *Runtime) Pipelined() bool {
	return runtime != nil && runtime.pipelined != nil
}

func (runtime *Runtime) reserveProtocolInput() error {
	if runtime.pipelined != nil {
		// Proposal success is only bounded local-core admission. The exact WAL
		// capacity credit is acquired before accepting the resulting Ready.
		return nil
	}
	return runtime.reserveReadyWithWALMaintenance()
}

func (runtime *Runtime) reservePipelinedReady() error {
	p := runtime.pipelined
	if p.appendOutstanding >= pipelinedAppendCapacity ||
		p.applyQueue.remaining() == 0 || p.directQueue.remaining() < raftmodel.MaxPipelinedReadyMessages {
		return raftstore.ErrFull
	}
	if runtime.nodePersistence != nil {
		return nil
	}
	// The store admits a capture only while one maximal Ready still fits
	// beside the reservations of every append already in flight; the captured
	// Ready then reserves its own size in enqueueAppend. WAL
	// maintenance needs a settled cut, so with appends in flight ErrFull waits
	// for their completions instead.
	err := runtime.wal.AdmitPipelinedReady()
	if errors.Is(err, raftstore.ErrFull) && p.appendOutstanding == 0 {
		if maintainErr := runtime.maintainWALAdmission(err); maintainErr != nil {
			return maintainErr
		}
		err = runtime.wal.AdmitPipelinedReady()
	}
	return err
}

func (p *pipelinedRuntime) deliverResponse(
	response *pb.Message,
	send func(OutboundMessage) error,
) error {
	if response.GetTo() == p.runtime.identity.MemberID {
		if err := p.runtime.node.StepPipelinedResponse(response); err != nil {
			return p.runtime.fail(err)
		}
		return nil
	}
	if response.GetType() == pb.MsgSnap {
		return p.sendSnapshotBaseProbe(response, send)
	}
	if _, err := validateOrdinaryMessage(response); err != nil {
		return p.runtime.fail(err)
	}
	if send == nil {
		return errors.New("raftmember: nil outbound sink")
	}
	err := send(OutboundMessage{Group: p.runtime.identity.Group,
		From: response.GetFrom(), To: response.GetTo(), Message: response})
	if err == nil {
		p.runtime.tracePeerStage("send", response)
	}
	return err
}

func (p *pipelinedRuntime) driveResponses(
	send func(OutboundMessage) error,
) (DriveResult, bool, error) {
	// The existing apply machinery temporarily owns Node.phase. Local append
	// responses mutate RawNode and therefore wait until the apply task has
	// reached FinishPipelinedApply and restored PhaseIdle.
	if p.applyCurrent.message != nil && !p.applyFinished && !p.applyHeld {
		return DriveResult{}, false, nil
	}
	for {
		if completion, ok := p.appendCompleted.front(); ok {
			responses := completion.message.GetResponses()
			if int(completion.responseIndex) == len(responses) {
				p.appendCompleted.pop()
				continue
			}
			if int(completion.responseIndex) > len(responses) {
				return DriveResult{}, true, p.runtime.fail(errors.New("raftmember: append response cursor corrupt"))
			}
			if err := p.deliverResponse(responses[completion.responseIndex], send); err != nil {
				return DriveResult{}, true, err
			}
			completion.responseIndex++
			return DriveResult{Kind: DriveMessage}, true, nil
		}
		if p.applyCurrent.message == nil || !p.applyFinished {
			return DriveResult{}, false, nil
		}
		responses := p.applyCurrent.message.GetResponses()
		if p.applyResponseIndex == len(responses) {
			p.applyCurrent = pipelinedApplyTask{}
			p.applyResponseIndex = 0
			p.applyFinished = false
			continue
		}
		if p.applyResponseIndex < 0 || p.applyResponseIndex > len(responses) {
			return DriveResult{}, true, p.runtime.fail(errors.New("raftmember: apply response cursor corrupt"))
		}
		if err := p.deliverResponse(responses[p.applyResponseIndex], send); err != nil {
			return DriveResult{}, true, err
		}
		p.applyResponseIndex++
		return DriveResult{Kind: DriveMessage}, true, nil
	}
}

func (runtime *Runtime) drivePipelinedReady(
	workspace *ReadyWorkspace,
	send func(OutboundMessage) error,
	settle ResultSettlementSink,
) (DriveResult, error) {
	p := runtime.pipelined
	// One atomic load on the hot path. While a WAL maintenance worker holds
	// the SQL apply owner, no apply task starts; committed entries stay queued
	// while append, message, tick and heartbeat work continue.
	gated := runtime.applyGate.Load()
	if gated {
		runtime.pollWALGenerationCompletion()
		gated = runtime.applyGate.Load()
	}
	if _, pending := runtime.pendingAppliedResults(); pending {
		return runtime.settleAppliedResults(settle)
	}

	if p.appendRetry {
		readyID := p.appendRetryReadyID
		if err := p.requestAppendRetry(); err != nil {
			return DriveResult{}, err
		}
		return DriveResult{Kind: DriveCaptured, ReadyID: readyID}, nil
	}
	if err := p.submitNextNodeAppend(); err != nil {
		return DriveResult{}, err
	}
	if result, consumed, err := p.consumeAppendResult(); consumed {
		return result, err
	}
	if result, progressed, err := p.driveResponses(send); progressed || err != nil {
		return result, err
	}
	// Dispatch Raft-certified immediate outbound messages (notably leader MsgApp
	// replication and commit updates) before starting a new local SQL apply
	// task, so peer replication overlaps with local apply instead of stalling
	// behind it. While an apply task is already active, finish it first so
	// Node.phase returns to PhaseIdle.
	if p.applyCurrent.message == nil && p.directQueue.len() != 0 {
		goto driveDirect
	}
	if p.applyHeld {
		goto driveDirect
	}
	if p.applyCurrent.message != nil || p.applyQueue.len() != 0 {
		if p.applyCurrent.message == nil {
			next, _ := p.applyQueue.front()
			if gated || next.requiredAppendReadyID > p.appendProcessedID {
				goto driveDirect
			}
			if p.applyReadyID == math.MaxUint64 {
				return DriveResult{}, runtime.fail(errors.New("raftmember: pipelined apply Ready ID exhausted"))
			}
			p.applyCurrent = p.applyQueue.pop()
			p.applyBegun = 0
			if err := p.beginApplyTask(); err != nil {
				return DriveResult{}, err
			}
		} else if runtime.node.Phase() == raftmodel.PhaseIdle && !p.applyFinished {
			// The previous task of an oversized message finished; continue
			// with its next run of entries before anything else.
			if err := p.beginApplyTask(); err != nil {
				return DriveResult{}, err
			}
		}
		if runtime.node.Phase() == raftmodel.PhaseEntriesApplied {
			return p.finishApplyTask()
		}
		requiresSettlement, err := runtime.node.NextApplyRequiresResultSettlement()
		if err != nil {
			return DriveResult{}, runtime.fail(err)
		}
		if requiresSettlement && (settle == nil || workspace == nil) {
			if settle == nil {
				return DriveResult{}, ErrResultSettlementRequired
			}
			return DriveResult{}, ErrReadyWorkspaceRequired
		}
		var normalWorkspace *raftmodel.NormalApplyBatchWorkspace
		if workspace != nil {
			normalWorkspace = &workspace.normal
		}
		applyRegion := trace.StartRegion(context.Background(), "raft.apply.execute")
		applied, applyErr := runtime.node.ApplyNextBatch(normalWorkspace)
		applyRegion.End()
		if applyErr != nil {
			if errors.Is(applyErr, raftmodel.ErrApplyDeferred) {
				return p.holdApplyTask()
			}
			return DriveResult{}, runtime.fail(applyErr)
		}
		if applied.Normal.Len() != 0 {
			return runtime.settleAppliedResults(settle)
		}
		if runtime.node.Phase() == raftmodel.PhaseEntriesApplied {
			return p.finishApplyTask()
		}
		return DriveResult{Kind: DriveEntry, ReadyID: p.applyReadyID}, nil
	}

driveDirect:
	if message, ok := p.directQueue.front(); ok {
		if message.GetType() == pb.MsgSnap {
			if err := p.sendSnapshotBaseProbe(message, send); err != nil {
				return DriveResult{}, err
			}
			p.directQueue.pop()
			return DriveResult{Kind: DriveMessage}, nil
		}
		if err := runtime.sendDirect(message, send); err != nil {
			return DriveResult{}, err
		}
		return DriveResult{Kind: DriveMessage}, nil
	}

	if err := runtime.reservePipelinedReady(); err != nil {
		return DriveResult{}, err
	}
	proposalCount := runtime.proposalBatchEntries
	proposalBytes := runtime.proposalBatchBytes
	ready, captured, err := runtime.node.CapturePipelinedReady()
	if err != nil {
		return DriveResult{}, runtime.fail(err)
	}
	if !captured {
		return DriveResult{}, nil
	}
	appendCount := 0
	applyCount := 0
	directCount := 0
	for _, message := range ready.Messages {
		switch message.GetType() {
		case pb.MsgStorageAppend:
			appendCount++
		case pb.MsgStorageApply:
			applyCount++
		default:
			directCount++
		}
	}
	if appendCount > 1 || applyCount > 1 ||
		p.appendOutstanding+appendCount > pipelinedAppendCapacity ||
		applyCount > p.applyQueue.remaining() || directCount > p.directQueue.remaining() {
		return DriveResult{}, runtime.fail(errors.New("raftmember: pipelined Ready exceeds fixed scheduler capacity"))
	}
	for _, message := range ready.Messages {
		switch message.GetType() {
		case pb.MsgStorageAppend:
			if err := p.enqueueAppend(message); err != nil {
				return DriveResult{}, err
			}
		case pb.MsgStorageApply:
			requiredAppendReadyID := p.appendReadyID
			if runtime.nodePersistence != nil {
				// On the node-wide sequencer, commit-only MsgStorageAppend
				// messages (MustSync=false, no entries/snapshot) are volatile
				// commit hints. Already-durable committed entries must not
				// stall apply behind that sequencer round-trip or an in-flight
				// fdatasync wave for another group/batch.
				requiredAppendReadyID = p.lastDurableAppendReadyID
			}
			if !p.applyQueue.push(pipelinedApplyTask{
				message: message, requiredAppendReadyID: requiredAppendReadyID,
			}) {
				return DriveResult{}, runtime.fail(errors.New("raftmember: pipelined apply ring overflow"))
			}
		default:
			if !p.directQueue.push(message) {
				return DriveResult{}, runtime.fail(errors.New("raftmember: pipelined direct ring overflow"))
			}
		}
	}
	runtime.proposalBatchEntries = 0
	runtime.proposalBatchBytes = 0
	runtime.releaseProposalMemory()
	runtime.node.ReleasePipelinedMessages(ready.Messages)
	result := DriveResult{Kind: DriveCaptured, ReadOutcomes: ready.ReadOutcomes,
		ProposalCount: proposalCount, ProposalBytes: proposalBytes}
	if len(ready.ReadOutcomes) != 0 {
		result.Kind = DriveReadStatesFinished
	}
	// The caller can detach one immediate packet in this capture turn.
	// Only an all-network Ready without proposals, outcomes or storage
	// is eligible. Keep the queue head on backpressure, exactly as above.
	if workspace != nil && workspace.SendReadHeartbeat && send != nil &&
		proposalCount == 0 && len(ready.ReadOutcomes) == 0 && appendCount == 0 && applyCount == 0 && directCount > 0 {
		if m, ok := p.directQueue.front(); ok && len(m.Context) == 8 && (m.GetType() == pb.MsgHeartbeat || m.GetType() == pb.MsgHeartbeatResp) {
			if err := runtime.sendDirect(m, send); err != nil {
				return DriveResult{}, err
			}
		}
	}
	return result, nil
}

func (runtime *Runtime) sendDirect(message *pb.Message, send func(OutboundMessage) error) error {
	p := runtime.pipelined
	if _, err := validateOrdinaryMessage(message); err != nil {
		return runtime.fail(err)
	}
	if send == nil {
		return errors.New("raftmember: nil outbound sink")
	}
	if err := send(OutboundMessage{Group: runtime.identity.Group,
		From: message.GetFrom(), To: message.GetTo(), Message: message}); err != nil {
		return err
	}
	runtime.tracePeerStage("send", message)
	p.directQueue.pop()
	if message.GetType() == pb.MsgHeartbeat || message.GetType() == pb.MsgHeartbeatResp {
		runtime.node.ReleaseHeartbeat(message)
	}
	return nil
}

// beginApplyTask hands the Node applyCurrent's next run of at most
// raftmodel.MaxMessageEntries committed entries.
func (p *pipelinedRuntime) beginApplyTask() error {
	runtime := p.runtime
	entries := p.applyCurrent.message.GetEntries()
	if p.applyBegun >= len(entries) {
		return runtime.fail(errors.New("raftmember: pipelined apply message has no remaining entries"))
	}
	if p.applyReadyID == math.MaxUint64 {
		return runtime.fail(errors.New("raftmember: pipelined apply Ready ID exhausted"))
	}
	end := min(p.applyBegun+raftmodel.MaxMessageEntries, len(entries))
	p.applyReadyID++
	if err := runtime.node.BeginPipelinedApply(p.applyReadyID, entries[p.applyBegun:end:end]); err != nil {
		return runtime.fail(err)
	}
	p.applyTaskStart = p.applyBegun
	p.applyBegun = end
	return nil
}

// holdApplyTask suspends the current task at the entry its state machine
// deferred. The unapplied remainder, starting at exactly that entry, is
// rebegun only after InstallSQLGeneration replaces the state machine at the
// unchanged publication. The apply message's responses stay undelivered, so
// RawNode never learns of an apply that did not happen.
func (p *pipelinedRuntime) holdApplyTask() (DriveResult, error) {
	runtime := p.runtime
	readyID := p.applyReadyID
	consumed, err := runtime.node.SuspendPipelinedApply()
	if err != nil {
		return DriveResult{}, runtime.fail(err)
	}
	if consumed < 0 || p.applyTaskStart+consumed >= p.applyBegun {
		return DriveResult{}, runtime.fail(errors.New("raftmember: deferred apply position out of task"))
	}
	p.applyBegun = p.applyTaskStart + consumed
	p.applyHeld = true
	return DriveResult{Kind: DriveEntriesFinished, ReadyID: readyID}, nil
}

// releaseApplyHold resumes a held apply task under a newly installed state
// machine.
func (p *pipelinedRuntime) releaseApplyHold() {
	if p != nil {
		p.applyHeld = false
	}
}

// finishApplyTask releases the Node's completed task. The message counts as
// applied, and its responses become deliverable, only after its last task.
func (p *pipelinedRuntime) finishApplyTask() (DriveResult, error) {
	readyID := p.applyReadyID
	if err := p.runtime.node.FinishPipelinedApply(); err != nil {
		return DriveResult{}, p.runtime.fail(err)
	}
	p.applyFinished = p.applyBegun == len(p.applyCurrent.message.GetEntries())
	return DriveResult{Kind: DriveEntriesFinished, ReadyID: readyID}, nil
}

// applyBetweenTasks reports an oversized apply message whose next task has
// not begun. Protocol input stays closed exactly as during one task, so no
// caller can observe a message half applied.
func (p *pipelinedRuntime) applyBetweenTasks() bool {
	return p != nil && p.applyCurrent.message != nil && !p.applyFinished && !p.applyHeld
}

func (p *pipelinedRuntime) quiescent() bool {
	return p == nil || (p.appendOutstanding == 0 && p.appendWork.len() == 0 &&
		p.appendDone.len() == 0 && p.appendCompleted.len() == 0 &&
		!p.nodeSubmission && p.nodeWorkCount == 0 &&
		p.applyQueue.len() == 0 && p.directQueue.len() == 0 &&
		p.applyCurrent.message == nil && !p.appendRetry)
}

// schemaSwapQuiescent is quiescent, except that a held apply task and the
// committed tasks queued behind it may remain: they are exactly the suffix
// the replacement state machine must apply, in order, from the unchanged
// publication.
func (p *pipelinedRuntime) schemaSwapQuiescent() bool {
	return p == nil || (p.appendOutstanding == 0 && p.appendWork.len() == 0 &&
		p.appendDone.len() == 0 && p.appendCompleted.len() == 0 &&
		!p.nodeSubmission && p.nodeWorkCount == 0 &&
		p.directQueue.len() == 0 && !p.appendRetry &&
		(p.applyHeld || (p.applyQueue.len() == 0 && p.applyCurrent.message == nil)))
}

// HasInFlightNodeSubmission reports whether this Runtime currently has an
// in-flight node persistence submission awaiting durable completion in
// NodeSubmissionSequencer. Schedulers may use this to coalesce arriving normal
// proposals into one multi-entry batch while the current fdatasync wave runs.
func (runtime *Runtime) HasInFlightNodeSubmission() bool {
	return runtime != nil && runtime.pipelined != nil &&
		runtime.nodePersistence != nil && runtime.pipelined.nodeSubmission
}

func (p *pipelinedRuntime) String() string {
	return fmt.Sprintf("append=%d/%d done=%d apply=%d completed=%d direct=%d",
		p.appendWork.len(), p.appendOutstanding, p.appendDone.len(), p.applyQueue.len(),
		p.appendCompleted.len(), p.directQueue.len())
}

func (p *pipelinedRuntime) sendSnapshotBaseProbe(message *pb.Message, send func(OutboundMessage) error) error {
	var sendErr error
	err := p.runtime.node.SendPipelinedSnapshotBaseProbe(message, func(probe *pb.Message) error {
		sendErr = p.deliverResponse(probe, send)
		return sendErr
	})
	if err != nil && sendErr == nil {
		return p.runtime.fail(err)
	}
	return err
}
