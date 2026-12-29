package raftmember

import (
	"errors"
	"math"

	"go.etcd.io/raft/v3"
)

// LeaderTransferGuard is an opaque, single-use preparation capability for a
// leadership handoff. It binds the target to this exact Runtime incarnation,
// current Raft term, and a monotonic owner sequence. A guard does not imply
// that RawNode accepted the transfer or that leadership has moved.
//
// The fields intentionally remain private. Callers may retain and pass the
// value between PrepareLeaderTransfer, CheckLeaderTransferReady,
// TransferLeader, and CancelLeaderTransfer, but cannot manufacture a valid
// capability for another Runtime or term.
type LeaderTransferGuard struct {
	group           GroupKey
	instance        *Runtime
	memberID        uint64
	nodeIncarnation uint64
	term            uint64
	target          uint64
	sequence        uint64
}

type leaderTransferPhase uint8

const (
	leaderTransferDraining leaderTransferPhase = iota + 1
	leaderTransferRaftPending
)

type leaderTransferState struct {
	guard LeaderTransferGuard
	phase leaderTransferPhase
	// pendingTicks counts leader ticks since RawNode admitted the transfer.
	pendingTicks uint32
	// authorityRefused records that readiness was refused at least once by
	// a live read-authority promise or an unproven target; see
	// holdRoundsForCanceledTransfer.
	authorityRefused bool
}

// PrepareLeaderTransfer reserves one explicit handoff to a configured voter.
// Preparation is deliberately separate from RawNode admission: it revokes
// local read-authority rounds while preserving the durable promise/quarantine,
// then lets the owner retry readiness after that bounded election gate ends.
// No Raft input is attempted by this method.
func (runtime *Runtime) PrepareLeaderTransfer(
	transferee uint64,
) (LeaderTransferGuard, error) {
	// Validate the target before observing or changing any existing lifecycle.
	// An invalid request must remain side-effect free, including when a stale
	// guard is being refreshed by a term/role observation.
	if err := runtime.checkUsable(); err != nil {
		return LeaderTransferGuard{}, err
	}
	if err := runtime.node.ValidateLeaderTransferTarget(transferee); err != nil {
		return LeaderTransferGuard{}, err
	}
	// Preparation does not enter RawNode or reserve a protocol input. It may
	// therefore cross a captured Ready window; only the result-settlement fence
	// remains hard. The owner retains the guard until CheckLeaderTransferReady
	// observes an empty window immediately before admission.
	if _, pending := runtime.pendingAppliedResults(); pending {
		return LeaderTransferGuard{}, ErrResultSettlementPending
	}
	runtime.refreshLeaderTransfer()
	if runtime.leaderTransfer != nil {
		return LeaderTransferGuard{}, ErrLeaderTransferAlreadyPrepared
	}
	status := runtime.node.Status()
	if runtime.leaderTransferSequence == math.MaxUint64 {
		return LeaderTransferGuard{}, ErrLeaderTransferGuard
	}
	runtime.leaderTransferSequence++
	guard := LeaderTransferGuard{
		group: runtime.identity.Group, instance: runtime,
		memberID:        runtime.identity.MemberID,
		nodeIncarnation: runtime.identity.NodeIncarnation, term: status.GetTerm(),
		target: transferee, sequence: runtime.leaderTransferSequence,
	}
	// The preparation owns the throughput-only read optimization for the
	// entire pre-admission wait. PromiseBook and CheckedClock remain untouched:
	// the normal election gate must still enforce the exact quarantine/promise
	// expiry before RawNode can accept the transfer.
	runtime.invalidateAuthority()
	runtime.leaderTransfer = &leaderTransferState{
		guard: guard, phase: leaderTransferDraining,
	}
	return guard, nil
}

func leaderActiveAtTerm(status raft.BasicStatus, memberID, term uint64) bool {
	return status.GetTerm() == term && status.ID == memberID &&
		status.Lead == memberID && status.RaftState == raft.StateLeader
}

func (runtime *Runtime) requireDrainingGuard(guard LeaderTransferGuard) (*leaderTransferState, error) {
	if err := runtime.checkUsable(); err != nil {
		return nil, err
	}
	runtime.refreshLeaderTransfer()
	state := runtime.leaderTransfer
	if state == nil || !runtime.matchesLeaderTransfer(state, guard) {
		return nil, ErrLeaderTransferGuard
	}
	return state, nil
}

// CheckLeaderTransferReady performs the read-only final admission check for a
// prepared guard. It is safe to retry while the authority promise or a Ready
// boundary is still active; it admits no Raft input and does not release or
// renew the authority promise.
func (runtime *Runtime) CheckLeaderTransferReady(guard LeaderTransferGuard) error {
	state, err := runtime.requireDrainingGuard(guard)
	if err != nil {
		return err
	}
	if state.phase != leaderTransferDraining {
		return ErrLeaderTransferGuard
	}
	if err := runtime.requireEmptyInputWindow(); err != nil {
		return err
	}
	if !leaderActiveAtTerm(runtime.node.Status(), guard.memberID, guard.term) {
		return ErrLeaderTransferGuard
	}
	err = runtime.node.CheckLeaderTransferReady(guard.target)
	if err == nil {
		err = runtime.proveLeaderTransferTarget(guard.target)
	}
	// Sticky for the preparation: a later poll refused for another reason
	// does not mean authority stopped holding the transfer back. (A Ready
	// window refusal returns above and leaves the flag as it was.)
	if errors.Is(err, ErrAuthorityElectionBlocked) || errors.Is(err, ErrLeaderTransferTargetUnproven) {
		state.authorityRefused = true
	}
	return err
}

// TransferLeader consumes a matching prepared guard at the synchronous
// RawNode admission boundary. A nil error means only that RawNode accepted the
// request; leadership completion remains observable through Runtime.Status.
func (runtime *Runtime) TransferLeader(guard LeaderTransferGuard) error {
	state, err := runtime.requireDrainingGuard(guard)
	if err != nil {
		return err
	}
	if state.phase != leaderTransferDraining {
		return ErrLeaderTransferInProgress
	}
	if err := runtime.requireEmptyInputWindow(); err != nil {
		return err
	}
	if err := runtime.node.CheckLeaderTransferReady(guard.target); err != nil {
		return err
	}
	// The proof is part of the guard: it is checked here, at admission, not
	// only where the transfer was planned.
	if err := runtime.proveLeaderTransferTarget(guard.target); err != nil {
		return err
	}
	if err := runtime.node.TransferLeader(guard.target); err != nil {
		return err
	}
	// Keep the same guard until RawNode's status proves that the transfer has
	// changed term/role, or until this Runtime aborts it at
	// LeaderTransferAbortTicks. A caller cannot cancel or replay a consumed
	// guard; LeaderTransferOutcomeFor reports how it settled.
	state.phase = leaderTransferRaftPending
	state.pendingTicks = 0
	runtime.leaderTransferStats.Admitted++
	runtime.refreshAuthority()
	return nil
}

// CancelLeaderTransfer releases only a matching pre-admission guard. It does
// not require an empty Ready window because cancellation itself performs no
// Raft operation. A consumed guard remains owned by the protocol until status
// observes its terminal edge.
func (runtime *Runtime) CancelLeaderTransfer(guard LeaderTransferGuard) error {
	if err := runtime.checkLeaderTransferUsable(); err != nil {
		return err
	}
	runtime.refreshLeaderTransfer()
	state := runtime.leaderTransfer
	if state == nil || !runtime.matchesLeaderTransfer(state, guard) {
		return ErrLeaderTransferGuard
	}
	if state.phase != leaderTransferDraining {
		return ErrLeaderTransferInProgress
	}
	runtime.leaderTransfer = nil
	if state.authorityRefused {
		runtime.holdRoundsForCanceledTransfer()
	}
	return nil
}

func (runtime *Runtime) matchesLeaderTransfer(
	state *leaderTransferState, guard LeaderTransferGuard,
) bool {
	return state != nil && state.guard == guard &&
		guard.group == runtime.identity.Group && guard.instance == runtime &&
		guard.memberID == runtime.identity.MemberID &&
		guard.nodeIncarnation == runtime.identity.NodeIncarnation && guard.term != 0 &&
		guard.target != 0 && guard.sequence != 0
}

// LeaderTransferPending reports whether this Runtime retains a finite
// preparation or an admitted RawNode handoff. It is a serialized owner query
// used by Host removal and diagnostics; it never performs a new transfer.
func (runtime *Runtime) LeaderTransferPending() bool {
	if runtime == nil || runtime.node == nil || runtime.state.isStoppingOrClosed() {
		return false
	}
	runtime.refreshLeaderTransfer()
	return runtime.leaderTransfer != nil
}

// refreshLeaderTransfer observes the only protocol edges that can settle a
// finite handoff guard. A pre-admission drain survives Ready and promise
// retries; once RawNode accepted the request, a same-term local-leader status
// with no LeadTransferee is the genuine timeout edge that permits a fresh
// preparation. No old token or guard is revived.
func (runtime *Runtime) refreshLeaderTransfer() {
	if runtime == nil || runtime.leaderTransfer == nil || runtime.node == nil {
		return
	}
	state := runtime.leaderTransfer
	status := runtime.node.Status()
	if runtime.refreshLeaderTransferOutcome(state, status) {
		return
	}
	if !leaderActiveAtTerm(status, state.guard.memberID, state.guard.term) {
		runtime.leaderTransfer = nil
	}
}
