package raftmodel

import (
	"errors"
	"fmt"
	"math"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// HasReady reports whether CaptureReady would capture work.
func (n *Node) HasReady() (bool, error) {
	if err := n.requirePhase("HasReady", PhaseIdle); err != nil {
		return false, err
	}
	return n.raw.HasReady(), nil
}

// CaptureReady accepts exactly one Ready from RawNode. All protocol input is
// blocked until that Ready is advanced.
func (n *Node) CaptureReady() (bool, error) {
	if err := n.requirePhase("CaptureReady", PhaseIdle); err != nil {
		return false, err
	}
	if !n.raw.HasReady() {
		return false, nil
	}
	if n.readySeq == math.MaxUint64 {
		return false, errors.New("raftmodel: Ready ID exhausted")
	}
	n.closeElectionGatePristine()
	n.readySeq++
	n.readyID = n.readySeq
	n.ready = n.raw.Ready()
	n.messagePos = 0
	n.entryPos = 0
	n.readPos = 0
	n.snapshotBaseProbes = n.snapshotBaseProbes[:0]
	n.readyFromInput = false
	n.pendingInputCalls = 0
	n.pendingInputUnits = 0
	n.pendingInputBytes = 0
	if hasConfigurationEntry(n.ready.Entries) || hasConfigurationEntry(n.ready.CommittedEntries) {
		n.pendingConfChange = true
	}
	n.phase = PhaseCaptured
	return true, nil
}

// PersistReady crosses the stable-storage boundary. On error the Node remains
// captured and a caller may retry the same ReadyID.
func (n *Node) PersistReady() error {
	if err := n.requirePhase("PersistReady", PhaseCaptured); err != nil {
		return err
	}
	err := n.stable.Persist(PersistBatch{
		NodeIncarnation: n.incarnation,
		ReadyID:         n.readyID,
		HardState:       n.ready.HardState,
		Entries:         n.ready.Entries,
		Snapshot:        n.ready.Snapshot,
		MustSync:        n.ready.MustSync,
	})
	if err != nil {
		return &PersistError{ReadyID: n.readyID, Err: err}
	}
	n.phase = PhasePersisted
	return nil
}

// SendNextMessage synchronously hands at most one outbound message to send
// after the persistence boundary. The message is borrowed: send must consume
// or copy it before returning. A callback error does not advance messagePos, so
// retrying is safe at the Raft protocol layer but may duplicate a delivery if
// the callback sent externally before reporting its error.
func (n *Node) SendNextMessage(send func(*pb.Message) error) (bool, error) {
	if err := n.requirePhase("SendNextMessage", PhasePersisted); err != nil {
		return false, err
	}
	if n.messagePos == 0 {
		if err := n.validateOutboundMessages(); err != nil {
			return false, err
		}
	}
	if n.messagePos == len(n.ready.Messages) {
		return false, nil
	}
	if send == nil {
		return false, errors.New("raftmodel: nil message sink")
	}
	message := n.ready.Messages[n.messagePos]
	var baseProbe snapshotBaseProbe
	if message.GetType() == pb.MsgSnap {
		probe, err := n.snapshotBaseProbe(message)
		if err != nil {
			return false, err
		}
		baseProbe = snapshotBaseProbe{to: message.GetTo(), term: message.GetTerm()}
		message = probe
	}
	if err := send(message); err != nil {
		return false, fmt.Errorf("raftmodel: send Ready %d message %d: %w", n.readyID, n.messagePos, err)
	}
	if baseProbe.to != 0 {
		n.snapshotBaseProbes = append(n.snapshotBaseProbes, baseProbe)
	}
	n.messagePos++
	return true, nil
}

// FinishMessages closes the outbound-message stage after every message has
// been consumed. It is a separate operation so an empty batch and the cut after
// the final send remain explicit in deterministic traces.
func (n *Node) FinishMessages() error {
	if err := n.requirePhase("FinishMessages", PhasePersisted); err != nil {
		return err
	}
	if n.messagePos == 0 {
		if err := n.validateOutboundMessages(); err != nil {
			return err
		}
	}
	if n.messagePos != len(n.ready.Messages) {
		return fmt.Errorf("raftmodel: %d Ready messages remain unsent", len(n.ready.Messages)-n.messagePos)
	}
	n.phase = PhaseMessagesDrained
	return nil
}

// DrainMessages is a convenience wrapper over SendNextMessage and
// FinishMessages. Simulators should call the micro-step methods directly.
func (n *Node) DrainMessages(send func(*pb.Message) error) error {
	for {
		sent, err := n.SendNextMessage(send)
		if err != nil {
			return err
		}
		if !sent {
			return n.FinishMessages()
		}
	}
}

func (n *Node) validateOutboundMessages() error {
	for _, message := range n.ready.Messages {
		if message.GetType() == pb.MsgSnap {
			if _, err := n.snapshotBaseProbe(message); err != nil {
				return err
			}
		}
	}
	return nil
}

// snapshotBaseProbe validates that an outbound MsgSnap carries only the local
// metadata-only immutable base snapshot (empty Data, matching FirstIndex-1 and
// its Term) and converts it into an ordinary empty MsgApp base probe. No
// snapshot bytes or ConfState ever reach transport; AdvanceReady clears the
// snapshot pause with SnapshotFailure so only a real AppendEntries response
// from the peer can advance Match.
func (n *Node) snapshotBaseProbe(message *pb.Message) (*pb.Message, error) {
	if message == nil || message.GetType() != pb.MsgSnap ||
		message.GetFrom() != n.id || message.GetTo() == raft.None ||
		message.GetTo() == n.id || raft.IsLocalMsgTarget(message.GetTo()) ||
		message.GetTerm() == 0 || message.GetTerm() == math.MaxUint64 ||
		len(message.ProtoReflect().GetUnknown()) != 0 {
		return nil, &UnsupportedError{Feature: "snapshot transfer and ReportSnapshot lifecycle"}
	}
	snapshot := message.GetSnapshot()
	if snapshot == nil || len(snapshot.GetData()) != 0 {
		return nil, &UnsupportedError{Feature: "snapshot transfer and ReportSnapshot lifecycle"}
	}
	if err := validateSnapshotEnvelope(snapshot); err != nil {
		return nil, &UnsupportedError{Feature: "snapshot transfer and ReportSnapshot lifecycle"}
	}
	metadata := snapshot.GetMetadata()
	if metadata.GetTerm() > message.GetTerm() {
		return nil, &UnsupportedError{Feature: "snapshot transfer and ReportSnapshot lifecycle"}
	}
	first, err := n.stable.FirstIndex()
	if err != nil || first <= 1 {
		return nil, &UnsupportedError{Feature: "snapshot transfer and ReportSnapshot lifecycle"}
	}
	base := first - 1
	baseTerm, err := n.stable.Term(base)
	if err != nil || baseTerm == 0 || baseTerm == math.MaxUint64 {
		return nil, &UnsupportedError{Feature: "snapshot transfer and ReportSnapshot lifecycle"}
	}
	if metadata.GetIndex() != base || metadata.GetTerm() != baseTerm {
		return nil, &UnsupportedError{Feature: "snapshot transfer and ReportSnapshot lifecycle"}
	}
	from, to, term := message.GetFrom(), message.GetTo(), message.GetTerm()
	index, logTerm := base, baseTerm
	return &pb.Message{
		Type:    pb.MsgApp.Enum(),
		From:    &from,
		To:      &to,
		Term:    &term,
		Index:   &index,
		LogTerm: &logTerm,
		Commit:  &index,
	}, nil
}

// InstallSnapshot installs the Ready snapshot, if present, before any suffix
// entries. Snapshot support is intentionally only an integration port in this
// phase; creation, verification, and crash-atomic storage arrive with the WAL.
func (n *Node) InstallSnapshot() error {
	if err := n.requirePhase("InstallSnapshot", PhaseMessagesDrained); err != nil {
		return err
	}
	if raft.IsEmptySnap(n.ready.Snapshot) {
		n.phase = PhaseSnapshotInstalled
		return nil
	}
	snapshot := n.ready.Snapshot
	index := snapshot.GetMetadata().GetIndex()
	if err := n.validateSnapshot(snapshot); err != nil {
		return n.fail(PhaseSnapshotInstalled, index, err)
	}
	pub, err := n.machine.InstallSnapshot(snapshot)
	if err != nil {
		return n.fail(PhaseSnapshotInstalled, index, err)
	}
	if err := n.acceptSnapshotPublication(index, snapshot.GetMetadata().GetConfState(), pub); err != nil {
		return n.fail(PhaseSnapshotInstalled, index, err)
	}
	n.phase = PhaseSnapshotInstalled
	return nil
}

// RecordNextReadState records at most one quorum-confirmed ReadIndex barrier,
// exposing a deterministic crash cut between returned read states.
func (n *Node) RecordNextReadState() (bool, error) {
	if err := n.requirePhase("RecordReadStates", PhaseEntriesApplied); err != nil {
		return false, err
	}
	if n.readPos == len(n.ready.ReadStates) {
		return false, nil
	}
	state := n.ready.ReadStates[n.readPos]
	if state.Index == 0 {
		return false, n.fail(PhaseReadStatesRecorded, 0, errors.New("core returned zero ReadIndex barrier"))
	}
	key, keyOK := makeReadContextKey(state.RequestCtx)
	if !keyOK {
		return false, n.fail(PhaseReadStatesRecorded, state.Index, errors.New("invalid ReadIndex context returned by core"))
	}
	issue, ok := n.issuedReads[key]
	if !ok {
		if n.dropStaleReadState(key) {
			// Withdrawn on leadership loss; the owner already holds
			// its leadership-lost outcome. Consume the stale
			// response and continue with the remaining states.
			n.readPos++
			return true, nil
		}
		if n.dropDuplicateReadState(key) {
			// Already pending from an earlier delivery of this
			// same response. Consume and continue.
			n.readPos++
			return true, nil
		}
		return false, n.fail(PhaseReadStatesRecorded, state.Index, errors.New("unknown or duplicate ReadIndex context returned by core"))
	}
	delete(n.issuedReads, key)
	n.pendingReads = append(n.pendingReads, ReadBarrier{
		Context:     append([]byte(nil), state.RequestCtx...),
		Index:       state.Index,
		Term:        issue.term,
		Incarnation: issue.incarnation,
	})
	n.readPos++
	return true, nil
}

// FinishReadStates releases eligible barriers and cancels stale-leadership
// requests after every Ready ReadState has been recorded.
func (n *Node) FinishReadStates() ([]ReadOutcome, error) {
	if err := n.requirePhase("FinishReadStates", PhaseEntriesApplied); err != nil {
		return nil, err
	}
	if n.readPos != len(n.ready.ReadStates) {
		return nil, fmt.Errorf("raftmodel: %d Ready ReadStates remain unrecorded", len(n.ready.ReadStates)-n.readPos)
	}
	outcomes := n.cancelStaleIssuedReads()
	outcomes = append(outcomes, n.releaseReads()...)
	n.phase = PhaseReadStatesRecorded
	return outcomes, nil
}

// RecordReadStates is a convenience wrapper over RecordNextReadState and
// FinishReadStates.
func (n *Node) RecordReadStates() ([]ReadOutcome, error) {
	for {
		recorded, err := n.RecordNextReadState()
		if err != nil {
			return nil, err
		}
		if !recorded {
			return n.FinishReadStates()
		}
	}
}

// AdvanceReady acknowledges the fully persisted, sent, applied, and published
// Ready to the core and reopens protocol input.
func (n *Node) AdvanceReady() error {
	if err := n.requirePhase("AdvanceReady", PhaseReadStatesRecorded); err != nil {
		return err
	}
	n.raw.Advance(n.ready)
	if len(n.snapshotBaseProbes) != 0 {
		term, state := n.raw.TermAndState()
		if state == raft.StateLeader {
			for _, probe := range n.snapshotBaseProbes {
				if term == probe.term {
					// No snapshot was transferred. Clear its pause without asserting
					// that the peer installed anything; its append response is the sole proof.
					n.raw.ReportSnapshot(probe.to, raft.SnapshotFailure)
				}
			}
		}
		n.snapshotBaseProbes = n.snapshotBaseProbes[:0]
	}
	n.observeCommitAdvancement()
	n.ready = raft.Ready{}
	n.readyID = 0
	n.messagePos = 0
	n.entryPos = 0
	n.readPos = 0
	n.readyFromInput = false
	n.pendingInputCalls = 0
	n.pendingInputUnits = 0
	n.pendingInputBytes = 0
	n.phase = PhaseIdle
	return nil
}
