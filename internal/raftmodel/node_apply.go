package raftmodel

import (
	"errors"
	"fmt"
	"math"

	pb "go.etcd.io/raft/v3/raftpb"
)

// ApplyNext applies at most one configuration entry in exact index order. A
// normal entry is refused before apply because this legacy result shape cannot
// expose the range token required for settlement. Drivers must use
// ApplyNextBatch for normal entries.
func (n *Node) ApplyNext() (Publication, bool, error) {
	if err := n.requirePhase("ApplyNext", PhaseSnapshotInstalled); err != nil {
		return Publication{}, false, err
	}
	if n.settlementCount != 0 {
		return Publication{}, false, ErrAppliedSettlementPending
	}
	if n.entryPos == len(n.ready.CommittedEntries) {
		n.phase = PhaseEntriesApplied
		return n.Published(), false, nil
	}
	entry := n.ready.CommittedEntries[n.entryPos]
	if entry != nil && entry.GetType() == pb.EntryType_EntryNormal {
		return Publication{}, false, ErrAppliedSettlementRequired
	}
	if err := n.applyEntry(entry); err != nil {
		return Publication{}, false, err
	}
	n.entryPos++
	if isConfigurationEntry(entry) {
		n.refreshPendingConfiguration()
	}
	if n.entryPos == len(n.ready.CommittedEntries) {
		n.phase = PhaseEntriesApplied
	}
	return n.Published(), true, nil
}

// NextApplyRequiresResultSettlement reports whether the next committed entry
// is normal. Drivers use this preflight to refuse result-bearing progress
// before apply when no settlement sink or batch workspace is available.
func (n *Node) NextApplyRequiresResultSettlement() (bool, error) {
	if err := n.requirePhase("NextApplyRequiresResultSettlement", PhaseSnapshotInstalled); err != nil {
		return false, err
	}
	if n.settlementCount != 0 {
		return false, ErrAppliedSettlementPending
	}
	if n.entryPos == len(n.ready.CommittedEntries) {
		return false, nil
	}
	entry := n.ready.CommittedEntries[n.entryPos]
	return entry != nil && entry.GetType() == pb.EntryType_EntryNormal, nil
}

// ApplyNextBatch applies one configuration entry, one fallback normal entry,
// or a bounded consecutive normal prefix. A published normal range remains a
// hard lifecycle boundary until SettleAppliedNormalBatch acknowledges it.
func (n *Node) ApplyNextBatch(workspace *NormalApplyBatchWorkspace) (ApplyBatchResult, error) {
	if err := n.requirePhase("ApplyNextBatch", PhaseSnapshotInstalled); err != nil {
		return ApplyBatchResult{}, err
	}
	if n.settlementCount != 0 {
		return ApplyBatchResult{}, ErrAppliedSettlementPending
	}
	if n.entryPos == len(n.ready.CommittedEntries) {
		n.phase = PhaseEntriesApplied
		return ApplyBatchResult{}, nil
	}

	n.applyDeferred = false
	start := n.entryPos
	first := n.ready.CommittedEntries[start]
	batchMachine, canBatch := n.machine.(NormalBatchStateMachine)
	if workspace != nil && canBatch && first != nil &&
		first.GetType() == pb.EntryType_EntryNormal {
		if count := n.selectNormalApplyBatch(workspace); count > 0 {
			result, handled, err := n.applyNormalBatchCandidate(start, count, first, batchMachine, workspace)
			if handled || err != nil {
				return result, err
			}
		}
	}

	if err := n.applyEntry(first); err != nil {
		return ApplyBatchResult{}, err
	}
	n.entryPos++
	result := ApplyBatchResult{Applied: 1}
	if first != nil && first.GetType() == pb.EntryType_EntryNormal {
		n.settlementReadyID = n.readyID
		n.settlementStart = start
		n.settlementCount = 1
		result.Normal = n.pendingAppliedNormalBatch()
		return result, nil
	}
	if isConfigurationEntry(first) {
		n.refreshPendingConfiguration()
	}
	if n.entryPos == len(n.ready.CommittedEntries) {
		n.phase = PhaseEntriesApplied
	}
	return result, nil
}

func (n *Node) applyNormalBatchCandidate(
	start, count int,
	first *pb.Entry,
	batchMachine NormalBatchStateMachine,
	workspace *NormalApplyBatchWorkspace,
) (ApplyBatchResult, bool, error) {
	entries := workspace.entries[:count]
	witnesses := workspace.witnesses[:count]
	workspace.completions.Reset()
	var applied int
	var publication Publication
	var err error
	if completionMachine, ok := n.machine.(NormalCompletionBatchStateMachine); ok {
		applied, publication, err = completionMachine.ApplyNormalBatchWithCompletions(
			entries, witnesses, &workspace.completions,
		)
	} else {
		applied, publication, err = batchMachine.ApplyNormalBatch(entries, witnesses)
	}
	if err != nil {
		workspace.completions.Reset()
		clear(entries)
		clear(witnesses)
		if errors.Is(err, ErrApplyDeferred) && applied == 0 && publication == (Publication{}) {
			return ApplyBatchResult{}, true, n.deferApply(first.GetIndex(), nil)
		}
		return ApplyBatchResult{}, true, n.fail(PhaseEntriesApplied, first.GetIndex(), err)
	}
	if applied < 0 || applied > count {
		workspace.completions.Reset()
		clear(entries)
		clear(witnesses)
		return ApplyBatchResult{}, true, n.fail(
			PhaseEntriesApplied, first.GetIndex(),
			fmt.Errorf("normal batch applied %d entries from candidate length %d", applied, count),
		)
	}
	if applied > 0 {
		for index := 0; index < count; index++ {
			completion, present := workspace.completions.Completion(index)
			if index >= applied && present || present && len(entries[index].Data) == 0 ||
				present && (len(completion) > MaxNormalApplyCompletionBytes || cap(completion) > MaxNormalApplyCompletionBytes) {
				workspace.completions.Reset()
				clear(entries)
				clear(witnesses)
				return ApplyBatchResult{}, true, n.fail(
					PhaseEntriesApplied, first.GetIndex(),
					errors.New("invalid normal batch completion bound"),
				)
			}
		}
		if err := n.acceptNormalBatchPublication(entries, witnesses, applied, publication); err != nil {
			clear(entries)
			clear(witnesses)
			return ApplyBatchResult{}, true, n.fail(PhaseEntriesApplied, first.GetIndex(), err)
		}
		for index := 0; index < applied; index++ {
			n.recordAppliedTerm(entries[index].Meta.Term)
		}
		clear(entries)
		clear(witnesses)
		n.entryPos += applied
		n.settlementReadyID = n.readyID
		n.settlementStart = start
		n.settlementCount = applied
		n.settlementCompletions = &workspace.completions
		return ApplyBatchResult{
			Applied: applied,
			Normal:  n.pendingAppliedNormalBatch(),
		}, true, nil
	}
	nonzeroWitness := -1
	for witnessIndex := range count {
		if witnesses[witnessIndex] != ([32]byte{}) {
			nonzeroWitness = witnessIndex
			break
		}
	}
	clear(entries)
	clear(witnesses)
	workspace.completions.Reset()
	if nonzeroWitness >= 0 {
		return ApplyBatchResult{}, true, n.fail(
			PhaseEntriesApplied, first.GetIndex(),
			fmt.Errorf("clean normal-batch boundary left witness %d nonzero", nonzeroWitness),
		)
	}
	if publication != (Publication{}) {
		return ApplyBatchResult{}, true, n.fail(
			PhaseEntriesApplied, first.GetIndex(),
			errors.New("clean normal-batch boundary returned a publication"),
		)
	}
	if appliedIndex := n.machine.Applied(); appliedIndex != n.published.Applied ||
		!equalPublication(n.machine.Published(), n.published) {
		return ApplyBatchResult{}, true, n.fail(
			PhaseEntriesApplied, first.GetIndex(),
			errors.New("clean normal-batch boundary changed publication"),
		)
	}
	return ApplyBatchResult{}, false, nil
}

func (n *Node) selectNormalApplyBatch(workspace *NormalApplyBatchWorkspace) int {
	count := 0
	totalBytes := 0
	for position := n.entryPos; position < len(n.ready.CommittedEntries) &&
		count < MaxNormalApplyBatchEntries; position++ {
		entry := n.ready.CommittedEntries[position]
		if entry == nil || entry.GetType() != pb.EntryType_EntryNormal {
			break
		}
		if n.published.Applied > math.MaxUint64-uint64(count)-1 {
			break
		}
		expected := n.published.Applied + uint64(count) + 1
		if entry.GetIndex() != expected || entry.GetTerm() == 0 {
			break
		}
		stamp, command, err := SplitEntryData(entry.GetData())
		if err != nil {
			break
		}
		entryBytes := len(command)
		if entryBytes > MaxNormalApplyBatchBytes-totalBytes {
			break
		}
		workspace.entries[count] = NormalApply{
			Meta: ApplyMeta{
				Index: entry.GetIndex(), Term: entry.GetTerm(), Type: entry.GetType(),
				Stamp: stamp,
			},
			Data: command,
		}
		totalBytes += entryBytes
		count++
	}
	return count
}

func (n *Node) pendingAppliedNormalBatch() AppliedNormalBatch {
	end := n.settlementStart + n.settlementCount
	return AppliedNormalBatch{
		owner: n, readyID: n.settlementReadyID,
		entries:     n.ready.CommittedEntries[n.settlementStart:end],
		publication: n.published,
		completion:  n.settlementCompletion,
		completions: n.settlementCompletions,
	}
}

// PendingAppliedNormalBatch returns the exact published normal range awaiting
// settlement. The boolean is false when no range is pending.
func (n *Node) PendingAppliedNormalBatch() (AppliedNormalBatch, bool) {
	if n == nil || n.settlementCount == 0 {
		return AppliedNormalBatch{}, false
	}
	return n.pendingAppliedNormalBatch(), true
}

// SettleAppliedNormalBatch acknowledges synchronous delivery of every result
// in the exact applied normal range. Only then may the Node apply another entry
// or release read states and advance the Ready.
func (n *Node) SettleAppliedNormalBatch(batch AppliedNormalBatch) error {
	if err := n.requirePhase("SettleAppliedNormalBatch", PhaseSnapshotInstalled); err != nil {
		return err
	}
	if n.settlementCount == 0 {
		return errors.New("raftmodel: no applied normal batch awaits settlement")
	}
	pending := n.pendingAppliedNormalBatch()
	if batch.owner != n || batch.readyID != pending.readyID ||
		len(batch.entries) != len(pending.entries) ||
		batch.FirstIndex() != pending.FirstIndex() || batch.LastIndex() != pending.LastIndex() ||
		!equalPublication(batch.publication, pending.publication) {
		return errors.New("raftmodel: applied normal batch settlement mismatch")
	}
	for index := range batch.entries {
		if batch.entries[index] != pending.entries[index] {
			return errors.New("raftmodel: applied normal batch settlement mismatch")
		}
	}
	n.settlementReadyID = 0
	n.settlementStart = 0
	n.settlementCount = 0
	n.settlementCompletion = nil
	n.settlementCompletions = nil
	if n.entryPos == len(n.ready.CommittedEntries) {
		n.phase = PhaseEntriesApplied
	}
	return nil
}

// ApplyCommitted drains committed entries while synchronously settling every
// normal range. A sink error leaves the exact range pending for retry.
func (n *Node) ApplyCommitted(
	workspace *NormalApplyBatchWorkspace,
	settle func(AppliedNormalBatch) error,
) error {
	for n.phase == PhaseSnapshotInstalled {
		if n.settlementCount != 0 {
			if settle == nil {
				return ErrAppliedSettlementRequired
			}
			batch := n.pendingAppliedNormalBatch()
			if err := settle(batch); err != nil {
				return err
			}
			if err := n.SettleAppliedNormalBatch(batch); err != nil {
				return err
			}
			continue
		}
		requiresSettlement, err := n.NextApplyRequiresResultSettlement()
		if err != nil {
			return err
		}
		if requiresSettlement && settle == nil {
			return ErrAppliedSettlementRequired
		}
		if requiresSettlement && workspace == nil {
			return errors.New("raftmodel: normal apply batch workspace is required")
		}
		result, err := n.ApplyNextBatch(workspace)
		if err != nil {
			return err
		}
		if result.Normal.Len() != 0 {
			if err := settle(result.Normal); err != nil {
				return err
			}
			if err := n.SettleAppliedNormalBatch(result.Normal); err != nil {
				return err
			}
		}
	}
	if n.phase != PhaseEntriesApplied {
		return n.requirePhase("ApplyCommitted", PhaseSnapshotInstalled)
	}
	return nil
}

func (n *Node) applyEntry(entry *pb.Entry) error {
	if entry == nil {
		return n.fail(PhaseEntriesApplied, 0, errors.New("nil committed entry"))
	}
	if n.published.Applied == math.MaxUint64 {
		return n.fail(PhaseEntriesApplied, entry.GetIndex(), errors.New("applied index exhausted"))
	}
	expected := n.published.Applied + 1
	if entry.GetIndex() != expected {
		return n.fail(PhaseEntriesApplied, entry.GetIndex(), fmt.Errorf("non-contiguous committed entry: want %d", expected))
	}
	if entry.GetTerm() == 0 {
		return n.fail(PhaseEntriesApplied, entry.GetIndex(), errors.New("committed entry has zero term"))
	}
	meta := ApplyMeta{Index: entry.GetIndex(), Term: entry.GetTerm(), Type: entry.GetType()}
	switch entry.GetType() {
	case pb.EntryType_EntryNormal:
		stamp, command, err := SplitEntryData(entry.GetData())
		if err != nil {
			return n.fail(PhaseEntriesApplied, meta.Index, err)
		}
		meta.Stamp = stamp
		var pub Publication
		var completion []byte
		if machine, ok := n.machine.(NormalCompletionStateMachine); ok {
			pub, completion, err = machine.ApplyNormalWithCompletion(meta, command)
		} else {
			pub, err = n.machine.ApplyNormal(meta, command)
		}
		if err != nil {
			if errors.Is(err, ErrApplyDeferred) && pub == (Publication{}) {
				return n.deferApply(meta.Index, completion)
			}
			return n.fail(PhaseEntriesApplied, meta.Index, err)
		}
		if len(completion) > MaxNormalApplyCompletionBytes || cap(completion) > MaxNormalApplyCompletionBytes ||
			(len(entry.GetData()) == 0 && len(completion) != 0) {
			return n.fail(PhaseEntriesApplied, meta.Index, errors.New("invalid normal apply completion bound"))
		}
		if err := n.acceptNormalPublication(meta, len(entry.GetData()) == 0, pub); err != nil {
			return n.fail(PhaseEntriesApplied, meta.Index, err)
		}
		n.recordAppliedTerm(meta.Term)
		n.settlementCompletion = completion
	case pb.EntryType_EntryConfChange, pb.EntryType_EntryConfChangeV2:
		change, err := decodeConfChange(entry)
		if err != nil {
			return n.fail(PhaseEntriesApplied, meta.Index, err)
		}
		if err := n.validateConfChange(change); err != nil {
			return n.fail(PhaseEntriesApplied, meta.Index, err)
		}
		predicted, err := n.preflightConfChange(change, meta.Index)
		if err != nil {
			return n.fail(PhaseEntriesApplied, meta.Index, err)
		}
		confState, err := applyConfChangeChecked(n.raw, change)
		n.observeCommitAdvancement()
		if err != nil {
			return n.fail(PhaseEntriesApplied, meta.Index, err)
		}
		if confState == nil {
			return n.fail(PhaseEntriesApplied, meta.Index, errors.New("core returned nil ConfState"))
		}
		if err := predicted.Equivalent(confState); err != nil {
			return n.fail(PhaseEntriesApplied, meta.Index, fmt.Errorf("core ConfState differs from preflight: %w", err))
		}
		if err := ValidateConfState(confState, meta.Index); err != nil {
			return n.fail(PhaseEntriesApplied, meta.Index, fmt.Errorf("core ConfState is invalid: %w", err))
		}
		pub, err := n.machine.ApplyConfiguration(meta, confState)
		if err != nil {
			return n.fail(PhaseEntriesApplied, meta.Index, err)
		}
		if err := n.acceptConfigurationPublication(meta, confState, pub); err != nil {
			return n.fail(PhaseEntriesApplied, meta.Index, err)
		}
		n.recordAppliedTerm(meta.Term)
	default:
		return n.fail(PhaseEntriesApplied, meta.Index, fmt.Errorf("unknown committed entry type %d", entry.GetType()))
	}
	return nil
}

// deferApply accepts a state machine's refusal to apply the normal entry at
// index only when that refusal is provably side-effect free: no completion and
// an unchanged applied publication. The entry stays at entryPos, so it can
// neither be skipped nor be observed as applied.
func (n *Node) deferApply(index uint64, completion []byte) error {
	if len(completion) != 0 || n.machine.Applied() != n.published.Applied ||
		!equalPublication(n.machine.Published(), n.published) {
		return n.fail(PhaseEntriesApplied, index, errors.New("deferred apply changed publication"))
	}
	n.applyDeferred = true
	return ErrApplyDeferred
}

func (n *Node) recordAppliedTerm(term uint64) {
	n.stamps.applied(term)
	n.observeCurrentTerm()
	if term != 0 && term == n.observedTerm {
		n.currentTermCommit = true
	}
}

func hasConfigurationEntry(entries []*pb.Entry) bool {
	for _, entry := range entries {
		if isConfigurationEntry(entry) {
			return true
		}
	}
	return false
}

func (n *Node) refreshPendingConfiguration() {
	if n == nil {
		return
	}
	for index := n.entryPos; index < len(n.ready.CommittedEntries); index++ {
		if isConfigurationEntry(n.ready.CommittedEntries[index]) {
			return
		}
	}
	for _, entry := range n.ready.Entries {
		if isConfigurationEntry(entry) && entry.GetIndex() > n.published.Applied {
			return
		}
	}
	n.pendingConfChange = false
}

func isConfigurationEntry(entry *pb.Entry) bool {
	return entry != nil && (entry.GetType() == pb.EntryType_EntryConfChange ||
		entry.GetType() == pb.EntryType_EntryConfChangeV2)
}
