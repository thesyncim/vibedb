package raftmember

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// AppliedBatch is the exact atomically published normal-entry range offered to
// a settlement sink. Entry data and the final ConfState are borrowed until the
// next DriveReady call. A sink must not mutate or retain borrowed values.
type AppliedBatch struct {
	normal raftmodel.AppliedNormalBatch
	apply  *sqldriver.ReplicatedApply
	source AppliedBatchSource
}

// AppliedBatchCompletionWorkspace owns one reusable exact completion cut for a
// serialized AppliedBatch settlement. The zero value is ready for use. It is
// single-consumer, must not be copied, and retains only bounded snapshot
// scratch between batches.
type AppliedBatchCompletionWorkspace struct {
	apply  sqldriver.CompletionLookupWorkspace
	owner  *sqldriver.ReplicatedApply
	source AppliedBatchSource
	direct bool
}

// AppliedBatchSource is the fixed identity of one applied Ready interval.
// ReadyID is scoped by the exact local member store and Node incarnation.
type AppliedBatchSource struct {
	// Group is the exact GroupKey of the Runtime that published the interval.
	Group                GroupKey
	AllocationGeneration uint64
	MemberID             uint64
	StoreID              [16]byte
	NodeIncarnation      uint64
	ReadyID              uint64
	FirstIndex           uint64
	LastIndex            uint64
	FinalDataChainDigest [32]byte
}

// Owner returns the exact Runtime identity that published this interval.
func (source AppliedBatchSource) Owner() AppliedSourceOwner {
	return AppliedSourceOwner{
		Group: source.Group, AllocationGeneration: source.AllocationGeneration,
		MemberID: source.MemberID, StoreID: source.StoreID,
		NodeIncarnation: source.NodeIncarnation,
	}
}

// Len returns the number of applied normal entries awaiting settlement.
func (batch AppliedBatch) Len() int { return batch.normal.Len() }

// Group returns the exact logical group whose entries were published.
func (batch AppliedBatch) Group() GroupKey { return batch.source.Group }

// Source returns the exact local member and applied Ready interval.
func (batch AppliedBatch) Source() AppliedBatchSource { return batch.source }

// ReadyID identifies the Ready containing the applied range.
func (batch AppliedBatch) ReadyID() uint64 { return batch.normal.ReadyID() }

// FirstIndex returns the first applied index, or zero for an empty value.
func (batch AppliedBatch) FirstIndex() uint64 { return batch.normal.FirstIndex() }

// LastIndex returns the final applied index, or zero for an empty value.
func (batch AppliedBatch) LastIndex() uint64 { return batch.normal.LastIndex() }

// Entry returns one borrowed normal-entry input.
func (batch AppliedBatch) Entry(index int) (raftmodel.NormalApply, bool) {
	return batch.normal.Entry(index)
}

// Refusal returns the optional advisory MutationRefusal bytes recorded for
// entry index during apply.
func (batch AppliedBatch) Refusal(index int) ([]byte, bool) {
	return batch.normal.Refusal(index)
}

// ReturnDocs returns the optional encoded ReturnDocs frame recorded for entry
// index during apply.
func (batch AppliedBatch) ReturnDocs(index int) ([]byte, bool) {
	return batch.normal.ReturnDocs(index)
}

// FinalPublication returns the sole reader-visible publication for the range.
// Its ConfState is borrowed and immutable.
func (batch AppliedBatch) FinalPublication() raftmodel.Publication {
	return batch.normal.FinalPublication()
}

// LookupCompletion resolves the owned deterministic completion for one
// nonempty command. hasCommand is false for an empty Raft no-op. The lookup is
// intentionally performed only when a serving settlement sink needs it.
func (batch AppliedBatch) LookupCompletion(
	index int,
) (lookup replicatedstate.CompletionLookup, hasCommand bool, err error) {
	entry, ok := batch.normal.Entry(index)
	if !ok {
		return replicatedstate.CompletionLookup{}, false, errors.New("raftmember: applied result index out of range")
	}
	if len(entry.Data) == 0 {
		return replicatedstate.CompletionLookup{}, false, nil
	}
	if batch.apply == nil {
		return replicatedstate.CompletionLookup{}, true, ErrRuntimeClosed
	}
	if completion, ok := batch.normal.Completion(index); ok {
		lookup, err = lookupOriginalCompletion(entry, completion, nil, false)
		return lookup, true, err
	}
	lookup, err = batch.apply.LookupCompletion(entry.Data)
	return lookup, true, err
}

// LookupCompletionInto is LookupCompletion with caller-owned result storage.
func (batch AppliedBatch) LookupCompletionInto(
	index int,
	dst []byte,
) (lookup replicatedstate.CompletionLookup, hasCommand bool, err error) {
	entry, ok := batch.normal.Entry(index)
	if !ok {
		return replicatedstate.CompletionLookup{}, false, errors.New("raftmember: applied result index out of range")
	}
	if len(entry.Data) == 0 {
		return replicatedstate.CompletionLookup{}, false, nil
	}
	if batch.apply == nil {
		return replicatedstate.CompletionLookup{}, true, ErrRuntimeClosed
	}
	if completion, ok := batch.normal.Completion(index); ok {
		lookup, err = lookupOriginalCompletion(entry, completion, dst, true)
		return lookup, true, err
	}
	lookup, err = batch.apply.LookupCompletionInto(entry.Data, dst)
	return lookup, true, err
}

// BeginCompletionLookup captures one exact durable cut for every completion
// lookup subsequently made through workspace for this AppliedBatch.
func (batch AppliedBatch) BeginCompletionLookup(
	workspace *AppliedBatchCompletionWorkspace,
) error {
	if batch.apply == nil {
		return ErrRuntimeClosed
	}
	if workspace == nil || workspace.owner != nil {
		return replicatedstate.ErrCompletionWorkspaceBusy
	}
	if batch.normal.HasCompletionForEveryCommand() {
		workspace.owner = batch.apply
		workspace.source = batch.source
		workspace.direct = true
		return nil
	}
	if err := batch.apply.BeginCompletionLookupBatch(
		&workspace.apply, batch.FinalPublication(),
	); err != nil {
		return err
	}
	workspace.owner = batch.apply
	workspace.source = batch.source
	workspace.direct = false
	return nil
}

// LookupCompletionIntoWorkspace is LookupCompletionInto through the exact cut
// captured by BeginCompletionLookup.
func (batch AppliedBatch) LookupCompletionIntoWorkspace(
	workspace *AppliedBatchCompletionWorkspace,
	index int,
	dst []byte,
) (lookup replicatedstate.CompletionLookup, hasCommand bool, err error) {
	if workspace == nil || workspace.owner != batch.apply || workspace.source != batch.source {
		return replicatedstate.CompletionLookup{}, false, replicatedstate.ErrCompletionWorkspaceBusy
	}
	entry, ok := batch.normal.Entry(index)
	if !ok {
		return replicatedstate.CompletionLookup{}, false, errors.New("raftmember: applied result index out of range")
	}
	if len(entry.Data) == 0 {
		return replicatedstate.CompletionLookup{}, false, nil
	}
	if completion, ok := batch.normal.Completion(index); ok {
		lookup, err = lookupOriginalCompletion(entry, completion, dst, true)
		return lookup, true, err
	}
	lookup, err = batch.apply.LookupCompletionIntoWorkspace(&workspace.apply, entry.Data, dst)
	return lookup, true, err
}

// Original results belong to the pending settlement token, not the current
// storage cut. Copy out so sinks cannot mutate a later settlement retry.
func lookupOriginalCompletion(
	entry raftmodel.NormalApply, completion, dst []byte, into bool,
) (replicatedstate.CompletionLookup, error) {
	command, err := replication.OpenCommand(entry.Data)
	if err != nil {
		return replicatedstate.CompletionLookup{}, err
	}
	if into && (cap(dst) < replicatedstate.MaxCompletionEnvelopeBytes || cap(dst) < len(completion)) {
		return replicatedstate.CompletionLookup{}, replicatedstate.ErrCompletionBufferSmall
	}
	return replicatedstate.CompletionLookup{
		Key:   replicatedstate.SessionKey(command.AuthorityClass, command.Tenant, command.ClientID),
		Bytes: append(dst[:0], completion...), AppliedSequence: entry.Meta.Index,
	}, nil
}

// EndCompletionLookup releases the exact durable cut. The workspace remains
// warm for a later AppliedBatch.
func (batch AppliedBatch) EndCompletionLookup(
	workspace *AppliedBatchCompletionWorkspace,
) error {
	if workspace == nil || workspace.owner != batch.apply || workspace.source != batch.source {
		return replicatedstate.ErrCompletionWorkspaceBusy
	}
	workspace.owner = nil
	workspace.source = AppliedBatchSource{}
	if workspace.direct {
		workspace.direct = false
		return nil
	}
	return batch.apply.EndCompletionLookupBatch(&workspace.apply)
}

// Release drops every inactive reusable snapshot buffer retained by workspace.
func (workspace *AppliedBatchCompletionWorkspace) Release() error {
	if workspace == nil {
		return nil
	}
	if workspace.owner != nil {
		return replicatedstate.ErrCompletionWorkspaceBusy
	}
	workspace.source = AppliedBatchSource{}
	workspace.direct = false
	return workspace.apply.Release()
}

// ResultSettlementSink runs synchronously after apply publication and before
// read-state release or Ready advancement. A sink must not retain borrowed
// values or re-enter the Runtime. Returning an error is terminal unless it was
// produced by RetryResultSettlement. A retry receives the identical source and
// range, so every sink must be idempotent.
type ResultSettlementSink func(AppliedBatch) error

type retryableResultSettlement struct {
	cause error
}

func (failure retryableResultSettlement) Error() string {
	return failure.cause.Error()
}

func (failure retryableResultSettlement) Unwrap() []error {
	return []error{ErrRetryableResultSettlement, failure.cause}
}

// RetryResultSettlement marks a sink failure whose side effects may be
// outcome-unknown and whose identical source and range must be retried.
func RetryResultSettlement(cause error) error {
	if cause == nil {
		cause = errors.New("unspecified retryable settlement failure")
	}
	return retryableResultSettlement{cause: cause}
}

func (runtime *Runtime) settleAppliedResults(
	settle ResultSettlementSink,
) (DriveResult, error) {
	batch, pending := runtime.pendingAppliedResults()
	if !pending {
		return DriveResult{}, runtime.fail(errors.New("settlement called without a pending applied range"))
	}
	if settle == nil {
		return DriveResult{}, ErrResultSettlementRequired
	}
	if err := settle(batch); err != nil {
		if errors.Is(err, ErrRetryableResultSettlement) {
			return DriveResult{}, errors.Join(ErrResultSettlementRejected, err)
		}
		return DriveResult{}, runtime.fail(err)
	}
	if err := runtime.node.SettleAppliedNormalBatch(batch.normal); err != nil {
		return DriveResult{}, runtime.fail(err)
	}
	return DriveResult{
		Kind: DriveNormalBatch, ReadyID: batch.ReadyID(), Applied: batch,
	}, nil
}

func (runtime *Runtime) pendingAppliedResults() (AppliedBatch, bool) {
	if runtime == nil || runtime.node == nil {
		return AppliedBatch{}, false
	}
	normal, pending := runtime.node.PendingAppliedNormalBatch()
	if !pending {
		return AppliedBatch{}, false
	}
	return AppliedBatch{
		normal: normal,
		apply:  runtime.apply,
		source: AppliedBatchSource{
			Group:                runtime.identity.Group,
			AllocationGeneration: runtime.identity.AllocationGeneration,
			MemberID:             runtime.identity.MemberID, StoreID: runtime.identity.StoreID,
			NodeIncarnation: runtime.identity.NodeIncarnation,
			ReadyID:         normal.ReadyID(), FirstIndex: normal.FirstIndex(), LastIndex: normal.LastIndex(),
			FinalDataChainDigest: normal.FinalPublication().DataChainDigest,
		},
	}, true
}

// HasPendingResultSettlement reports whether Close and all later protocol work
// are blocked on one live, retryable, already-published applied range. A
// terminal Runtime failure may still retain an in-memory pending range, but it
// cannot be retried and does not prevent resource teardown.
func (runtime *Runtime) HasPendingResultSettlement() bool {
	if runtime == nil || runtime.failure != nil {
		return false
	}
	_, pending := runtime.pendingAppliedResults()
	return pending
}
