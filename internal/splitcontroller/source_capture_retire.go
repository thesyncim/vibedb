package splitcontroller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"

	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/splitcapture"
)

// SourceCaptureRetireProposer proposes one canonical retirement of the
// operation's capture activation on the source RF3 group. The body is derived
// from the committed activation row, so every retry carries identical bytes.
type SourceCaptureRetireProposer interface {
	ProposeSourceCaptureRetire(context.Context, OperationID, []byte) error
}

// SourceCaptureRetireProposerFactory serves the release sub-steps of the
// retained-prune action. Both methods run under the committed action wave and
// decide from the source's replicated session headers, never from a local
// journal, so any process that executes the wave resumes what another began.
//
// OpenSourceCaptureRetireProposer returns a proposer bound to the operation's
// retained-prune session as its replicated header describes it, and the
// handle release. It never opens a session.
//
// SettleSourceTopologySessions retires and releases the operation's
// retained-prune session and then its capture-activation session. A released
// or never-opened session is a no-op.
type SourceCaptureRetireProposerFactory interface {
	OpenSourceCaptureRetireProposer(
		context.Context, *Plan, Observation,
	) (SourceCaptureRetireProposer, func() error, error)
	SettleSourceTopologySessions(context.Context, *Plan, Observation) error
}

// ExecuteRetireCapture proposes CommandSplitCaptureRetire once for this
// operation's activation row. It returns nil without proposing when the local
// row no longer names the operation. The local prune cursor must be complete
// and byte-equal to the witness the action was issued for, so the retirement
// never runs ahead of the audited prune.
func (a *LocalSourceActions) ExecuteRetireCapture(
	ctx context.Context,
	plan *Plan,
	observed Observation,
	open func(context.Context) (SourceCaptureRetireProposer, func() error, error),
) error {
	if a == nil || ctx == nil || plan == nil || open == nil || plan.operation != a.store.operation ||
		observed.Certificate == nil || observed.Prune == nil {
		return ErrInvalidPlan
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	retire, pending, sealed, err := a.pendingCaptureRetire(plan)
	if err != nil || !pending {
		return err
	}
	if !sealed {
		return ErrTopologyConflict
	}
	certificate := *observed.Certificate
	cursor, _, present, err := a.store.LoadRetainedPrune(plan.partitioner, certificate)
	if err != nil {
		return err
	}
	if !present || plan.partitioner.VerifyRetainedPruneCompletion(
		certificate, [sha256.Size]byte(plan.operation), cursor,
	) != nil {
		return ErrTopologyConflict
	}
	local, localErr := rangesplit.AppendRetainedPruneCursor(nil, &cursor)
	witness, witnessErr := rangesplit.AppendRetainedPruneCursor(nil, observed.Prune)
	if localErr != nil || witnessErr != nil || !bytes.Equal(local, witness) {
		return errors.Join(ErrTopologyConflict, localErr, witnessErr)
	}
	body, err := splitcapture.AppendRetire(nil, retire)
	if err != nil {
		return err
	}
	proposer, release, err := open(ctx)
	if err != nil || proposer == nil || release == nil {
		if release != nil {
			err = errors.Join(err, release())
		}
		return errors.Join(ErrRemoteExecution, err)
	}
	err = proposer.ProposeSourceCaptureRetire(ctx, plan.operation, body)
	return errors.Join(err, release())
}

// ReclaimRetiredCapture reclaims one bounded batch of the backlog a retired
// capture left on this replica. It proposes nothing. A replica that has not
// yet applied the committed retirement still holds the activation row and
// reports done: applying the retirement detaches the capture and apply then
// drains its records. Calling it until done==true otherwise leaves the
// reserved collection empty.
func (a *LocalSourceActions) ReclaimRetiredCapture(plan *Plan, limit int) (bool, error) {
	if a == nil || plan == nil || plan.operation != a.store.operation {
		return false, ErrInvalidPlan
	}
	if limit <= 0 {
		limit = defaultCaptureReclaimBatchLimit
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	reclaimer, ok := a.runtime.(splitSourceCaptureReclaimer)
	if !ok {
		a.active = nil
		return true, nil
	}
	_, pending, sealed, err := a.pendingCaptureRetire(plan)
	if err != nil {
		return false, err
	}
	a.active = nil
	if pending || !sealed {
		return true, nil
	}
	captureCount, err := a.runtime.RangeSplitCaptureCount()
	if err != nil || captureCount == 0 {
		return err == nil, err
	}
	// A later split's activation drained this operation's records before its
	// capture attached; nothing of this operation remains.
	attached, err := reclaimer.ActiveRangeSplitCapture(plan.partitioner)
	if errors.Is(err, replicatedstate.ErrSplitCaptureActivation) || err == nil && attached != nil {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	header, found, err := reclaimer.RangeSplitCaptureHeaderDigest(plan.partitioner)
	if err != nil || !found {
		return err == nil, err
	}
	return reclaimer.ReclaimRetiredSplitCapture(header, uint64(plan.source.OwnershipEpoch), limit)
}

// pendingCaptureRetire reads the local committed activation row. pending
// reports that this operation's activation still exists and names the exact
// retirement body; sealed reports that the source binding is past the split.
func (a *LocalSourceActions) pendingCaptureRetire(plan *Plan) (splitcapture.Retire, bool, bool, error) {
	cut, err := a.runtime.RangeSplitSnapshot()
	if err != nil {
		return splitcapture.Retire{}, false, false, err
	}
	state := cut.State()
	record, found, err := cut.SplitCaptureActivationRecord()
	closeErr := cut.Close()
	if err != nil || closeErr != nil {
		return splitcapture.Retire{}, false, false, errors.Join(err, closeErr)
	}
	sealed := plan.sourceBindingSealed(state.Binding)
	if !found || record.Command.Operation != [32]byte(plan.operation) {
		return splitcapture.Retire{}, false, sealed, nil
	}
	if record.Command.PartitionerDigest != plan.partitioner.Digest() {
		return splitcapture.Retire{}, false, sealed, ErrTopologyConflict
	}
	return splitcapture.Retire{
		Operation: record.Command.Operation, PlanDigest: record.Command.PlanDigest,
		PartitionerDigest: record.Command.PartitionerDigest,
	}, true, sealed, nil
}
