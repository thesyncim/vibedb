package splitcontroller

import (
	"context"
	"errors"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/splitcapture"
)

// SourceCaptureRetireProposer durably settles one canonical retirement of the
// operation's capture activation on the source RF3 group. The body is derived
// from the committed activation row, so every retry carries identical bytes.
type SourceCaptureRetireProposer interface {
	ProposeSourceCaptureRetire(context.Context, OperationID, []byte) error
}

// SourceCaptureRetireProposerFactory opens the operation-scoped topology
// session for the retirement and returns its exact handle release. observed is
// the post-cutover observation of the retained source, whose route fence is
// the sealed binding the retirement must carry.
//
// SettleSourceTopologySessions retires and releases every topology session
// the operation opened on the source (capture activation and retained prune),
// deciding from the replicated session header so any source replica can
// finish a settlement another began. A released or never-opened session is a
// no-op; it never opens a session to retire it.
type SourceCaptureRetireProposerFactory interface {
	OpenSourceCaptureRetireProposer(
		context.Context, *Plan, Observation,
	) (SourceCaptureRetireProposer, func() error, error)
	SettleSourceTopologySessions(context.Context, *Plan, Observation) error
}

// RF3SourceCaptureRetireProposer proposes the retirement through the
// operation's retained-prune topology session: that session is the one bound to
// the sealed source binding, and the retirement is the last command it carries.
type RF3SourceCaptureRetireProposer struct {
	operation OperationID
	session   *gateway.NativeSession
	tenant    []byte
	clientID  replication.ID128
}

func NewRF3SourceCaptureRetireProposer(
	operation OperationID,
	session *gateway.NativeSession,
) (*RF3SourceCaptureRetireProposer, error) {
	if operation == (OperationID{}) || session == nil || !session.Status().Active {
		return nil, ErrInvalidPlan
	}
	return &RF3SourceCaptureRetireProposer{
		operation: operation, session: session,
		tenant: RetainedPruneTenant(operation), clientID: RetainedPruneClientID(operation),
	}, nil
}

func (p *RF3SourceCaptureRetireProposer) ProposeSourceCaptureRetire(
	ctx context.Context,
	operation OperationID,
	body []byte,
) error {
	retire, openErr := splitcapture.OpenRetire(body)
	if p == nil || ctx == nil || operation != p.operation || openErr != nil ||
		retire.Operation != [32]byte(operation) {
		return errors.Join(ErrInvalidPlan, openErr)
	}
	var result gateway.NativeResult
	var err error
	if p.session.Status().Pending {
		pending, pendingErr := replication.OpenCommand(p.session.PendingCommand())
		if pendingErr != nil {
			return errors.Join(ErrInvalidPlan, pendingErr, gateway.ErrNativeCommandPending)
		}
		if pending.Kind() != replication.CommandSplitCaptureRetire ||
			string(pending.SplitCaptureRetireBytes()) != string(body) ||
			pending.AuthorityClass != replication.CommandAuthorityTopology {
			// The session's earlier command (a prune batch) is still unsettled.
			// It settles first, then the retirement is proposed fresh.
			if _, err = p.session.RetryPending(ctx); err != nil {
				return err
			}
			result, err = p.session.SplitCaptureRetire(ctx, body)
		} else {
			// The journal owns the exact bytes of an outcome-unknown retirement.
			result, err = p.session.RetryPending(ctx)
		}
	} else {
		result, err = p.session.SplitCaptureRetire(ctx, body)
	}
	if err != nil {
		return err
	}
	if result.Completion.ResultCode != replicatedstate.ResultApplied || result.Outcome.AppliedIndex == 0 {
		return ErrTopologyConflict
	}
	return nil
}

var _ SourceCaptureRetireProposer = (*RF3SourceCaptureRetireProposer)(nil)

// ErrCaptureRetireUnavailable reports that this process holds no authority to
// propose the retirement (its topology proposals are proxied through a
// gateway action step, and a terminal operation has none). Terminal
// retirement then leaves the capture to another replica's executor.
var ErrCaptureRetireUnavailable = errors.New("splitcontroller: capture retirement has no proposer authority here")

// errCaptureRetireProposer reports that the retirement still has to be
// proposed and the caller supplied no proposer.
var errCaptureRetireProposer = errors.New("splitcontroller: capture retirement needs a proposer")

// errCaptureRetireApplying reports that the retirement committed on the group
// and this replica has not applied it yet.
var errCaptureRetireApplying = errors.New("splitcontroller: capture retirement not yet applied locally")

// ErrCaptureRetireLagging reports that the committed retirement did not reach
// this replica within captureRetireApplyBound. Terminal retirement is retried.
var ErrCaptureRetireLagging = errors.New("splitcontroller: local replica lags the committed capture retirement")

// captureRetireWait is how often terminal retirement rereads its local replica
// while the committed retirement reaches it; captureRetireApplyBound caps the
// whole wait so a lagging replica returns a retryable error instead of holding
// the terminal-retirement service.
const (
	captureRetireWait       = 5 * time.Millisecond
	captureRetireApplyBound = 10 * time.Second
)

// ExecuteRetireAndReclaimCapture retires the split's capture on every replica
// and reclaims one bounded batch of this replica's backlog. It proposes
// CommandSplitCaptureRetire once per operation (outcome-unknown proposals are
// retried with identical bytes); until the local replica has applied it, the
// call returns errCaptureRetireApplying without reclaiming. Calling it until
// done==true leaves the reserved collection empty. The split must be terminal:
// the sealed source's capture is never needed again once the retirement
// commits. A source that holds no activation of this operation has nothing to
// retire and is never refused for its binding.
func (a *LocalSourceActions) ExecuteRetireAndReclaimCapture(
	ctx context.Context,
	plan *Plan,
	proposer SourceCaptureRetireProposer,
	limit int,
) (bool, error) {
	if a == nil || ctx == nil || plan == nil || plan.operation != a.store.operation {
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
	retire, pending, sealed, err := a.pendingCaptureRetire(plan)
	if err != nil {
		return false, err
	}
	if pending {
		if !sealed {
			return false, ErrTopologyConflict
		}
		if a.retireProposed {
			return false, errCaptureRetireApplying
		}
		if proposer == nil {
			return false, errCaptureRetireProposer
		}
		body, err := splitcapture.AppendRetire(nil, retire)
		if err != nil {
			return false, err
		}
		if err = proposer.ProposeSourceCaptureRetire(ctx, plan.operation, body); err != nil {
			return false, err
		}
		a.retireProposed = true
		return false, errCaptureRetireApplying
	}
	a.active = nil
	if !sealed {
		// No activation of this operation and no sealed binding: apply drains
		// whatever retired records remain.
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
