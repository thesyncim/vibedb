package replicatedstate

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/store/durable"
)

// RequestLedgerSplitPair binds both private successor tables to one Raft cut.
// Both tables must be exclusively owned until the caller discards or installs
// the pair. Neither an image nor a successful check grants serving authority.
type RequestLedgerSplitPair struct {
	Left, Right RequestLedgerSplitImage
}

func (p RequestLedgerSplitPair) valid() bool {
	return p.Left.Parent == p.Right.Parent && p.Right.validSplit() &&
		p.Left.validHalf() && p.Left.Child.Start == p.Right.Parent.Start &&
		p.Left.Child.End == p.Right.Child.Start && p.Left.Child.Identity != p.Right.Child.Identity
}

// CheckpointRequestLedgerSplit copies or resumes both sides of a ledger split.
// It pins the source once and never holds the Raft owner lock for stage I/O.
// Stages must be distinct private opaque tables with syncs enabled. A failed
// pass leaves reusable partial copies. Repeat with a fresh ReadIndex floor.
// A successful pass returns only after both physical images verify and flush.
func (m *Machine) CheckpointRequestLedgerSplit(ctx context.Context, parent, left, right RequestLedgerRange,
	minimumApplied uint64, journal *RequestLedgerSplitJournal, lhs, rhs *durable.Table, scratch *RequestLedgerSplitScratch,
) (RequestLedgerSplitPair, error) {
	var zero RequestLedgerSplitPair
	p := RequestLedgerSplitPair{
		Left:  RequestLedgerSplitImage{Parent: parent, Child: left},
		Right: RequestLedgerSplitImage{Parent: parent, Child: right},
	}
	if m == nil || ctx == nil || minimumApplied == 0 || !p.valid() || scratch == nil ||
		lhs == nil || rhs == nil || lhs == rhs || !journal.valid(lhs, rhs) || lhs.SyncsDeferred() || rhs.SyncsDeferred() {
		return zero, ErrRequestLedgerRead
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	src := &scratch.snapshot
	if err := m.pinLedgerSplit(&p.Left, minimumApplied, src, lhs, rhs, journal.Table); err != nil {
		return zero, err
	}
	if !journal.accepts(p.Left.Fence.Binding) {
		return zero, errors.Join(ErrWrongBinding, src.Close())
	}
	p.Right.Fence = p.Left.Fence
	err := p.Left.reconcile(ctx, src, lhs, scratch)
	if err == nil {
		err = p.Right.reconcile(ctx, src, rhs, scratch)
	}
	if err = errors.Join(err, src.Close()); err != nil {
		return zero, err
	}
	if err = p.verifyTables(ctx, lhs, rhs, scratch); err != nil {
		return zero, err
	}
	if err = lhs.Flush(); err != nil {
		return zero, err
	}
	if err = rhs.Flush(); err != nil {
		return zero, err
	}
	if err = ctx.Err(); err != nil {
		return zero, err
	}
	if err := journal.publish(&p, splitSeal{}, &scratch.journal); err != nil {
		return zero, err
	}
	scratch.journal.remember(m, &p, lhs, rhs)
	return p, nil
}

func (p *RequestLedgerSplitPair) verifyTables(ctx context.Context, lhs, rhs *durable.Table, scratch *RequestLedgerSplitScratch) error {
	for i, table := range [2]*durable.Table{lhs, rhs} {
		image := &p.Left
		if i == 1 {
			image = &p.Right
		}
		dst := &scratch.stage
		if err := table.SnapshotInto(dst); err != nil {
			return err
		}
		if err := errors.Join(image.Verify(ctx, dst, scratch), dst.Close()); err != nil {
			return err
		}
	}
	return nil
}

// CheckRequestLedgerSplit verifies a trusted checkpoint after a restart and
// rejects stale cuts, outstanding requests, or active group-bound pins. The
// caller still needs a replicated freeze through catalog publication. A local
// check cannot exclude future writes or an election.
func (m *Machine) CheckRequestLedgerSplit(ctx context.Context, pair *RequestLedgerSplitPair,
	lhs, rhs *durable.Table, scratch *RequestLedgerSplitScratch,
) error {
	if m == nil || ctx == nil || pair == nil || scratch == nil || !pair.valid() ||
		pair.Left.Fence != pair.Right.Fence || lhs == nil || rhs == nil || lhs == rhs {
		return ErrRequestLedgerRead
	}
	if err := pair.verifyTables(ctx, lhs, rhs, scratch); err != nil {
		return err
	}
	return m.checkSplitState(ctx, pair, splitSeal{}, false)
}

// A volatile copy proof can bridge a gate entry only on the exact machine
// that captured it. A sealed checkpoint can bridge later entries on any
// recovered replica of the same permanently frozen group.
func (m *Machine) checkSplitState(ctx context.Context, pair *RequestLedgerSplitPair, seal splitSeal, live bool) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := m.checkUsable(); err != nil {
		return err
	}
	l, r := &pair.Left, &pair.Right
	now := m.transactionRecoveryFenceLocked()
	if !m.initialized || m.options.RequestLedgerRange != l.Parent || now.Binding != l.Fence.Binding ||
		now.ReplicaSetVersion != l.Fence.ReplicaSetVersion || now.RelationManifestDigest != l.Fence.RelationManifestDigest || now.Applied < l.Fence.Applied {
		return ErrWrongBinding
	}
	if seal.applied != 0 {
		if !m.ledgerFrozen() || m.routeGate.Status().Drain.Identity != seal.id || seal.applied < l.Fence.Applied || now.Applied < seal.applied {
			return ErrWrongBinding
		}
	} else if now != l.Fence && (!live || !m.ledgerFrozen() || m.lastLedgerWrite > l.Fence.Applied ||
		now.SnapshotBaseDigest != l.Fence.SnapshotBaseDigest || now.Applied == l.Fence.Applied) {
		return ErrWrongBinding
	}
	if l.OpenRequests != 0 || r.OpenRequests != 0 || m.state.ActiveExecutionPinCount != 0 {
		return ErrExecutionPinRefused
	}
	if l.Rows+r.Rows != m.state.RequestLedgerRows || l.ResidentBytes+r.ResidentBytes != m.state.RequestLedgerResidentBytes ||
		l.ReservedBytes+r.ReservedBytes != m.state.RequestLedgerReservedBytes || l.AckRows+r.AckRows != m.state.RequestLedgerAckRows ||
		l.AckBytes+r.AckBytes != m.state.RequestLedgerAckBytes {
		return ErrInconsistentSnapshot
	}
	return ctx.Err()
}
