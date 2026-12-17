package replicatedstate

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/store/durable"
)

// RequestLedgerSplitFreeze constructs the permanent retirement of a dedicated
// ledger group. Only the topology authority can submit a route gate command.
// Use SplitCaptureBindingDigest on both successor bindings, in range order.
// Admission requires a drained ledger. All replicas must understand the fence
// before a controller can enable this transition.
func RequestLedgerSplitFreeze(parent, left, right RequestLedgerRange, leftBinding, rightBinding [32]byte, epoch uint64) (routegate.Command, error) {
	p := RequestLedgerSplitPair{Left: RequestLedgerSplitImage{Parent: parent, Child: left}, Right: RequestLedgerSplitImage{Parent: parent, Child: right}}
	if !p.valid() || leftBinding == ([32]byte{}) || rightBinding == ([32]byte{}) || leftBinding == rightBinding || epoch == 0 {
		return routegate.Command{}, ErrWrongBinding
	}
	h := sha256.New()
	h.Write([]byte("vibedb/request-ledger/successors/v1\x00"))
	for _, r := range [...]*RequestLedgerRange{&parent, &left, &right} {
		h.Write(r.Identity[:])
		h.Write(r.Start[:])
		h.Write(r.End[:])
	}
	h.Write(leftBinding[:])
	h.Write(rightBinding[:])
	c := routegate.Command{Operation: routegate.OperationBeginExclusive, Epoch: epoch}
	h.Sum(c.Binding[:0])
	c.Identity = ledgerFreezeIdentity(parent, c.Binding, epoch)
	return c, nil
}

const ledgerFreezeDomain = "VDBLFRZ1"

func ledgerFreezeIdentity(parent RequestLedgerRange, binding routegate.Binding, epoch uint64) routegate.Identity {
	h := sha256.New()
	h.Write([]byte("vibedb/request-ledger/permanent-freeze/v1\x00"))
	h.Write(parent.Identity[:])
	h.Write(parent.Start[:])
	h.Write(parent.End[:])
	h.Write(binding[:])
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], epoch)
	h.Write(buf[:])
	var id routegate.Identity
	h.Sum(id[:0])
	copy(id[:], ledgerFreezeDomain)
	return id
}

func (m *Machine) ledgerFrozen() bool {
	if !m.routeGate.Draining() {
		return false
	}
	d := m.routeGate.Status().Drain
	return string(d.Identity[:8]) == ledgerFreezeDomain && m.options.RequestLedgerRange.enabled() &&
		d.Identity == ledgerFreezeIdentity(m.options.RequestLedgerRange, d.Binding, d.Epoch)
}

// A permanent drain can never release, even if a stale controller retries
// cleanup after ownership has moved. Other route-gate identities are unchanged.
func (m *Machine) refuseLedgerFreeze(c routegate.Command, class replication.CommandAuthorityClass, s State, system pointSnapshot) (bool, error) {
	if string(c.Identity[:8]) == ledgerRootDomain {
		return true, nil
	}
	if string(c.Identity[:8]) != ledgerFreezeDomain {
		return false, nil
	}
	r := m.options.RequestLedgerRange
	if class != replication.CommandAuthorityTopology || !r.enabled() ||
		c.Operation != routegate.OperationBeginExclusive || s.ActiveExecutionPinCount != 0 || s.ActiveTransactionCount != 0 ||
		c.Identity != ledgerFreezeIdentity(r, c.Binding, c.Epoch) {
		return true, nil
	}
	// Every head prepays an ACK. A terminal head can carry that reservation
	// to its successor without carrying execution authority. Seek the first
	// open-request key instead of waiting for disconnected clients to ACK.
	if s.RequestLedgerReservedBytes == 0 {
		return false, nil
	}
	return m.hasOpenLedgerRequest(system)
}

var ledgerOpenPrefix = [...]byte{requestledger.OpenRequestStoragePrefix}

// Route gates are planned outside logical batches. A live apply owns the
// machine lock, so the system lease sees precisely the command's input cut.
func (m *Machine) hasOpenLedgerRequest(system pointSnapshot) (bool, error) {
	if system.overlay != nil {
		return false, ErrInconsistentSnapshot
	}
	snap := system.value
	if system.live != nil {
		if system.live != m.system.Table {
			return false, ErrInconsistentSnapshot
		}
		var err error
		snap, err = m.executionPinReadCutLocked()
		if err != nil {
			return false, err
		}
	}
	err := snap.RangePrefixRaw(ledgerOpenPrefix[:], func(_, _ []byte) error {
		return errStopOpenRequestScan
	})
	found := errors.Is(err, errStopOpenRequestScan)
	if found {
		err = nil
	}
	if system.live != nil {
		err = errors.Join(err, m.applyCut.Close())
	}
	return found, err
}

// FrozenRequestLedgerSplit verifies the durable transfer and the irreversible
// topology gate. A verified live checkpoint may precede the gate only when
// no intervening entry changed ledger rows. A caller must authenticate the
// source quorum and publish through the catalog CAS.
func (m *Machine) FrozenRequestLedgerSplit(ctx context.Context, journal *RequestLedgerSplitJournal, lhs, rhs *durable.Table, scratch *RequestLedgerSplitScratch) (RequestLedgerSplitPair, routegate.DrainRecord, error) {
	var zero RequestLedgerSplitPair
	p, err := m.recoverLedgerSplit(ctx, journal, lhs, rhs, scratch, splitFreeze)
	if err != nil {
		return zero, routegate.DrainRecord{}, err
	}
	m.mu.RLock()
	if err = m.checkUsable(); err != nil {
		m.mu.RUnlock()
		return zero, routegate.DrainRecord{}, err
	}
	d := m.routeGate.Status().Drain
	now := m.transactionRecoveryFenceLocked()
	m.mu.RUnlock()
	expected, err := RequestLedgerSplitFreeze(p.Left.Parent, p.Left.Child, p.Right.Child, SplitCaptureBindingDigest(journal.Left), SplitCaptureBindingDigest(journal.Right), d.Epoch)
	if err != nil || d.State != routegate.DrainActive || d.Identity != expected.Identity || d.Binding != expected.Binding {
		return zero, routegate.DrainRecord{}, ErrWrongBinding
	}
	// Check again after observing the gate. If it was acquired concurrently
	// with recovery, a last admitted ledger command invalidates the live copy.
	if err = m.checkSplitState(ctx, &p, scratch.journal.recoveredSeal, true); err != nil {
		return zero, routegate.DrainRecord{}, err
	}
	if scratch.journal.recoveredSeal.applied == 0 {
		seal := splitSeal{applied: now.Applied, id: d.Identity}
		if err = journal.publish(&p, seal, &scratch.journal); err != nil {
			return zero, routegate.DrainRecord{}, err
		}
	}
	return p, d, nil
}
