package replicatedstate

import (
	"context"
	"crypto/sha256"
	"errors"

	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/store/durable"
)

// RequestLedgerBootstrapProof attests to one local durable successor root.
// A controller must separately verify source quorum and successor replication
// before publishing the replacement routes. The zero value grants no proof.
type RequestLedgerBootstrapProof struct {
	store   durable.StoreLineage
	image   RequestLedgerSplitImage
	drain   routegate.DrainRecord
	binding [32]byte
}

func (p RequestLedgerBootstrapProof) Valid() bool {
	return p.store != (durable.StoreLineage{}) && p.binding != ([32]byte{}) && p.drain.State == routegate.DrainActive && p.image.validHalf()
}

// SameReplica rejects counting a reopened or copied store twice.
func (p RequestLedgerBootstrapProof) SameReplica(other RequestLedgerBootstrapProof) bool {
	return p.store == other.store
}
func (p RequestLedgerBootstrapProof) Drain() routegate.DrainRecord   { return p.drain }
func (p RequestLedgerBootstrapProof) Image() RequestLedgerSplitImage { return p.image }
func (p RequestLedgerBootstrapProof) BindingDigest() [32]byte        { return p.binding }

const ledgerRootDomain = "VDBLROT1"

// GateStatus is the released bootstrap gate installed with the image. A
// linearizable status read can distinguish an empty or unrelated live group
// from this exact transfer, even if the group has a matching routing fence.
// No gate command can mint this reserved identity.
func (p RequestLedgerBootstrapProof) GateStatus() routegate.Status {
	h := sha256.New()
	h.Write([]byte("vibedb/request-ledger/bootstrap-root/v1\x00"))
	h.Write(p.drain.Identity[:])
	h.Write(p.drain.Binding[:])
	h.Write(p.binding[:])
	h.Write(p.image.Child.Identity[:])
	h.Write(p.image.Digest[:])
	h.Write(p.image.Fence.DataChainDigest[:])
	h.Write(p.image.Fence.LastEntryDigest[:])
	d := routegate.DrainRecord{Epoch: 1, State: routegate.DrainReleased, Binding: routegate.Binding(p.binding)}
	h.Sum(d.Identity[:0])
	copy(d.Identity[:], ledgerRootDomain)
	return routegate.Status{Revision: 2, Epoch: 2, Drain: d}
}

// BootstrapRequestLedgerSplit installs one authenticated half in a private,
// never-served successor at its static Raft bootstrap. The caller must fence
// member startup and publish the successor through the catalog separately.
// Reopening after a lost reply verifies the existing image without overwriting it.
func (m *Machine) BootstrapRequestLedgerSplit(ctx context.Context, source *Machine, j *RequestLedgerSplitJournal, lhs, rhs *durable.Table, scratch *RequestLedgerSplitScratch) (RequestLedgerBootstrapProof, error) {
	var zero RequestLedgerBootstrapProof
	if m == nil || source == nil || source == m {
		return zero, ErrWrongBinding
	}
	pair, drain, err := source.FrozenRequestLedgerSplit(ctx, j, lhs, rhs, scratch)
	if err != nil {
		return zero, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err = m.checkUsable(); err != nil {
		return zero, err
	}
	if !m.initialized || m.state.Applied != 1 || m.state.LastKind != RecordStaticSnapshot || m.checkpointGroup == nil || !m.checkpointGroup.IsWALBacked() || m.system.Table == lhs || m.system.Table == rhs || m.system.Table == j.Table {
		return zero, ErrWrongBinding
	}
	var image RequestLedgerSplitImage
	var stage *durable.Table
	switch m.state.Binding {
	case j.Left:
		image, stage = pair.Left, lhs
	case j.Right:
		image, stage = pair.Right, rhs
	default:
		return zero, ErrWrongBinding
	}
	if m.options.RequestLedgerRange != image.Child || image.OpenRequests != 0 || image.ReservedBytes != 0 {
		return zero, ErrWrongBinding
	}
	if image.ResidentBytes > m.options.RequestLedgerCapacityBytes-m.options.RequestLedgerCleanupReserveBytes {
		return zero, ErrInvalidOptions
	}
	proof := RequestLedgerBootstrapProof{store: m.system.Table.StoreLineage(), image: image, drain: drain, binding: SplitCaptureBindingDigest(m.state.Binding)}
	status := proof.GateStatus()
	if m.state.RequestLedgerRows == 0 && m.routeGate.Status() == (routegate.Status{Epoch: 1}) {
		if err = m.installLedgerHalf(ctx, image, stage, scratch, status); err != nil {
			return zero, err
		}
	}
	if m.routeGate.Status() != status {
		return zero, ErrInconsistentSnapshot
	}
	if err = m.checkpointGroup.Checkpoint(); err != nil {
		return zero, m.fail(err)
	}
	// Read the committed root, excluding the bootstrap envelope itself.
	// Matching counts alone cannot prove matching contents.
	if m.state.RequestLedgerRows != image.Rows || m.state.RequestLedgerResidentBytes != image.ResidentBytes || m.state.RequestLedgerReservedBytes != 0 || m.state.RequestLedgerAckRows != image.AckRows || m.state.RequestLedgerAckBytes != image.AckBytes {
		return zero, ErrInconsistentSnapshot
	}
	snap := &scratch.snapshot
	if err = m.system.Table.SnapshotInto(snap); err != nil {
		return zero, err
	}
	got := RequestLedgerSplitImage{Fence: image.Fence, Parent: image.Parent, Child: image.Child}
	err = errors.Join(got.stream(ctx, snap, scratch, nil), snap.Close())
	if err != nil {
		return zero, err
	}
	if got != image {
		return zero, ErrInconsistentSnapshot
	}
	return proof, nil
}

func (m *Machine) installLedgerHalf(ctx context.Context, image RequestLedgerSplitImage, stage *durable.Table, scratch *RequestLedgerSplitScratch, status routegate.Status) error {
	// Keep one exact-root publication. If the destination cannot hold the
	// whole half in a transaction, refuse before changing its bootstrap.
	if image.Rows+1 >= uint64(m.system.Limits.MaxDistinctMutations) || image.Rows+1 >= uint64(m.options.TxnLimits.MaxDocuments) {
		return ErrInvalidOptions
	}
	gate, err := routegate.RestoreMachine(status, m.routeGateMaxRecords, nil)
	if err != nil {
		return err
	}
	head, err := routegate.AppendHead(nil, status)
	if err != nil {
		return err
	}
	next := m.state
	next.RequestLedgerRows = image.Rows
	next.RequestLedgerResidentBytes = image.ResidentBytes
	next.RequestLedgerReservedBytes = image.ReservedBytes
	next.RequestLedgerAckRows = image.AckRows
	next.RequestLedgerAckBytes = image.AckBytes
	envelope, err := AppendState(m.stateEncodeBuf[:0], next)
	if err != nil {
		return err
	}
	m.stateEncodeBuf = envelope
	snap := &scratch.stage
	if err = stage.SnapshotInto(snap); err != nil {
		return err
	}
	defer snap.Close()
	if snap.Len() != image.Rows {
		return ErrInconsistentSnapshot
	}
	err = m.checkpointGroup.Update(1, m.members, m.options.TxnLimits, func(batch *durable.DatabaseBatch) error {
		system, e := batch.TableHandle(m.system.Table)
		if e != nil {
			return e
		}
		// Reauthenticate the pinned bytes used for this write. A stage may
		// have changed since validation of the frozen pair.
		got := RequestLedgerSplitImage{Fence: image.Fence, Parent: image.Parent, Child: image.Child}
		if e = got.stream(ctx, snap, scratch, system.Put); e != nil {
			return e
		}
		if got != image {
			return ErrInconsistentSnapshot
		}
		if err := system.Put(routeGateHeadKey, head); err != nil {
			return err
		}
		return system.Put(stateKey, envelope)
	})
	if err != nil {
		return err
	}
	m.routeGate = gate
	m.state = next
	return nil
}
