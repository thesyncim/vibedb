package replicatedstate

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"sync"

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
	return m.importLedgerSplit(ctx, pair, drain, j, lhs, rhs, &ledgerReleaseWorkspace{scratch: scratch}, false)
}

func (m *Machine) importLedgerSplit(ctx context.Context, pair RequestLedgerSplitPair, drain routegate.DrainRecord, j *RequestLedgerSplitJournal, lhs, rhs *durable.Table, work *ledgerReleaseWorkspace, private bool) (RequestLedgerBootstrapProof, error) {
	var zero RequestLedgerBootstrapProof
	m.mu.Lock()
	defer m.mu.Unlock()
	var err error
	if err = m.checkUsable(); err != nil && err != ErrLedgerImportPending {
		return zero, err
	}
	if !m.initialized || m.checkpointGroup == nil || !m.checkpointGroup.IsWALBacked() || m.system.Table == lhs || m.system.Table == rhs || m.system.Table == j.Table {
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
	if m.options.RequestLedgerRange != image.Child || (!private && image.OpenRequests != 0) {
		return zero, ErrWrongBinding
	}
	if !m.ledgerImageFits(image) {
		return zero, ErrInvalidOptions
	}
	proof := RequestLedgerBootstrapProof{store: m.system.Table.StoreLineage(), image: image, drain: drain, binding: SplitCaptureBindingDigest(m.state.Binding)}
	status := proof.GateStatus()
	if !private && m.state.Applied > 1 && m.routeGate.Status() == status {
		return proof, nil
	}
	if m.state.Applied != 1 || m.state.LastKind != RecordStaticSnapshot {
		return zero, ErrWrongBinding
	}
	if m.ledgerStageEligible(m.state.Binding) && m.state.RequestLedgerRows == 0 {
		// The pending identity deliberately omits the future drain. The
		// envelope remains empty and the private gate remains active until
		// the frozen source has authenticated the final image.
		pending := proof
		pending.drain = routegate.DrainRecord{}
		marker := ledgerImportStatus(pending.GateStatus())
		if err = work.verify(ctx, m, image, marker, stage); err != nil {
			return zero, err
		}
		if private {
			return zero, nil
		}
		if err = m.releaseLedgerChild(ctx, image, status); err != nil {
			return zero, err
		}
		if work.mu != nil {
			work.mu.Lock()
		}
		work.scratch.rememberChild(m, status, nil)
		if work.mu != nil {
			work.mu.Unlock()
		}
	} else if private || m.routeGate.Status() != status {
		return zero, ErrInconsistentSnapshot
	}
	if m.state.RequestLedgerRows != image.Rows || m.state.RequestLedgerResidentBytes != image.ResidentBytes || m.state.RequestLedgerReservedBytes != image.ReservedBytes || m.state.RequestLedgerAckRows != image.AckRows || m.state.RequestLedgerAckBytes != image.AckBytes {
		return zero, ErrInconsistentSnapshot
	}
	if err = work.verify(ctx, m, image, status, nil); err != nil {
		return zero, err
	}
	return proof, nil
}

// Share the large scan buffers across all six stores. The lock protects only
// witnesses and reconciliation. Each member releases its own durable root
// without holding the lock, so independent metadata commits can overlap.
type ledgerReleaseWorkspace struct {
	mu      *sync.Mutex
	scratch *RequestLedgerSplitScratch
}

func (work *ledgerReleaseWorkspace) verify(ctx context.Context, m *Machine, image RequestLedgerSplitImage, status routegate.Status, stage *durable.Table) error {
	if work.mu != nil {
		work.mu.Lock()
		defer work.mu.Unlock()
	}
	scratch := work.scratch
	if scratch.witnessed(m, image, status, stage) {
		return nil
	}
	if stage != nil {
		if err := m.stageLedgerRows(ctx, image, stage, scratch, status); err != nil {
			return err
		}
	}
	if err := m.verifyChildRows(ctx, image, scratch); err != nil {
		return err
	}
	scratch.rememberChild(m, status, stage)
	return nil
}

type ledgerChildWitness struct {
	table, stage                *durable.Table
	generation, stageGeneration uint64
	identity                    routegate.Identity
}

func (s *RequestLedgerSplitScratch) witnessed(m *Machine, image RequestLedgerSplitImage, status routegate.Status, stage *durable.Table) bool {
	actual := m.routeGate.Status()
	if m.system.Table.Len() != image.Rows+2 {
		return false
	}
	for i := range s.children {
		w := &s.children[i]
		if w.table != m.system.Table || w.generation != w.table.Generation() || w.identity != actual.Drain.Identity {
			continue
		}
		if actual == status {
			return true
		}
		// The digest includes the source fence. A write to the other half
		// changes both pending identities, even when this half is byte-for-
		// byte unchanged. Only bridge an active private gate when both
		// the verified stage and this replica still have the exact same
		// handles and generations. Never substitute a final release receipt.
		if stage != nil && stage == w.stage && w.stageGeneration == stage.Generation() && ledgerImportActive(actual) {
			actual.Drain.Identity = status.Drain.Identity
			return actual == status
		}
	}
	return false
}

func (s *RequestLedgerSplitScratch) rememberChild(m *Machine, status routegate.Status, stage *durable.Table) {
	for i := range s.children {
		w := &s.children[i]
		if w.table == nil || w.table == m.system.Table {
			*w = ledgerChildWitness{table: m.system.Table, generation: m.system.Table.Generation(), identity: status.Drain.Identity, stage: stage}
			if stage != nil {
				w.stageGeneration = stage.Generation()
			}
			return
		}
	}
}

func (m *Machine) verifyChildRows(ctx context.Context, image RequestLedgerSplitImage, scratch *RequestLedgerSplitScratch) error {
	snap := &scratch.snapshot
	if err := m.system.Table.SnapshotInto(snap); err != nil {
		return err
	}
	got := RequestLedgerSplitImage{Fence: image.Fence, Parent: image.Parent, Child: image.Child}
	if err := errors.Join(got.stream(ctx, snap, scratch, nil), snap.Close()); err != nil {
		return err
	}
	if got != image || m.system.Table.Len() != image.Rows+2 {
		return ErrInconsistentSnapshot
	}
	return nil
}

// ErrLedgerImportPending blocks ordinary opens and serving during a private import.
var ErrLedgerImportPending = errors.New("replicatedstate: private ledger bootstrap incomplete")

func ledgerImportStatus(released routegate.Status) routegate.Status {
	released.Drain.State = routegate.DrainActive
	released.Epoch = 1
	released.Revision = 1
	return released
}
func ledgerImportActive(status routegate.Status) bool {
	return status.Drain.State == routegate.DrainActive && string(status.Drain.Identity[:8]) == ledgerRootDomain
}

var errLedgerChunkFull = errors.New("ledger import batch full")

// Release is a single metadata transaction. The exact rows have already
// been verified under m.mu, and the gate prevents concurrent application.
func (m *Machine) releaseLedgerChild(ctx context.Context, image RequestLedgerSplitImage, status routegate.Status) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	final := m.state
	final.RequestLedgerRows = image.Rows
	final.RequestLedgerResidentBytes = image.ResidentBytes
	final.RequestLedgerReservedBytes = image.ReservedBytes
	final.RequestLedgerAckRows = image.AckRows
	final.RequestLedgerAckBytes = image.AckBytes
	envelope, err := AppendState(m.stateEncodeBuf[:0], final)
	if err != nil {
		return err
	}
	m.stateEncodeBuf = envelope
	head, err := routegate.AppendHead(nil, status)
	if err != nil {
		return err
	}
	gate, err := routegate.RestoreMachine(status, m.routeGateMaxRecords, nil)
	if err != nil {
		return err
	}
	err = m.checkpointGroup.Update(1, m.members, m.options.TxnLimits, func(batch *durable.DatabaseBatch) error {
		system, e := batch.TableHandle(m.system.Table)
		if e != nil {
			return e
		}
		if e = system.Put(routeGateHeadKey, head); e != nil {
			return e
		}
		return system.Put(stateKey, envelope)
	})
	if err != nil {
		return err
	}
	if err = m.checkpointGroup.Checkpoint(); err != nil {
		return m.fail(err)
	}
	m.state = final
	m.routeGate = gate
	m.ledgerImporting.Store(false)
	return nil
}

// Reconcile the private ledger in bounded transactions. After interruption
// the gate blocks service. An exact prefix, a partial delta or an obsolete
// cut may be resumed by comparing against the new authenticated image.
func (m *Machine) stageLedgerRows(ctx context.Context, image RequestLedgerSplitImage, stage *durable.Table, scratch *RequestLedgerSplitScratch, marker routegate.Status) error {
	snap := &scratch.stage
	if err := stage.SnapshotInto(snap); err != nil {
		return err
	}
	defer snap.Close()
	if err := image.Verify(ctx, snap, scratch); err != nil {
		return err
	}
	head, err := routegate.AppendHead(nil, marker)
	if err != nil {
		return err
	}
	gate, err := routegate.RestoreMachine(marker, m.routeGateMaxRecords, nil)
	if err != nil {
		return err
	}
	maxRows := min(m.system.Limits.MaxDistinctMutations, m.options.TxnLimits.MaxDocuments) - 2
	maxBytes := min(int64(m.system.Limits.MaxBatchBytes), m.options.TxnLimits.MaxBytes) - int64(len(routeGateHeadKey)+len(head))
	if maxRows <= 0 || maxBytes <= 0 {
		return ErrInvalidOptions
	}
	// Remove rows absent from the desired stage, then upsert differences.
	for _, remove := range []bool{true, false} {
		if remove && !m.ledgerImporting.Load() {
			continue
		}
		var after, next []byte
		for {
			if err = ctx.Err(); err != nil {
				return err
			}
			old := &scratch.snapshot
			if err = m.system.Table.SnapshotInto(old); err != nil {
				return err
			}
			scan := snap
			if remove {
				scan = old
			}
			more := false
			err = m.checkpointGroup.Update(1, m.members, m.options.TxnLimits, func(batch *durable.DatabaseBatch) error {
				system, e := batch.TableHandle(m.system.Table)
				if e != nil {
					return e
				}
				rows, left := 0, maxBytes
				scratch.overflow, e = scan.RangeAfterRawBuffer(after, scratch.overflow[:0], func(k, v []byte) error {
					if cause := ctx.Err(); cause != nil {
						return cause
					}
					if remove {
						if bytes.Equal(k, stateKey) || bytes.Equal(k, routeGateHeadKey) {
							return nil
						}
						if !image.Child.ownsLedgerKey(k) {
							return ErrWrongBinding
						}
						exists, readErr := snap.ContainsKey(k)
						if readErr != nil || exists {
							return readErr
						}
						v = nil
					} else if old.Len() > 2 {
						raw, found, readErr := old.AppendRaw(scratch.compared[:0], k)
						if readErr != nil {
							return readErr
						}
						scratch.compared = raw
						if found && bytes.Equal(raw, v) {
							return nil
						}
					}
					size := int64(len(k) + len(v))
					if size > maxBytes {
						return ErrInvalidOptions
					}
					if rows == maxRows || size > left {
						return errLedgerChunkFull
					}
					var writeErr error
					if remove {
						writeErr = system.Delete(k)
					} else {
						writeErr = system.Put(k, v)
					}
					if writeErr != nil {
						return writeErr
					}
					next = append(next[:0], k...)
					rows++
					left -= size
					return nil
				})
				if e != nil && e != errLedgerChunkFull {
					return e
				}
				more = e == errLedgerChunkFull
				if rows == 0 && (remove || m.routeGate.Status() == marker) {
					return errLedgerNoChanges
				}
				return system.Put(routeGateHeadKey, head)
			})
			old.Close()
			if err == errLedgerNoChanges {
				break
			}
			if err != nil {
				return err
			}
			if err = m.checkpointGroup.Checkpoint(); err != nil {
				return m.fail(err)
			}
			m.routeGate = gate
			m.ledgerImporting.Store(true)
			if !more {
				break
			}
			after, next = next, after[:0]
		}
	}
	return nil
}

var errLedgerNoChanges = errors.New("ledger import unchanged")
