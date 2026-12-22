package replicatedstate

import (
	"bytes"
	"errors"
	"github.com/thesyncim/vibedb/internal/distributedtxn"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

// ErrDataReadOpen prevents replacing a cut while an executor still borrows it.
var ErrDataReadOpen = errors.New("replicatedstate: data read cut is still open")

// DataReadCut is caller-owned, reusable storage for an immutable data-only cut.
// It exposes neither the private system image nor backup/export operations.
// The caller must obtain minimumApplied from a quorum read barrier and verify
// Fence against the serving generation before executing. Independent cuts on
// different groups do not constitute a global transactional snapshot.
//
// A cut is single-consumer, must not be copied, and must outlive every borrowed
// relation and executor. Close releases leases but retains capture workspace.
type DataReadCut struct {
	owner      *Machine
	cut        durable.DatabaseSnapshot
	fence      SnapshotFence
	relations  [replication.MaxRelationsPerBundle]*durable.Snapshot
	validators [replication.MaxRelationsPerBundle]OwnershipPointValidator
	selected   uint64
	open       bool
	// intents records that the group held unresolved intents at this cut.
	intents bool
}

// Relation borrows the physical snapshot of an admitted relation. A trusted
// execution adapter MUST apply OwnsKey to base rows before SQL evaluation when
// FullOwnership is false: split sources can retain physically unowned rows.
// Filtering after aggregation, LIMIT, or joins is too late.
func (cut *DataReadCut) Relation(id replication.RelationID) (*durable.Snapshot, bool) {
	if cut == nil || !cut.open || id == 0 || int(id) > len(cut.relations) ||
		cut.selected&(uint64(1)<<(id-1)) == 0 {
		return nil, false
	}
	return cut.relations[id-1], true
}

// FullOwnership permits the ordinary indexed executor without a range filter.
func (cut *DataReadCut) FullOwnership() bool {
	return cut != nil && cut.open && completeOwnershipRange(cut.fence.Binding.OwnedRange)
}

// OwnsKey uses the immutable placement validator and ownership range at this
// cut, not the machine's potentially newer range. Placement is not lexical key
// order; a SQL key-range predicate cannot substitute for this check.
func (cut *DataReadCut) OwnsKey(id replication.RelationID, key []byte) bool {
	if _, ok := cut.Relation(id); !ok || len(key) == 0 {
		return false
	}
	if validator := cut.validators[id-1]; validator != nil {
		return validator.ValidatePointOwnership(key, cut.fence.Binding.OwnedRange) == MutationValidationAccept
	}
	return cut.FullOwnership()
}

func (cut *DataReadCut) Fence() SnapshotFence {
	if cut == nil || !cut.open {
		return SnapshotFence{}
	}
	return cut.fence
}

func (cut *DataReadCut) Close() error {
	if cut == nil || !cut.open {
		return nil
	}
	cut.open = false
	cut.owner = nil
	cut.selected, cut.fence = 0, SnapshotFence{}
	clear(cut.relations[:])
	clear(cut.validators[:])
	return cut.cut.Close()
}

// DataReadCutInto pins all admitted relations at the same publication, after
// checking the applied floor and unresolved intents under the publication
// lock. Intent refusal is conservative at group granularity. The durable
// intent-row count is maintained on every apply; the reopen-only intent map
// is not a live read authority. Exact point reads retain their narrower check.
// Nil ids selects every data relation, never private system/capture state.
// Reusing a closed destination is allocation-free after capture warmup.
func (m *Machine) DataReadCutInto(
	ids []replication.RelationID, minimumApplied uint64, dst *DataReadCut,
) error {
	return m.dataReadCutInto(ids, minimumApplied, dst, nil, false)
}

// CommittedRead captures committed rows although the group holds intents. The
// zero value ignores every intent. With Transaction set, an intent on Relation
// that another transaction owns refuses the read and is named; Transaction's
// own intents are ignored, so its rows still show as committed.
type CommittedRead struct {
	Transaction distributedtxn.ID
	Relation    replication.RelationID
}

// CommittedReadCutInto is DataReadCutInto of every relation under read's
// intent rule.
func (m *Machine) CommittedReadCutInto(
	read CommittedRead, minimumApplied uint64, dst *DataReadCut,
) error {
	if err := m.dataReadCutInto(nil, minimumApplied, dst, nil, true); err != nil || read.Transaction.IsZero() {
		return err
	}
	if _, ok := dst.Relation(read.Relation); !ok {
		return errors.Join(ErrInvalidTable, dst.Close())
	}
	system, ok := dst.cut.TableHandle(m.system.Table)
	if !ok || system == nil {
		return errors.Join(ErrInconsistentSnapshot, dst.Close())
	}
	prefix := appendTransactionIntentRelationPrefix(nil, read.Relation)
	var refusal error
	err := pointSnapshot{value: system}.rangeFromRaw(prefix, func(key, value []byte) error {
		if !bytes.HasPrefix(key, prefix) {
			return errStopRangeCheck
		}
		intent, err := OpenTransactionIntent(value)
		if err != nil || intent.Relation != read.Relation {
			return ErrTransactionStateCorrupt
		}
		if intent.ID != read.Transaction {
			refusal = &TransactionIntentActiveError{Owner: intent.ID}
			return errStopRangeCheck
		}
		return nil
	})
	if err = errors.Join(refusal, err); err != nil {
		return errors.Join(err, dst.Close())
	}
	return nil
}

// CommittedDataReadCutInto is DataReadCutInto for a change-capture consumer:
// it pins the committed relation rows at the publication and does not refuse
// on unresolved intents. A prepared transaction writes no relation row until
// its release applies, and that release is a later publication, so a caller
// that pairs this cut with a capture cursor at the same fence (an online
// schema copy) sees every intent's outcome exactly once, through capture.
// It is not a client read: it does not wait for, or expose, prepared writes.
func (m *Machine) CommittedDataReadCutInto(
	ids []replication.RelationID, minimumApplied uint64, dst *DataReadCut,
) error {
	return m.dataReadCutInto(ids, minimumApplied, dst, nil, true)
}

// dataReadCutInto pins the cut. With asOf it admits asOf's timestamp and
// pins the window segments under the same lock, and does not refuse on
// intents: a prepared transaction publishes above the closed timestamp, so
// it is invisible at every admitted timestamp.
func (m *Machine) dataReadCutInto(
	ids []replication.RelationID, minimumApplied uint64, dst *DataReadCut, asOf *AsOfReadCut,
	committedOnly bool,
) error {
	if m == nil || dst == nil || ids != nil && len(ids) == 0 || len(ids) > replication.MaxRelationsPerBundle {
		return ErrInvalidTable
	}
	if dst.open {
		return ErrDataReadOpen
	}
	if minimumApplied == 0 {
		return ErrReadBehind
	}
	m.mu.RLock()
	if err := m.checkUsable(); err != nil {
		m.mu.RUnlock()
		return err
	}
	if m.publication.Applied < minimumApplied {
		m.mu.RUnlock()
		return ErrReadBehind
	}
	var all [replication.MaxRelationsPerBundle]replication.RelationID
	if ids == nil {
		for i := range m.relations {
			all[i] = m.relations[i].id
		}
		ids = all[:len(m.relations)]
	}
	var selected uint64
	full := completeOwnershipRange(m.state.Binding.OwnedRange)
	for _, id := range ids {
		if id == 0 || int(id) > len(m.relations) || m.relations[id-1].id != id {
			m.mu.RUnlock()
			return ErrInvalidTable
		}
		bit := uint64(1) << (id - 1)
		if selected&bit != 0 {
			m.mu.RUnlock()
			return ErrInvalidTable
		}
		if _, ok := m.relations[id-1].target.Validator.(OwnershipPointValidator); !ok && !full {
			m.mu.RUnlock()
			return ErrWrongBinding
		}
		selected |= bit
	}
	if asOf == nil && !committedOnly && m.state.TransactionIntentRows != 0 {
		err := &TransactionIntentActiveError{Wait: &IntentWait{machine: m}}
		m.mu.RUnlock()
		return err
	}
	if asOf != nil {
		if err := asOf.admitLocked(m); err != nil {
			m.mu.RUnlock()
			return err
		}
	}
	// SnapshotInto retains its workspace; no row copy, system scan, or backup
	// certificate is needed. Apply already maintains the publication invariant.
	if err := durable.SnapshotTablesInto(&dst.cut, m.members); err != nil {
		m.mu.RUnlock()
		m.mu.Lock()
		failed := m.fail(err)
		m.mu.Unlock()
		return failed
	}
	for _, id := range ids {
		relation := &m.relations[id-1]
		snapshot, ok := dst.cut.TableHandle(relation.target.Table)
		if !ok || snapshot == nil {
			clear(dst.relations[:])
			clear(dst.validators[:])
			closeErr := dst.cut.Close()
			m.mu.RUnlock()
			m.mu.Lock()
			failed := m.fail(errors.Join(ErrInconsistentSnapshot, closeErr))
			m.mu.Unlock()
			return failed
		}
		dst.relations[id-1] = snapshot
		dst.validators[id-1], _ = relation.target.Validator.(OwnershipPointValidator)
	}
	dst.fence = SnapshotFence{
		Binding: m.state.Binding, RelationManifestDigest: m.manifestDigest,
		ReplicaSetVersion: m.publication.ReplicaSetVersion,
		Applied:           m.state.Applied, LastTerm: m.state.LastTerm,
		LastEntryDigest: m.state.LastEntryDigest, DataChainDigest: m.state.DataChainDigest,
		SnapshotBaseDigest: m.state.SnapshotBaseDigest,
	}
	dst.selected, dst.open = selected, true
	dst.intents = asOf == nil && m.state.TransactionIntentRows != 0
	dst.owner = m
	if asOf != nil {
		if err := asOf.pinLocked(m.beforeImages); err != nil {
			m.mu.RUnlock()
			if closeErr := dst.Close(); closeErr != nil {
				return errors.Join(err, closeErr)
			}
			return err
		}
	}
	m.mu.RUnlock()
	return nil
}

// OwnsDataReadCut prevents binding a physical cut to a different SQL owner.
// It checks provenance only; serving and catalog fences remain mandatory.
func (m *Machine) OwnsDataReadCut(cut *DataReadCut) bool {
	return m != nil && cut != nil && cut.open && cut.owner == m
}
