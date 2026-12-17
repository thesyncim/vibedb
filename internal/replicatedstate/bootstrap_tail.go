package replicatedstate

import (
	"bytes"
	"errors"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

// AdvanceBootstrap is restricted to the private, never-served single-table
// bootstrap. The user pages and the system envelope share one exact-root
// publication. Reapplying a prefix after a crash is idempotent.
func (m *Machine) AdvanceBootstrap(rows []storeio.RecoveryBatchEntry) (uint64, [32]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var zero [32]byte
	if len(m.relations) != 1 || m.state.Applied != 1 || m.state.LastKind != RecordStaticSnapshot || m.checkpointGroup == nil || !m.checkpointGroup.IsWALBacked() || len(rows) == 0 {
		return 0, zero, ErrStateCorrupt
	}
	r := &m.relations[0]
	if r.kind == RelationGlobalIndex || r.placement.enabled {
		return 0, zero, ErrSchemaProfile
	}
	for i, row := range rows {
		if len(row.Key) == 0 || i > 0 && bytes.Compare(rows[i-1].Key, row.Key) >= 0 || row.Kind != storeio.RecoveryRecordKindPut && row.Kind != storeio.RecoveryRecordKindDelete {
			return 0, zero, ErrStateCorrupt
		}
	}
	// A cut can contain more than one transaction. Reserve one entry
	// for the state envelope and checkpoint bounded, replayable batches.
	envelopeBytes, err := stateEncodingSize(m.state, sizeConfState(m.state.ConfState))
	if err != nil {
		return 0, zero, err
	}
	var count uint64
	var digest [32]byte
	for len(rows) > 0 {
		n := len(rows)
		if limit := m.options.TxnLimits.MaxDocuments; limit > 0 {
			n = min(n, limit-1)
		}
		if limit := m.options.TxnLimits.MaxBytes; limit > 0 {
			remaining := limit - int64(len(stateKey)+envelopeBytes)
			for i, row := range rows[:n] {
				remaining -= int64(len(row.Key) + len(row.Value))
				if remaining < 0 {
					n = i
					break
				}
			}
		}
		if n <= 0 {
			return 0, zero, ErrSchemaProfile
		}
		count, digest, err = m.advanceBootstrapBatch(rows[:n])
		if err != nil {
			return 0, zero, err
		}
		rows = rows[n:]
	}
	return count, digest, nil
}

func (m *Machine) advanceBootstrapBatch(rows []storeio.RecoveryBatchEntry) (uint64, [32]byte, error) {
	var zero [32]byte
	r := &m.relations[0]
	// Preserve the existing canonical genesis hash exactly. Only changed
	// keys enter the write batch. The sorted scan retains no table image.
	h, err := newCanonicalImageHasher(r.name, r.target.Validation, r.target.ValidationDigest, r.target.Validator)
	if err != nil {
		return 0, zero, err
	}
	snap, err := r.target.Table.Snapshot()
	if err != nil {
		return 0, zero, err
	}
	at := 0
	emit := func() error {
		row := rows[at]
		at++
		if row.Kind == storeio.RecoveryRecordKindDelete {
			return nil
		}
		return h.add(row.Key, row.Value)
	}
	err = snap.RangeRaw(func(k, v []byte) error {
		for at < len(rows) {
			switch bytes.Compare(rows[at].Key, k) {
			case -1:
				if e := emit(); e != nil {
					return e
				}
			case 0:
				return emit()
			default:
				return h.add(k, v)
			}
		}
		return h.add(k, v)
	})
	if err = errors.Join(err, snap.Close()); err != nil {
		return 0, zero, err
	}
	for at < len(rows) {
		if err = emit(); err != nil {
			return 0, zero, err
		}
	}
	digest := h.sum()
	next := m.state
	next.DataChainDigest, err = dataChainSeedDigest(next.ApplyContractDigest, digest)
	if err != nil {
		return 0, zero, err
	}
	if next.DataChainDigest == m.state.DataChainDigest {
		return r.target.Table.Len(), digest, nil
	}
	envelope, err := AppendState(m.stateEncodeBuf[:0], next)
	if err != nil {
		return 0, zero, err
	}
	m.stateEncodeBuf = envelope
	err = m.checkpointGroup.Update(1, m.members, m.options.TxnLimits, func(batch *durable.DatabaseBatch) error {
		system, e := batch.TableHandle(m.system.Table)
		if e != nil {
			return e
		}
		if e = system.Put(stateKey, envelope); e != nil {
			return e
		}
		user, e := batch.TableHandle(r.target.Table)
		if e != nil {
			return e
		}
		for _, row := range rows {
			if row.Kind == storeio.RecoveryRecordKindDelete {
				e = user.Delete(row.Key)
			} else {
				e = user.Put(row.Key, row.Value)
			}
			if e != nil {
				return e
			}
		}
		return nil
	})
	if err != nil {
		return 0, zero, err
	}
	if err = m.checkpointGroup.Checkpoint(); err != nil {
		return 0, zero, err
	}
	m.state = next
	m.publication.DataChainDigest = next.DataChainDigest
	m.openedImageDigest = digest
	r.openedImage = digest
	r.openedGen = r.target.Table.Generation()
	return r.target.Table.Len(), digest, nil
}
