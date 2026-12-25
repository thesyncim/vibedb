package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

// AdvanceBootstrap is restricted to the private, never-served single-table
// bootstrap. The user pages and the system envelope share one exact-root
// publication. Reapplying a prefix after a crash is idempotent.
func (m *Machine) AdvanceBootstrap(rows []storeio.RecoveryBatchEntry, scratch *BootstrapScratch) (uint64, [32]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var zero [32]byte
	if scratch == nil || len(m.relations) != 1 || m.state.Applied != 1 || m.state.LastKind != RecordStaticSnapshot || m.checkpointGroup == nil || !m.checkpointGroup.IsWALBacked() || len(rows) == 0 {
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
		count, digest, err = m.advanceBootstrapBatch(rows[:n], scratch)
		if err != nil {
			return 0, zero, err
		}
		rows = rows[n:]
	}
	return count, digest, nil
}

func (m *Machine) advanceBootstrapBatch(rows []storeio.RecoveryBatchEntry, scratch *BootstrapScratch) (uint64, [32]byte, error) {
	var zero [32]byte
	r := &m.relations[0]
	snap, err := r.target.Table.Snapshot()
	if err != nil {
		return 0, zero, err
	}
	sum, count, err := scratch.delta(snap, m.bootstrapSum, r.target.Validator, rows)
	if err = errors.Join(err, snap.Close()); err != nil {
		return 0, zero, err
	}
	digest := bootstrapImageDigest(sum, count)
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
	if r.target.Table.Len() != count {
		return 0, zero, ErrStateCorrupt
	}
	m.bootstrapSum = sum
	m.state = next
	m.publication.DataChainDigest = next.DataChainDigest
	m.openedImageDigest = digest
	r.openedImage = digest
	r.openedGen = r.target.Table.Generation()
	return r.target.Table.Len(), digest, nil
}

// Give promoted seeds a distinct domain and bind the cardinality. A reopen
// reconstructs this independently from all rows during the standard audit.
func bootstrapImageDigest(sum [32]byte, count uint64) [32]byte {
	const domain = "vibedb/bootstrap/rows/v1\x00"
	var block [len(domain) + 8 + 32]byte
	copy(block[:], domain)
	binary.LittleEndian.PutUint64(block[len(domain):], count)
	copy(block[len(domain)+8:], sum[:])
	return sha256.Sum256(block[:])
}

func subtractBootstrapRow(sum *[32]byte, row [32]byte) {
	var borrow uint64
	for i := 0; i < 32; i += 8 {
		v, b := bits.Sub64(binary.LittleEndian.Uint64(sum[i:]), binary.LittleEndian.Uint64(row[i:]), borrow)
		binary.LittleEndian.PutUint64(sum[i:], v)
		borrow = b
	}
}

// BootstrapScratch is owned by a private member, never by ordinary sessions.
type BootstrapScratch struct {
	row incrementalRowHasher
	old []byte
	new []byte
}

// Rows have unique keys within a batch. Removing the old contribution before
// adding the new one makes replay of an interrupted checkpoint idempotent.
func (scratch *BootstrapScratch) delta(snap *durable.Snapshot, sum [32]byte, validator MutationValidator, rows []storeio.RecoveryBatchEntry) ([32]byte, uint64, error) {
	count := snap.Len()
	if count == 0 {
		sum = [32]byte{}
	}

	schema := snap.TypedTupleSchema()
	for _, row := range rows {
		old, found, e := snap.AppendDocument(scratch.old[:0], row.Key)
		if e != nil {
			return sum, 0, e
		}
		scratch.old = old
		if found {
			subtractBootstrapRow(&sum, scratch.row.digest(row.Key, old))
			count--
		}
		if row.Kind == storeio.RecoveryRecordKindPut {
			// The journal holds rows as the source table stored them.
			// The image digest covers their JSON form.
			value := row.Value
			if durable.IsTypedTuple(value) {
				if scratch.new, e = durable.AppendRowDocument(scratch.new[:0], schema, value); e != nil {
					return sum, 0, e
				}
				value = scratch.new
			}
			if e := validateImageRow(validator, row.Key, value); e != nil {
				return sum, 0, e
			}
			addCertifiedIncrementalDigest(&sum, scratch.row.digest(row.Key, value))
			count++
		}
	}
	if count == 0 {
		sum = sha256.Sum256(certifiedIncrementalEmptyDomain)
	}
	return sum, count, nil
}
