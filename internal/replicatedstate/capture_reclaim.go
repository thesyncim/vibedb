package replicatedstate

import (
	"crypto/sha256"
	"errors"

	"github.com/thesyncim/vibedb/store/durable"
)

var errCaptureReclaimBatchFull = errors.New("capture reclamation batch complete")

var captureFinishSentinelKey = [8]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}

// ReclaimRetiredTransitionCapture removes one bounded batch from the reserved
// replica-local capture collection. The caller must first authenticate completed
// schema lineage and the release of old-generation readers. The header digest
// fences this batch against a different capture; it is deleted only when alone.
// Raft state, durable sessions, user rows and storage identities are unchanged.
func (m *Machine) ReclaimRetiredTransitionCapture(header [32]byte, sourceSchema uint64, limit int) (bool, error) {
	if m == nil || header == ([32]byte{}) || sourceSchema == 0 || limit < 1 || limit > 1024 {
		return false, ErrTransitionCapture
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkUsable(); err != nil {
		return false, err
	}
	if !m.initialized || m.capture != nil || m.reservedCaptureTarget.Collection == nil || sourceSchema >= m.binding.SchemaGeneration {
		return false, ErrTransitionCapture
	}
	return m.reclaimRetiredCaptureLocked(header, limit)
}

// ReclaimRetiredSplitCapture removes one bounded batch from the reserved
// replica-local capture collection after CommandSplitCaptureRetire detached a
// completed split's capture. It is fenced by the exact header digest and
// requires the shard's ownership epoch to have advanced past the source epoch.
func (m *Machine) ReclaimRetiredSplitCapture(header [32]byte, sourceOwnershipEpoch uint64, limit int) (bool, error) {
	if m == nil || header == ([32]byte{}) || sourceOwnershipEpoch == 0 || limit < 1 || limit > 1024 {
		return false, ErrTransitionCapture
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkUsable(); err != nil {
		return false, err
	}
	if !m.initialized || m.capture != nil || sourceOwnershipEpoch >= m.binding.OwnershipEpoch {
		return false, ErrTransitionCapture
	}
	// Apply drains the same backlog one batch per entry, and shards without a
	// materialized capture collection have no backlog to reclaim.
	if m.reservedCaptureTarget.Collection == nil || m.reservedCaptureTarget.Collection.Len() == 0 {
		m.retiredCaptureBacklog = false
		return true, nil
	}
	done, err := m.reclaimRetiredCaptureLocked(header, limit)
	if done && err == nil {
		m.retiredCaptureBacklog = false
	}
	return done, err
}

func (m *Machine) reclaimRetiredCaptureLocked(header [32]byte, limit int) (bool, error) {
	target := m.reservedCaptureTarget
	var zero [8]byte
	raw, found, err := target.Collection.AppendRaw(nil, zero[:])
	if err != nil || !found || sha256.Sum256(raw) != header {
		return false, errors.Join(err, ErrTransitionCapture)
	}
	limit = min(limit, target.Collection.MaxBatchDocuments(), m.options.TxnLimits.MaxDocuments,
		target.Collection.MaxBatchBytes()/len(zero))
	// Deletes stage only their keys. Clamp before converting the byte budget
	// so even a very large configured int64 budget is safe on 32-bit hosts.
	if m.options.TxnLimits.MaxBytes/int64(len(zero)) < int64(limit) {
		limit = int(m.options.TxnLimits.MaxBytes / int64(len(zero)))
	}
	if limit < 1 {
		return false, ErrTransitionCapture
	}
	_, hasFinish, finishErr := target.Collection.AppendRaw(nil, captureFinishSentinelKey[:])
	if finishErr != nil {
		return false, errors.Join(finishErr, ErrTransitionCapture)
	}
	keys := make([][8]byte, 0, limit)
	if target.Collection.Len() == 1 {
		keys = append(keys, zero)
	} else if hasFinish && target.Collection.Len() == 2 {
		if limit >= 2 {
			// Delete the finish sentinel and header atomically when the batch
			// budget allows it.
			keys = append(keys, zero, captureFinishSentinelKey)
		} else {
			// Under MaxBatchDocuments==1, delete the finish sentinel first and
			// the header on the next call. A retired-epoch capture with Len()==1
			// is unambiguously in its final header-delete step because any live
			// post-seal capture has at least header + RecordOwnership (Len>=2).
			keys = append(keys, captureFinishSentinelKey)
		}
	} else {
		// An ephemeral current-generation scan reads pending deletes directly;
		// a leased Snapshot would force their physical materialization first.
		scan := func() error {
			return target.Collection.RangeRawCurrent(func(key, _ []byte) error {
				if len(key) != len(zero) {
					return ErrTransitionCapture
				}
				k := [8]byte(key)
				if k == zero || (hasFinish && k == captureFinishSentinelKey) {
					return nil
				}
				keys = append(keys, k)
				if len(keys) == limit {
					return errCaptureReclaimBatchFull
				}
				return nil
			})
		}
		err = scan()
		// A pending structural router can still require a physical fold. Only
		// the owning group may certify that cut, then retry this bounded scan.
		if errors.Is(err, durable.ErrCheckpointGroupPressure) && m.checkpointGroup != nil {
			if err = m.checkpointGroup.Checkpoint(); err != nil {
				m.fail(err)
				return false, err
			}
			keys = keys[:0]
			err = scan()
		}
		if errors.Is(err, errCaptureReclaimBatchFull) {
			err = nil
		}
		if err != nil {
			return false, err
		}
	}
	if len(keys) == 0 {
		return false, ErrTransitionCapture
	}
	write := func(batch *durable.DatabaseBatch) error {
		collection, err := batch.CollectionHandle(target.Collection)
		if err != nil {
			return err
		}
		for i := range keys {
			if err := collection.Delete(keys[i][:]); err != nil {
				return err
			}
		}
		return nil
	}
	members := []durable.NamedCollection{{Name: target.Name, Collection: target.Collection, BatchDocumentsHint: len(keys)}}
	if m.checkpointGroup != nil {
		err = m.checkpointGroup.Update(m.state.Applied, members, m.options.TxnLimits, write)
	} else {
		err = durable.UpdateCollections(m.txnLog, members, m.options.TxnLimits, write)
	}
	if err != nil {
		m.fail(err)
		return false, err
	}
	done := target.Collection.Len() == 0
	if done && m.checkpointGroup != nil {
		// Group Update publishes an unsynced suffix. Before the installer may
		// durably record cleanup completion (or the journal may be removed),
		// certify header absence so a crash cannot resurrect a retired stream.
		if err := m.checkpointGroup.Checkpoint(); err != nil {
			m.fail(err)
			return false, err
		}
	}
	return done, nil
}
