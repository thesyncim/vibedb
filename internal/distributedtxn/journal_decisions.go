package distributedtxn

import (
	"bytes"
	"context"
	"encoding/binary"
	"slices"
)

var decisionIDDomain = [8]byte{'D', 'E', 'C', 'I', 'S', 'I', 'O', 'N'}

func decisionEntryID(txnID uint64) ID {
	var id ID
	binary.LittleEndian.PutUint64(id[0:8], txnID)
	copy(id[8:16], decisionIDDomain[:])
	return id
}

func decisionControlReserve(status TxnDecisionStatus, resolved bool, payloadBytes int) uint64 {
	if resolved {
		return 0
	}
	resolvedBytes := journalEncodedEntryBytes(0)
	switch status {
	case TxnDecisionPending:
		return journalEncodedEntryBytes(payloadBytes) + resolvedBytes
	case TxnDecisionCommitted, TxnDecisionAborted:
		return resolvedBytes
	default:
		return 0
	}
}

func (j *Journal) replayInteractiveDecision(id ID, revision uint64, status TxnDecisionStatus, payload []byte) error {
	if revision == 0 || !status.valid() || id != decisionEntryID(revision) {
		return ErrCorrupt
	}
	rec, err := DecodeDecisionRecord(payload)
	if err != nil {
		return ErrCorrupt
	}
	if rec.TxnID != revision || rec.Status != status {
		return ErrCorrupt
	}
	existing := j.decisions.getOrZero(rec.TxnID)
	if existing != nil {
		if !existing.status.CanTransitionTo(rec.Status) || existing.status == rec.Status {
			return ErrCorrupt
		}
		if existing.resolved {
			return ErrCorrupt
		}
	}
	j.decisions.set(rec.TxnID, &journalDecisionRecord{
		raw:     bytes.Clone(payload),
		status:  rec.Status,
		reserve: decisionControlReserve(rec.Status, false, len(payload)),
	})
	j.unresolvedDecisions.set(rec.TxnID, struct{}{})
	if rec.TxnID > j.maxDecisionTxnID {
		j.maxDecisionTxnID = rec.TxnID
	}
	return nil
}

func (j *Journal) replayInteractiveDecisionResolved(id ID, revision uint64) error {
	if revision == 0 || id != decisionEntryID(revision) {
		return ErrCorrupt
	}
	existing := j.decisions.getOrZero(revision)
	if existing == nil || existing.resolved {
		return ErrCorrupt
	}
	if existing.status != TxnDecisionCommitted && existing.status != TxnDecisionAborted {
		return ErrCorrupt
	}
	existing.resolved = true
	existing.reserve = 0
	j.unresolvedDecisions.delete(revision)
	return nil
}

func (j *Journal) applyInteractiveDecisionLocked(op *journalCommitOp) {
	existing := j.decisions.getOrZero(op.decisionTxnID)
	nextReserve := decisionControlReserve(op.decisionStatus, false, len(op.raw))
	if existing != nil {
		j.replaceControlReserveLocked(existing.reserve, nextReserve)
		existing.raw = op.raw
		existing.status = op.decisionStatus
		existing.reserve = nextReserve
	} else {
		j.decisions.set(op.decisionTxnID, &journalDecisionRecord{
			raw:     op.raw,
			status:  op.decisionStatus,
			reserve: nextReserve,
		})
		j.controlReserve += op.reserve
	}
	j.unresolvedDecisions.set(op.decisionTxnID, struct{}{})
	if op.decisionTxnID > j.maxDecisionTxnID {
		j.maxDecisionTxnID = op.decisionTxnID
	}
}

func (j *Journal) applyInteractiveDecisionResolvedLocked(op *journalCommitOp) {
	existing := j.decisions.getOrZero(op.decisionTxnID)
	if existing == nil {
		return
	}
	j.replaceControlReserveLocked(existing.reserve, 0)
	existing.resolved = true
	existing.reserve = 0
	j.unresolvedDecisions.delete(op.decisionTxnID)
}

// PutDecision durably persists or transitions an interactive distributed
// transaction decision record through the journal's flat-combining group commit.
func (j *Journal) PutDecision(ctx context.Context, rec DecisionRecord) error {
	if j == nil {
		return ErrJournalClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if rec.TxnID == 0 || !rec.Status.valid() {
		return ErrInvalidState
	}

	var encodedBuf [decisionHeaderBytes + 64 + decisionTrailerSize]byte
	encoded, err := AppendDecisionRecord(encodedBuf[:0], rec)
	if err != nil {
		return err
	}
	id := decisionEntryID(rec.TxnID)
	entryBytes := journalEncodedEntryBytes(len(encoded))

	j.mu.Lock()
	if err := j.waitForWriteGateLocked(id, entryBytes); err != nil {
		j.mu.Unlock()
		return err
	}
	existing := j.decisions.getOrZero(rec.TxnID)
	var reserve uint64
	if existing != nil {
		if !existing.status.CanTransitionTo(rec.Status) {
			j.mu.Unlock()
			return ErrDecisionConflict
		}
		if existing.status == rec.Status {
			j.mu.Unlock()
			return nil
		}
		nextReserve := decisionControlReserve(rec.Status, false, len(encoded))
		if entryBytes+nextReserve > existing.reserve {
			extra := (entryBytes + nextReserve) - existing.reserve
			retained := j.retainedBytes + j.pendingRetainedBytes
			curReserve := j.controlReserve + j.pendingControlReserve
			if retained < j.retainedBytes || curReserve < j.controlReserve ||
				retained > MaxRetainedJournalBytes ||
				curReserve > MaxRetainedJournalBytes-retained ||
				extra > MaxRetainedJournalBytes-retained-curReserve {
				j.mu.Unlock()
				return ErrTooLarge
			}
		}
	} else {
		reserve = decisionControlReserve(rec.Status, false, len(encoded))
		if !j.admitsDataLocked(len(encoded), reserve) {
			j.mu.Unlock()
			return ErrTooLarge
		}
	}
	raw := bytes.Clone(encoded)
	return j.commitOpAndUnlock(journalCommitOp{
		kind:           journalInteractiveDecision,
		id:             id,
		reserve:        reserve,
		raw:            raw,
		decisionTxnID:  rec.TxnID,
		decisionStatus: rec.Status,
	}, byte(rec.Status), rec.TxnID, raw)
}

// GetDecision retrieves the durable interactive decision record for txnID.
func (j *Journal) GetDecision(ctx context.Context, txnID uint64) (DecisionRecord, bool, error) {
	if j == nil {
		return DecisionRecord{}, false, ErrJournalClosed
	}
	if err := ctx.Err(); err != nil {
		return DecisionRecord{}, false, err
	}
	j.mu.RLock()
	if j.closed {
		j.mu.RUnlock()
		return DecisionRecord{}, false, ErrJournalClosed
	}
	if j.sticky != nil {
		err := j.sticky
		j.mu.RUnlock()
		return DecisionRecord{}, false, err
	}
	existing := j.decisions.getOrZero(txnID)
	var raw []byte
	if existing != nil {
		raw = existing.raw
	}
	j.mu.RUnlock()
	if len(raw) == 0 {
		return DecisionRecord{}, false, nil
	}
	rec, err := DecodeDecisionRecord(raw)
	if err != nil {
		return DecisionRecord{}, false, err
	}
	return rec, true, nil
}

// MarkDecisionResolved durably records that all participant intents for txnID
// have been resolved so future startup recovery does not re-drive them.
func (j *Journal) MarkDecisionResolved(ctx context.Context, txnID uint64) error {
	if j == nil {
		return ErrJournalClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if txnID == 0 {
		return ErrInvalidState
	}
	id := decisionEntryID(txnID)
	j.mu.Lock()
	if err := j.waitForWriteGateLocked(id, journalEncodedEntryBytes(0)); err != nil {
		j.mu.Unlock()
		return err
	}
	existing := j.decisions.getOrZero(txnID)
	if existing == nil {
		j.mu.Unlock()
		return ErrJournalNotFound
	}
	if existing.resolved {
		j.mu.Unlock()
		return nil
	}
	if existing.status != TxnDecisionCommitted && existing.status != TxnDecisionAborted {
		j.mu.Unlock()
		return ErrInvalidState
	}
	return j.commitOpAndUnlock(journalCommitOp{
		kind:          journalInteractiveDecisionResolved,
		id:            id,
		decisionTxnID: txnID,
	}, 0, txnID, nil)
}

// ListDecisions returns all interactive decision records stored in the journal,
// sorted by TxnID ascending.
func (j *Journal) ListDecisions(ctx context.Context) ([]DecisionRecord, error) {
	return j.listDecisionsFiltered(ctx, false)
}

// ListUnresolvedDecisions returns all interactive decision records that have
// not yet been marked resolved, sorted by TxnID ascending.
func (j *Journal) ListUnresolvedDecisions(ctx context.Context) ([]DecisionRecord, error) {
	return j.listDecisionsFiltered(ctx, true)
}

func (j *Journal) listDecisionsFiltered(ctx context.Context, onlyUnresolved bool) ([]DecisionRecord, error) {
	if j == nil {
		return nil, ErrJournalClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	j.mu.RLock()
	if j.closed {
		j.mu.RUnlock()
		return nil, ErrJournalClosed
	}
	if j.sticky != nil {
		err := j.sticky
		j.mu.RUnlock()
		return nil, err
	}
	var raws [][]byte
	if onlyUnresolved {
		if j.unresolvedDecisions.len() == 0 {
			j.mu.RUnlock()
			return nil, nil
		}
		raws = make([][]byte, 0, j.unresolvedDecisions.len())
		for i := range j.unresolvedDecisions.slots {
			if !j.unresolvedDecisions.slots[i].used {
				continue
			}
			rec := j.decisions.getOrZero(j.unresolvedDecisions.slots[i].key)
			if rec == nil || rec.resolved {
				continue
			}
			raws = append(raws, rec.raw)
		}
	} else {
		raws = make([][]byte, 0, j.decisions.len())
		for i := range j.decisions.slots {
			if !j.decisions.slots[i].used {
				continue
			}
			rec := j.decisions.slots[i].val
			if rec == nil {
				continue
			}
			raws = append(raws, rec.raw)
		}
	}
	j.mu.RUnlock()

	out := make([]DecisionRecord, 0, len(raws))
	for _, raw := range raws {
		rec, err := DecodeDecisionRecord(raw)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	slices.SortFunc(out, func(a, b DecisionRecord) int {
		switch {
		case a.TxnID < b.TxnID:
			return -1
		case a.TxnID > b.TxnID:
			return 1
		default:
			return 0
		}
	})
	return out, nil
}

// MaxDecisionTxnID returns the highest interactive decision TxnID recorded in
// the journal.
func (j *Journal) MaxDecisionTxnID() uint64 {
	if j == nil {
		return 0
	}
	j.mu.RLock()
	defer j.mu.RUnlock()
	return j.maxDecisionTxnID
}

var (
	_ DecisionStore           = (*Journal)(nil)
	_ DecisionEnumerator      = (*Journal)(nil)
	_ DecisionResolutionStore = (*Journal)(nil)
)
