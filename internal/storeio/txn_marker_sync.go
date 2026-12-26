package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

func (m *TxnMarker) writeHeader(slot uint32, header TxnMarkerHeader) error {
	if _, err := EncodeTxnMarkerHeader(m.scratch, header); err != nil {
		return err
	}
	off := int64(slot) * TxnMarkerHeaderSize
	return writeTxnMarkerFull(
		m.writeAt, m.scratch[:TxnMarkerHeaderSize], off,
	)
}

func writeTxnMarkerFull(
	writeAt func([]byte, int64) (int, error), p []byte, off int64,
) error {
	n, err := writeAt(p, off)
	if err != nil {
		return err
	}
	if n != len(p) {
		return io.ErrShortWrite
	}
	return nil
}

func (m *TxnMarker) writeHeaderFaultable(slot uint32, header TxnMarkerHeader) error {
	if err := txnMarkerCreateHeaderFault(); err != nil {
		return err
	}
	return m.writeHeader(slot, header)
}

func (m *TxnMarker) scanDecisions(dst *TxnDecisions) error {
	if err := m.Flush(); err != nil {
		return err
	}
	m.cursor = 0
	m.nextSequence = m.header.BaseSequence + 1
	*dst = TxnDecisions{
		sourceDir:     m.sourceDir,
		sourceDirInfo: m.sourceDirInfo,
		markerID:      m.header.MarkerID,
		epoch:         m.header.Epoch,
	}
	// A terminal BaseSequence is a valid exhausted log. Recycle leaves the old
	// record bytes intact, and sequence zero is never a legal successor, so do
	// not reinterpret stale current-magic bytes after exhaustion.
	if m.nextSequence == 0 {
		return nil
	}

	// Empty / fully recycled logs begin with a zeroed region. Bad magic is the
	// authoritative truncatable-tail marker, so prove that from the first word
	// before materializing Capacity bytes.
	if _, err := readFullAt(
		m.file, m.scratch[:4], txnMarkerRegionStart,
	); err != nil {
		return err
	}
	if binary.LittleEndian.Uint32(m.scratch[:4]) == 0 {
		return nil
	}

	region := make([]byte, m.header.Capacity)
	if _, err := readFullAt(m.file, region, txnMarkerRegionStart); err != nil {
		return err
	}
	cursor := uint64(0)
	sequence := m.header.BaseSequence + 1
	lastTxnID := uint64(0)
	var targetScratch []TxnTableRef
	for cursor < m.header.Capacity {
		rec, padded, err := decodeTxnMarkerInto(region[cursor:], sequence, targetScratch)
		if err != nil {
			if errors.Is(err, errTxnMarkerTruncatableTail) {
				break
			}
			return err
		}
		if cap(rec.Targets) > cap(targetScratch) {
			targetScratch = rec.Targets[:0]
		}
		if cursor+uint64(padded) > m.header.Capacity {
			break
		}
		switch rec.Kind {
		case TxnMarkerRecordKindDecision:
			if rec.TxnID <= lastTxnID {
				return txnMarkerSemanticError(
					"decision txn ids are not strictly increasing",
				)
			}
			if dst.decisions == nil {
				dst.decisions = make(map[uint64][]TxnTableRef)
			}
			for _, target := range rec.Targets {
				if _, retired := dst.retired[target.StoreID]; retired {
					return txnMarkerSemanticError(
						"decision names an already-retired participant",
					)
				}
			}
			if _, exists := dst.decisions[rec.TxnID]; exists {
				return txnMarkerSemanticError("duplicate txn id")
			}
			targets := make([]TxnTableRef, len(rec.Targets))
			copy(targets, rec.Targets)
			dst.decisions[rec.TxnID] = targets
			dst.decisionIDs = append(dst.decisionIDs, rec.TxnID)
			dst.maxTxnID = rec.TxnID
			lastTxnID = rec.TxnID
		case TxnMarkerRecordKindRetirement:
			if dst.retired == nil {
				dst.retired = make(map[[16]byte]struct{})
			}
			if _, exists := dst.retired[rec.StoreID]; exists {
				return txnMarkerSemanticError("duplicate participant retirement")
			}
			dst.retired[rec.StoreID] = struct{}{}
		default:
			return txnMarkerSemanticError("unknown record kind")
		}
		if rec.Sequence > dst.maxDCSN {
			dst.maxDCSN = rec.Sequence
		}
		cursor += uint64(padded)
		sequence++
		if sequence == 0 {
			break
		}
	}
	m.cursor = cursor
	m.nextSequence = sequence
	m.lastTxnID = lastTxnID
	m.retired = make(map[[16]byte]struct{}, len(dst.retired))
	for storeID := range dst.retired {
		m.retired[storeID] = struct{}{}
	}
	return nil
}

// AppendDecision appends one committed decision and returns its assigned DCSN.
// It does not sync; the caller issues Sync exactly once after the append.
func (m *TxnMarker) AppendDecision(
	txnID uint64, targets []TxnTableRef) (uint64, error) {
	if m.nextSequence == 0 {
		return 0, ErrTxnMarkerFull
	}
	if txnID == 0 || txnID <= m.lastTxnID || txnID == ^uint64(0) {
		return 0, fmt.Errorf("%w: txn id is not a usable strict successor", ErrInvalidWrite)
	}
	for _, target := range targets {
		if _, retired := m.retired[target.StoreID]; retired {
			return 0, fmt.Errorf(
				"%w: decision names an already-retired participant", ErrInvalidWrite,
			)
		}
	}
	padded, ok := checkedTxnDecisionPaddedSize(len(targets))
	if !ok {
		return 0, fmt.Errorf("%w: decision record length", ErrInvalidWrite)
	}
	end, ok := checkedSizeAdd(m.cursor, uint64(padded), ^uint64(0))
	if !ok || end > m.header.Capacity {
		return 0, ErrTxnMarkerFull
	}
	offset := int64(txnMarkerRegionStart) + int64(m.cursor)
	if err := m.writeEncoded(padded, offset, func(dst []byte) error {
		_, err := encodeTxnDecisionRecord(dst, m.nextSequence, txnID, targets)
		return err
	}); err != nil {
		return 0, err
	}
	m.cursor = end
	sequence := m.nextSequence
	m.nextSequence++
	m.lastTxnID = txnID
	return sequence, nil
}

// AppendRetirement appends one target-retired record and returns its
// assigned DCSN. It does not sync.
func (m *TxnMarker) AppendRetirement(storeID [16]byte) (uint64, error) {
	if m.nextSequence == 0 {
		return 0, ErrTxnMarkerFull
	}
	if _, retired := m.retired[storeID]; retired {
		return 0, fmt.Errorf("%w: duplicate participant retirement", ErrInvalidWrite)
	}
	padded, ok := checkedTxnRetirementPaddedSize()
	if !ok {
		return 0, fmt.Errorf("%w: retirement record length", ErrInvalidWrite)
	}
	end, ok := checkedSizeAdd(m.cursor, uint64(padded), ^uint64(0))
	if !ok || end > m.header.Capacity {
		return 0, ErrTxnMarkerFull
	}
	offset := int64(txnMarkerRegionStart) + int64(m.cursor)
	if err := m.writeEncoded(padded, offset, func(dst []byte) error {
		_, err := encodeTxnRetirementRecord(dst, m.nextSequence, storeID)
		return err
	}); err != nil {
		return 0, err
	}
	m.cursor = end
	sequence := m.nextSequence
	m.nextSequence++
	if m.retired == nil {
		m.retired = make(map[[16]byte]struct{})
	}
	m.retired[storeID] = struct{}{}
	return sequence, nil
}

// Sync issues the power-safe barrier on the decision-log file alone. The
// decision sync is the sole atomic commit point for multi-table commits.
func (m *TxnMarker) Sync() error {
	if err := m.Flush(); err != nil {
		return err
	}
	return m.markerSync(m.file)
}

// Recycle resets the record region for a new epoch. It rewrites the opposite
// header slot with newEpoch, an advanced base sequence, and a bumped recycle
// count, then syncs. Stale record bytes are never zeroed: the new BaseSequence
// anchor makes them fail monotonic-sequence validation.
//
// The in-memory header advances only after the write and sync both succeed.
func (m *TxnMarker) Recycle(newEpoch uint64) error {
	if newEpoch <= m.header.Epoch {
		return fmt.Errorf("%w: recycle epoch did not advance", ErrTxnMarkerCorrupt)
	}
	return m.recycleTo(newEpoch, m.nextSequence-1)
}

// RecycleAtRecoveryAnchor resets the record region under authenticated recovery
// authority. The identity must match, the epoch must be the exact successor,
// and the base may discard a scanned suffix but cannot precede the selected
// header's durable base. If the authenticated base equals the old base while a
// suffix is present, the first record sector is zeroed and synced before the
// successor header is published. This makes the old-header crash state empty
// and prevents that aborted suffix from scanning under the new epoch.
func (m *TxnMarker) RecycleAtRecoveryAnchor(anchor TxnMarkerRecoveryAnchor) error {
	if anchor.MarkerID != m.header.MarkerID {
		return fmt.Errorf("%w: recovery recycle marker identity", ErrTxnMarkerCorrupt)
	}
	if m.header.Epoch == ^uint64(0) || anchor.Epoch != m.header.Epoch+1 {
		return fmt.Errorf("%w: recovery recycle epoch is not the successor", ErrTxnMarkerCorrupt)
	}
	if anchor.BaseSequence < m.header.BaseSequence {
		return fmt.Errorf("%w: recovery recycle base moved backward", ErrTxnMarkerCorrupt)
	}
	// Qualify every fallible semantic bound before invalidating authenticated
	// suffix bytes. RecycleTo repeats this guard as the generic defense.
	if m.header.RecycleCount == ^uint64(0) {
		return fmt.Errorf("%w: recycle count exhausted", ErrInvalidWrite)
	}
	if anchor.BaseSequence == m.header.BaseSequence && m.cursor != 0 {
		sector := m.scratch[:TxnMarkerMinSectorSize]
		clear(sector)
		if err := writeTxnMarkerFull(m.writeAt, sector, txnMarkerRegionStart); err != nil {
			if len(m.writeBuf) > 0 {
				m.writeBuf = m.writeBuf[:0]
				if m.writeBufErr == nil {
					m.writeBufErr = err
				}
			}
			return err
		}
		if err := m.markerSync(m.file); err != nil {
			if len(m.writeBuf) > 0 {
				m.writeBuf = m.writeBuf[:0]
				if m.writeBufErr == nil {
					m.writeBufErr = err
				}
			}
			return err
		}
	}
	return m.recycleTo(anchor.Epoch, anchor.BaseSequence)
}

func (m *TxnMarker) recycleTo(newEpoch, baseSequence uint64) error {
	if m.header.RecycleCount == ^uint64(0) {
		return fmt.Errorf("%w: recycle count exhausted", ErrInvalidWrite)
	}
	next := m.header
	next.Epoch = newEpoch
	next.BaseSequence = baseSequence
	next.RecycleCount++
	slot := m.headerSlot ^ 1
	if err := m.writeHeader(slot, next); err != nil {
		return err
	}
	if err := m.markerSync(m.file); err != nil {
		return err
	}
	m.header = next
	m.headerSlot = slot
	m.cursor = 0
	m.writeBuf = m.writeBuf[:0]
	m.writeBufErr = nil
	m.nextSequence = baseSequence + 1
	m.lastTxnID = 0
	m.retired = nil
	return nil
}
