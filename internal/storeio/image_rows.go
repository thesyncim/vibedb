package storeio

import "encoding/binary"

// ImageDecoder owns reusable record scratch for one cursor.
type ImageDecoder struct {
	entries [8]RecoveryBatchEntry
	vjw     []vjwDecodeScratch
}

// ImageDecisions borrows the immutable marker bytes of one verified WAL
// frame. All participants can share the last decoded record. Never retain
// it when the frame buffer is reused.
type ImageDecisions struct {
	raw                   []byte
	refs                  [TxnMarkerMaxTables]TxnTableRef
	offset, length, count int
	txn                   uint64
	kind                  uint16
}

// Reset invalidates the decoded record even when raw reuses the same address.
func (d *ImageDecisions) Reset(raw []byte) {
	d.raw = raw
	d.length = 0
}

// ImageRows decodes only native, authenticated record boundaries from
// an already verified frame. Uncommitted conditional prepares are skipped.
func (decoder *ImageDecoder) ImageRows(dst []RecoveryBatchEntry, h RecoveryJournalHeader, b []byte, marker TxnMarkerHeader, decisions *ImageDecisions) ([]RecoveryBatchEntry, error) {
	// Decode into the unused output suffix when it is larger than the
	// inline scratch. Never leave skipped or rejected frame bytes pinned.
	defer clear(decoder.entries[:])
	original := dst[len(dst):cap(dst)]
	var success bool
	defer func() {
		if !success {
			clear(original)
		}
	}()
	nextDecision := 0
	vjwIdx := 0
	for len(b) > 0 {
		if len(b) < RecoveryJournalRecordPrefixSize {
			return nil, ErrJournalGap
		}
		scratch := decoder.entries[:]
		if cap(dst)-len(dst) > len(scratch) {
			scratch = dst[len(dst):cap(dst)]
		}
		var vjwSc *vjwDecodeScratch
		if wireKind := binary.LittleEndian.Uint16(b[4:6]); wireKind == recoveryRecordKindCompressedBatch || wireKind == recoveryRecordKindCompressedDeltaBatch {
			if vjwIdx == len(decoder.vjw) {
				decoder.vjw = append(decoder.vjw, vjwDecodeScratch{})
			}
			vjwSc = &decoder.vjw[vjwIdx]
			vjwIdx++
		}
		r, n, err := scanRecoveryRecordWithVJW(b, h.SectorSize, binary.LittleEndian.Uint64(b[8:]), scratch, vjwSc, false)
		if err != nil {
			return nil, err
		}
		if n <= 0 || n > len(b) {
			return nil, ErrJournalGap
		}
		b = b[n:]
		if r.Kind == RecoveryRecordKindConditionalBatch {
			ok, err := decisions.committed(h, r, marker, &nextDecision)
			if err != nil {
				return nil, err
			}
			if !ok {
				clear(r.Entries)
				continue
			}
		}
		if len(r.Entries) > 0 {
			if len(scratch) > len(decoder.entries) && len(r.Entries) <= len(scratch) {
				dst = dst[:len(dst)+len(r.Entries)]
			} else if len(dst) == 0 && len(r.Entries) > cap(scratch) {
				dst = r.Entries
			} else {
				dst = append(dst, r.Entries...)
			}
		} else {
			dst = append(dst, RecoveryBatchEntry{Kind: r.Kind, Key: r.Key, Value: r.Value})
		}
	}
	success = true
	return dst, nil
}

func (d *ImageDecisions) committed(h RecoveryJournalHeader, r RecoveryRecord, marker TxnMarkerHeader, next *int) (bool, error) {
	if r.Conditional.MarkerID != marker.MarkerID || r.Conditional.MarkerEpoch != marker.Epoch {
		return false, ErrJournalGap
	}
	if d == nil {
		return false, nil
	}
	decisions := d.raw
	// Consecutive commits normally follow marker order. Wrap once on a
	// miss so an abandoned prepare cannot hide a later committed record.

	for _, span := range [2][2]int{{*next, len(decisions)}, {0, *next}} {
		b := decisions[span[0]:span[1]]
		for len(b) > 0 {
			if len(b) < TxnMarkerRecordPrefixSize {
				return false, ErrJournalGap
			}
			offset := span[1] - len(b)
			if d.length == 0 || d.offset != offset {
				d.length = 0
				rec, n, err := decodeTxnMarkerInto(b, binary.LittleEndian.Uint64(b[8:]), d.refs[:])
				if err != nil {
					return false, err
				}
				d.offset, d.length, d.count = offset, n, len(rec.Targets)
				d.kind, d.txn = rec.Kind, rec.TxnID
			}
			if d.length <= 0 || d.length > len(b) {
				return false, ErrJournalGap
			}
			b = b[d.length:]
			if d.kind != TxnMarkerRecordKindDecision || d.txn != r.Conditional.TxnID {
				continue
			}
			for _, t := range d.refs[:d.count] {
				if t.StoreID == h.StoreID && t.JournalID == h.JournalID && t.PreparedGeneration == r.Generation {
					*next = span[1] - len(b)
					return true, nil
				}
			}
			return false, ErrJournalGap
		}
	}
	return false, nil
}
