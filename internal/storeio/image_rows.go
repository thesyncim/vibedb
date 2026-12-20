package storeio

import "encoding/binary"

// ImageDecoder owns reusable record and decision scratch for one cursor.
type ImageDecoder struct {
	entries [8]RecoveryBatchEntry
	refs    [8]TxnTableRef
}

// ImageRows decodes only native, authenticated record boundaries from
// an already verified frame. Uncommitted conditional prepares are skipped.
func (decoder *ImageDecoder) ImageRows(dst []RecoveryBatchEntry, h RecoveryJournalHeader, b []byte, marker TxnMarkerHeader, decisions []byte) ([]RecoveryBatchEntry, error) {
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
	for len(b) > 0 {
		if len(b) < RecoveryJournalRecordPrefixSize {
			return nil, ErrJournalGap
		}
		scratch := decoder.entries[:]
		if cap(dst)-len(dst) > len(scratch) {
			scratch = dst[len(dst):cap(dst)]
		}
		r, n, err := decodeRecoveryInto(b, h.SectorSize, binary.LittleEndian.Uint64(b[8:]), scratch)
		if err != nil {
			return nil, err
		}
		if n <= 0 || n > len(b) {
			return nil, ErrJournalGap
		}
		b = b[n:]
		if r.Kind == RecoveryRecordKindConditionalBatch {
			ok, err := decoder.imageCommitted(h, r, marker, decisions, &nextDecision)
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

func (decoder *ImageDecoder) imageCommitted(h RecoveryJournalHeader, r RecoveryRecord, marker TxnMarkerHeader, decisions []byte, next *int) (bool, error) {
	if r.Conditional.MarkerID != marker.MarkerID || r.Conditional.MarkerEpoch != marker.Epoch {
		return false, ErrJournalGap
	}
	// Consecutive commits normally follow marker order. Wrap once on a
	// miss so an abandoned prepare cannot hide a later committed record.

	for _, span := range [2][2]int{{*next, len(decisions)}, {0, *next}} {
		b := decisions[span[0]:span[1]]
		for len(b) > 0 {
			if len(b) < TxnMarkerRecordPrefixSize {
				return false, ErrJournalGap
			}
			d, n, e := decodeTxnMarkerInto(b, binary.LittleEndian.Uint64(b[8:]), decoder.refs[:])
			if e != nil {
				return false, e
			}
			if n <= 0 || n > len(b) {
				return false, ErrJournalGap
			}
			b = b[n:]
			if d.Kind != TxnMarkerRecordKindDecision || d.TxnID != r.Conditional.TxnID {
				continue
			}
			for _, t := range d.Targets {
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
