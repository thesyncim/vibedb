package storeio

// ImageGroup validates a native group before a publisher can advance its
// restart checkpoint. It borrows the marker from one verified WAL frame.
type ImageGroup struct {
	bindings  splitBindings
	remaining int
}

// Marker verifies the sequence of decisions and counts all required prepares.
// Marker creation writes both identical slots before the first transaction.
func (g *ImageGroup) Marker(p MarkerPosition, off, size uint64, data []byte) (MarkerPosition, error) {
	if off != p.Offset || len(data) == 0 {
		return p, ErrJournalGap
	}
	if off == 0 {
		if len(data) <= txnMarkerRegionStart {
			return p, ErrJournalGap
		}
		h, err := DecodeTxnMarkerHeader(data)
		if err != nil || size != txnMarkerRegionStart+h.Capacity {
			return p, ErrJournalGap
		}
		other, err := DecodeTxnMarkerHeader(data[TxnMarkerHeaderSize:])
		if err != nil || other != h {
			return p, ErrJournalGap
		}
		p.Header = h
		p.Sequence = h.BaseSequence + 1
		data = data[txnMarkerRegionStart:]
		p.Offset = txnMarkerRegionStart
	} else if size != 0 || off < txnMarkerRegionStart {
		return p, ErrJournalGap
	}
	end := txnMarkerRegionStart + p.Header.Capacity
	if p.Offset > end || uint64(len(data)) > end-p.Offset {
		return p, ErrJournalGap
	}
	g.bindings.marker = p.Header
	g.bindings.decisions.Reset(data)
	g.remaining = 0
	for len(data) > 0 {
		rec, n, err := decodeTxnMarkerInto(data, p.Sequence, g.bindings.decisions.refs[:])
		if err != nil || n <= 0 || n > len(data) || rec.Kind != TxnMarkerRecordKindDecision || p.Sequence == ^uint64(0) {
			return p, ErrJournalGap
		}
		g.remaining += len(rec.Targets)
		p.Offset += uint64(n)
		p.Sequence++
		data = data[n:]
	}
	return p, nil
}

// Journal checks one unique participant's entire append. Strict generation
// order prevents counting one decision target twice in the same journal.
// It consumes private frame scratch, restoring the source generation in
// each batch and its decision before the caller hashes either byte range.
func (g *ImageGroup) Journal(p RecoveryPosition, sourceGeneration uint64, data []byte, rotation *ImageRotation) (RecoveryPosition, error) {
	if p.Offset > p.Header.Capacity || uint64(len(data)) > p.Header.Capacity-p.Offset || len(data) == 0 {
		return p, ErrJournalGap
	}
	g.bindings.next = 0
	total := len(data)
	if rotation != nil {
		rotation.candidate = rotation.proof
		rotation.boundary = 0
	}
	for len(data) > 0 {
		rec, n, err := scanRecoveryRecord(data, p.Header.SectorSize, p.Sequence, nil, true)
		if err != nil || n <= 0 || n > len(data) || p.Sequence == ^uint64(0) || p.Generation == ^uint64(0) || rec.Generation != p.Generation+1 || rec.Kind == RecoveryRecordKindDeltaBatch {
			return p, ErrJournalGap
		}
		if sourceGeneration == ^uint64(0) {
			return p, ErrJournalGap
		}
		sourceGeneration++
		if rec.Kind == RecoveryRecordKindConditionalBatch {
			if g.remaining <= 0 || !g.bindings.translate(p.Header, rec, sourceGeneration) {
				return p, ErrJournalGap
			}
			g.remaining--
		}
		if rotation != nil && p.Sequence <= rotation.header.BaseSequence {
			rotation.candidate = chainRecord(rotation.candidate, data[:n], rec.Kind)
			if p.Sequence == rotation.header.BaseSequence {
				if rotation.candidate != rotation.header.ImageProof || sourceGeneration > rotation.header.BaseGeneration {
					return p, ErrJournalGap
				}
				rotation.boundary = total - len(data) + n
			}
		}
		if sourceGeneration != rec.Generation {
			if rec.Kind != RecoveryRecordKindBatch && rec.Kind != RecoveryRecordKindConditionalBatch {
				return p, ErrJournalGap
			}
			rewriteBatchGeneration(data[:n], sourceGeneration)
		}
		if rotation != nil && p.Sequence == rotation.header.BaseSequence {
			sourceGeneration = rotation.header.BaseGeneration
		}
		p.Sequence++
		p.Generation = rec.Generation
		p.Offset += uint64(n)
		data = data[n:]
	}
	return p, nil
}

func (g *ImageGroup) Complete() bool { return g.remaining == 0 }
