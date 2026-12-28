package driver

import (
	"context"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (t *tx) stage(state *txTable, key string, document []byte, remove bool) error {
	if state.copySlab != nil {
		if err := state.materializeCopyBulkSlab(); err != nil {
			return err
		}
	}
	existed := false
	if entry, present := state.writes.get(key); present {
		existed = entry.existed
	} else {
		t.trackSerializablePointRead(state, key)
		if !state.truncated && state.livePointCut {
			found, err := state.incarnation.collection.ContainsKey(byteview.Bytes(key))
			if err != nil {
				return err
			}
			existed = found
		} else if state.snapshot != nil && !state.truncated {
			var found bool
			var err error
			if state.incarnation.isColumnar() {
				found, err = hasColumnarKeyInSnapshot(state.snapshot, byteview.Bytes(key))
			} else {
				var raw []byte
				raw, found, err = state.snapshot.AppendRaw(
					state.existenceScratch[:0], byteview.Bytes(key),
				)
				state.existenceScratch = raw[:0]
			}
			if err != nil {
				return err
			}
			existed = found
		}
	}
	return t.stageKnown(state, key, document, remove, existed)
}

// applyStagedMutations is the transaction statement's two-phase publication.
// Resolve every potentially fallible snapshot lookup before changing pending;
// once that pass succeeds, stageKnown only updates transaction-owned memory.
func (t *tx) applyStagedMutations(
	state *txTable,
	staged []stagedTxMutation,
) error {
	if err := t.resolveStagedMutations(state, staged); err != nil {
		return err
	}
	return t.applyResolvedMutations(state, staged)
}

func (t *tx) resolveStagedMutations(
	state *txTable,
	staged []stagedTxMutation,
) error {
	return t.resolveStagedMutationsContext(
		backgroundContext, state, staged,
	)
}

func (t *tx) resolveStagedMutationsContext(
	ctx context.Context,
	state *txTable,
	staged []stagedTxMutation,
) error {
	if state.copySlab != nil {
		if err := state.materializeCopyBulkSlab(); err != nil {
			return err
		}
	}
	cancellable := ctx.Done() != nil
	for i := range staged {
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		mutation := &staged[i]
		if entry, present := state.writes.get(mutation.key); present {
			mutation.existed = entry.existed
			continue
		}
		t.trackSerializablePointRead(state, mutation.key)
		if state.truncated {
			continue
		}
		if state.livePointCut {
			found, err := state.incarnation.collection.ContainsKey(byteview.Bytes(mutation.key))
			if err != nil {
				return err
			}
			mutation.existed = found
			continue
		}
		if state.snapshot == nil {
			continue
		}
		var found bool
		var err error
		if state.incarnation.isColumnar() {
			found, err = hasColumnarKeyInSnapshot(state.snapshot, byteview.Bytes(mutation.key))
		} else {
			var raw []byte
			raw, found, err = state.snapshot.AppendRaw(
				state.existenceScratch[:0], byteview.Bytes(mutation.key),
			)
			state.existenceScratch = raw[:0]
		}
		if err != nil {
			return err
		}
		mutation.existed = found
	}
	return nil
}

// applyResolvedMutations publishes one resolved statement into state. Only a
// spill I/O failure can fail it, and that poisons the whole transaction, so a
// partly applied statement is never observable by a statement that runs.
func (t *tx) applyResolvedMutations(
	state *txTable,
	staged []stagedTxMutation,
) error {
	for i := range staged {
		mutation := &staged[i]
		if err := t.stageKnown(
			state, mutation.key, mutation.document,
			mutation.remove, mutation.existed,
		); err != nil {
			return err
		}
	}
	return nil
}

func (t *tx) stageKnown(
	state *txTable,
	key string,
	document []byte,
	remove, existed bool,
) error {
	if err := t.spillFailure(); err != nil {
		return err
	}
	if err := t.maybeSpill(state, len(key)+len(document)); err != nil {
		return err
	}
	if spill := state.writes.spill; spill != nil {
		previous, present := spill.get(key)
		if present {
			t.recordSavepointOverwrite(state, key, 0, &previous)
			if state.writes.unique != nil {
				if at, ok := state.writes.position(key); ok {
					state.writes.replace(at, &previous, document, remove)
				}
			}
			state.stagedBytes -= len(key) + len(previous.document())
			state.writes.delta -= rowDelta(previous)
		}
		if _, _, err := spill.put(key, document, remove, existed, state.statementRevision); err != nil {
			return err
		}
		next := txMutation{remove: remove, existed: existed}
		if present {
			next.existed = previous.existed
		}
		state.writes.delta += rowDelta(next)
		if !remove {
			state.stagedBytes += len(document)
		}
		state.stagedBytes += len(key)
		t.trackHighWater(state)
		return nil
	}
	idx, present := state.writes.findIndex(key)
	if !present {
		idx = state.writes.insertValue(key, txMutation{
			existed:          existed,
			conflictRevision: state.statementRevision,
		})
	} else {
		entry := &state.writes.entries[idx]
		t.recordSavepointOverwrite(state, key, idx, entry)
		state.writes.replace(idx, entry, document, remove)
		state.stagedBytes -= len(key) + len(entry.document())
	}
	entry := &state.writes.entries[idx]
	state.setMutationDocument(entry, document, remove)
	state.stagedBytes += len(key) + len(entry.document())
	t.trackHighWater(state)
	return nil
}

func (t *tx) trackHighWater(state *txTable) {
	if state.writes.count() > state.highWaterKeys {
		state.highWaterKeys = state.writes.count()
	}
	if state.stagedBytes > state.highWaterBytes {
		state.highWaterBytes = state.stagedBytes
	}
}

// spillFailure reports the I/O failure that poisoned this transaction's spill
// file, if any. A poisoned transaction runs no further statement and cannot
// commit.
func (t *tx) spillFailure() error {
	if t.stagingErr != nil {
		return t.stagingErr
	}
	if t.spill != nil {
		return t.spill.err
	}
	return nil
}

// txSpillPastBatch lets tests pin the heap staging-file commit, which
// still serves targets whose write set cannot spill.
var txSpillPastBatch = true

// maybeSpill moves state's write set to disk once its estimated heap
// footprint, including the incoming bytes, passes txSpillThreshold. Only tables
// that commit through a staging file spill: every other target keeps its
// native single-publication bound, which already caps the heap set.
func (t *tx) maybeSpill(state *txTable, incoming int) error {
	w := &state.writes
	if w.spill != nil || !txSpillSupported || t.conn == nil || t.conn.db == nil ||
		state.readCut != nil || state.pointBacked || !state.incarnation.stagedCommitEligible() {
		return nil
	}
	// A set larger than one durable batch would commit through chunked
	// batch updates; spilled, it commits through sorted ingest.
	overBatch := txSpillPastBatch && state.batchDocuments > 0 &&
		(w.count() >= state.batchDocuments || state.stagedBytes > state.batchBytes-incoming)
	if !overBatch && state.stagedBytes+incoming+txSpillHeapBytesPerKey*(w.count()+1) <= txSpillThreshold {
		return nil
	}
	return t.spillWrites(state)
}

// spillWrites moves state's heap write set into the transaction's spill
// file. The caller has checked that the set can spill.
func (t *tx) spillWrites(state *txTable) error {
	w := &state.writes
	if t.spill == nil {
		spill, err := openTxSpill(t.conn.db.path)
		if err != nil {
			return err
		}
		t.spill = spill
	}
	set, err := newTxSpillSet(t.spill)
	if err != nil {
		return err
	}
	var delta int64
	for i := range w.count() {
		key, m := w.at(i)
		if _, _, err := set.put(key, m.bytes, m.remove, m.existed, m.conflictRevision); err != nil {
			return err
		}
		delta += rowDelta(m)
	}
	w.index, w.entries, w.keyArena, w.keySpans, w.spill, w.delta = nil, nil, nil, nil, set, delta
	return nil
}

// setMutationDocument replaces entry's row image with a copy of document, or
// clears it for a delete. A replacement that fits the existing buffer reuses
// it in place; otherwise bytes are appended into the table's geometric
// transaction arena to avoid one heap allocation per staged row.
func (s *txTable) setMutationDocument(entry *txMutation, document []byte, remove bool) {
	entry.remove = remove
	if remove {
		entry.bytes = nil
		return
	}
	if len(document) == 0 {
		entry.bytes = entry.bytes[:0]
		return
	}
	if cap(entry.bytes) >= len(document) {
		entry.bytes = append(entry.bytes[:0], document...)
		return
	}
	if cap(s.docChunk)-len(s.docChunk) < len(document) {
		if cap(s.docChunk) != 0 {
			s.docChunks = append(s.docChunks, s.docChunk)
		}
		next := cap(s.docChunk) * 2
		if next < 4096 {
			next = 4096
		}
		if next < len(document) {
			next = len(document)
		}
		remaining := s.limits.MaxBatchBytes - s.stagedBytes
		if remaining > 0 && next > remaining {
			next = remaining
		}
		if next < len(document) {
			next = len(document)
		}
		s.docChunk = make([]byte, 0, next)
	}
	start := len(s.docChunk)
	s.docChunk = append(s.docChunk, document...)
	entry.bytes = s.docChunk[start:len(s.docChunk):len(s.docChunk)]
}

// Keep implements visibility filtering for the RF3 read cut. Ordinary local
// transactions have no cut and preserve their existing source fast paths.
func (s *txTable) Keep(key []byte) bool {
	return s.readCut == nil || s.readCut.OwnsKey(s.readRelation, key)
}

// span bounds the keys to read, unless it is empty. Rows the transaction
// inserted come from any key.
func materializeFilteredOverlayInto(seg *store.Segment, state *txTable, span primaryRangeBinding) error {
	seg.Reset()
	if state.snapshot != nil && state.snapshot.Len() > 0 {
		vrt := state.snapshot.TypedTupleSchema()
		var vrtBuf []byte
		err := state.snapshot.RangeBoundsRaw(span.lower, span.upper, span.lowerExclusive, func(key, doc []byte) error {
			if !state.Keep(key) {
				return nil
			}
			val, present, shadowed := state.Lookup(key)
			if shadowed {
				if !present {
					return nil
				}
				_, err := seg.Append(val)
				return err
			}
			if vrt != nil && durable.IsTypedTuple(doc) {
				var derr error
				vrtBuf, derr = durable.AppendVRT1AsCanonicalJSON(vrtBuf[:0], vrt, doc)
				if derr != nil {
					return derr
				}
				doc = vrtBuf
			}
			_, err := seg.Append(doc)
			return err
		})
		if err != nil {
			return err
		}
	}
	return state.RangeInserts(func(doc []byte) error {
		_, err := seg.Append(doc)
		return err
	})
}
