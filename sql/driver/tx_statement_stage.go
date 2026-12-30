package driver

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb-ext/txspill"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (t *tx) resolveKeyExistence(state *txTable, key string) (bool, error) {
	if state.bulkStream != nil {
		if state.bulkStream.stream.IsKeyAboveLast(byteview.Bytes(key)) {
			return false, nil
		}
		if err := state.materializeBulkStream(t); err != nil {
			return false, err
		}
	}
	if entry, present := state.writes.get(key); present {
		return entry.Existed, nil
	}
	t.trackSerializablePointRead(state, key)
	if state.truncated {
		return false, nil
	}
	if state.livePointCut {
		return state.incarnation.collection.ContainsKey(byteview.Bytes(key))
	}
	if state.snapshot == nil {
		return false, nil
	}
	if state.incarnation.isColumnar() {
		return hasColumnarKeyInSnapshot(state.snapshot, byteview.Bytes(key))
	}
	raw, found, err := state.snapshot.AppendRaw(
		state.existenceScratch[:0], byteview.Bytes(key),
	)
	state.existenceScratch = raw[:0]
	return found, err
}

func (t *tx) stage(state *txTable, key string, document []byte, remove bool) error {
	if state.copySlab != nil {
		if err := state.materializeCopyBulkSlab(); err != nil {
			return err
		}
	}
	existed, err := t.resolveKeyExistence(state, key)
	if err != nil {
		return err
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
		found, err := t.resolveKeyExistence(state, mutation.key)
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
	if state.bulkStream != nil {
		if !remove && !existed && len(t.savepoints) == 0 && (!state.bulkStream.canonical || t.canonicalInsertActive) {
			err := state.bulkStream.stream.Append(byteview.Bytes(key), document)
			if err == nil {
				state.bulkStream.rows++
				state.bulkStream.bytes += len(key) + len(document)
				state.stagedBytes += len(key) + len(document)
				t.trackHighWater(state)
				return nil
			}
			if !errors.Is(err, durable.ErrBulkStreamFallback) {
				return err
			}
		}
		if err := state.materializeBulkStream(t); err != nil {
			return err
		}
	}
	if !t.canonicalInsertActive {
		state.nonCanonicalStaged = true
	}
	if err := t.spillFailure(); err != nil {
		return err
	}
	if state.writes.Spill() == nil && state.writes.count() >= 1 &&
		!remove && !existed && len(t.savepoints) == 0 &&
		t.conn != nil && t.conn.db != nil && t.conn.db.bulkLoad &&
		(state.writes.count() == bulkStreamStartThreshold ||
			(txSpillPastBatch && state.batchDocuments > 0 &&
				(state.writes.count() >= state.batchDocuments || state.stagedBytes > state.batchBytes-(len(key)+len(document))))) {
		if started, err := t.tryStartBulkStream(state, key, document); err != nil {
			return err
		} else if started {
			return nil
		}
	}
	if err := t.maybeSpill(state, len(key)+len(document)); err != nil {
		return err
	}
	if spill := state.writes.Spill(); spill != nil {
		previous, present := spill.Get(key)
		if present {
			t.recordSavepointOverwrite(state, key, 0, &previous)
			if state.writes.unique != nil {
				if at, ok := state.writes.position(key); ok {
					state.writes.replace(at, &previous, document, remove)
				}
			}
			state.stagedBytes -= len(key) + len(previous.Document())
			state.writes.AddDelta(-rowDelta(previous))
		}
		if _, _, err := spill.Put(key, document, remove, existed, state.statementRevision); err != nil {
			return err
		}
		next := txMutation{Remove: remove, Existed: existed}
		if present {
			next.Existed = previous.Existed
		}
		state.writes.AddDelta(rowDelta(next))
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
			Existed:          existed,
			ConflictRevision: state.statementRevision,
		})
	} else {
		entry := &state.writes.Entries()[idx]
		t.recordSavepointOverwrite(state, key, idx, entry)
		state.writes.replace(idx, entry, document, remove)
		state.stagedBytes -= len(key) + len(entry.Document())
	}
	entry := &state.writes.Entries()[idx]
	state.setMutationDocument(entry, document, remove)
	state.stagedBytes += len(key) + len(entry.Document())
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
		return t.spill.Err()
	}
	return nil
}

// txSpillPastBatch lets tests pin the heap staging-file commit, which
// still serves targets whose write set cannot spill.
var txSpillPastBatch = true

// maybeSpill moves state's write set to disk once its estimated heap
// footprint, including the incoming bytes, passes txspill.Threshold. Only tables
// that commit through a staging file spill: every other target keeps its
// native single-publication bound, which already caps the heap set.
func (t *tx) maybeSpill(state *txTable, incoming int) error {
	w := &state.writes
	if w.Spill() != nil || !txSpillSupported || t.conn == nil || t.conn.db == nil ||
		state.readCut != nil || state.pointBacked || !state.incarnation.stagedCommitEligible() {
		return nil
	}
	// A set larger than one durable batch would commit through chunked
	// batch updates; spilled, it commits through sorted ingest.
	overBatch := txSpillPastBatch && state.batchDocuments > 0 &&
		(w.count() >= state.batchDocuments || state.stagedBytes > state.batchBytes-incoming)
	if !overBatch && state.stagedBytes+incoming+txSpillHeapBytesPerKey*(w.count()+1) <= txspill.Threshold {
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
	set, err := t.spill.NewSet()
	if err != nil {
		return err
	}
	var delta int64
	for i := range w.count() {
		key, m := w.at(i)
		if _, _, err := set.Put(key, m.Bytes, m.Remove, m.Existed, m.ConflictRevision); err != nil {
			return err
		}
		delta += rowDelta(m)
	}
	w.SetSpill(set, delta)
	return nil
}

// setMutationDocument replaces entry's row image with a copy of document, or
// clears it for a delete. A replacement that fits the existing buffer reuses
// it in place; otherwise bytes are appended into the table's geometric
// transaction arena to avoid one heap allocation per staged row.
func (s *txTable) setMutationDocument(entry *txMutation, document []byte, remove bool) {
	entry.Remove = remove
	if remove {
		entry.Bytes = nil
		return
	}
	if len(document) == 0 {
		entry.Bytes = entry.Bytes[:0]
		return
	}
	if cap(entry.Bytes) >= len(document) {
		entry.Bytes = append(entry.Bytes[:0], document...)
		return
	}
	if cap(s.docChunk)-len(s.docChunk) < len(document) {
		growByteChunkArena(&s.docChunk, &s.docChunks, len(document), 4096, s.limits.MaxBatchBytes-s.stagedBytes)
	}
	start := len(s.docChunk)
	s.docChunk = append(s.docChunk, document...)
	entry.Bytes = s.docChunk[start:len(s.docChunk):len(s.docChunk)]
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
