package driver

import (
	"bytes"
	"errors"

	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

const bulkStreamStartThreshold = 256

type txBulkStream struct {
	owner     *table
	stream    *durable.BulkLeafStream
	canonical bool
	rows      int
	bytes     int
}

func (state *txTable) abortBulkStream() {
	if state == nil || state.bulkStream == nil {
		return
	}
	bs := state.bulkStream
	state.bulkStream = nil
	_ = bs.stream.Abort()
	bs.owner.bulkStreamActive.Store(false)
}

func (state *txTable) materializeBulkStream(t *tx) error {
	if state == nil || state.bulkStream == nil {
		return nil
	}
	bs := state.bulkStream
	state.bulkStream = nil
	defer bs.owner.bulkStreamActive.Store(false)
	if state.writes.Spill() == nil && state.writes.count() == 0 {
		state.writes.reserve(min(bs.rows, 4096))
	}
	prevBytes := state.stagedBytes
	state.stagedBytes -= bs.bytes
	err := bs.stream.DrainRecords(func(key, value []byte) error {
		kStr := string(key)
		if t != nil {
			if err := t.maybeSpill(state, len(kStr)+len(value)); err != nil {
				return err
			}
		}
		if spill := state.writes.Spill(); spill != nil {
			if _, _, err := spill.Put(kStr, value, false, false, state.statementRevision); err != nil {
				return err
			}
			state.writes.AddDelta(1)
			state.stagedBytes += len(kStr) + len(value)
		} else {
			idx := state.writes.insertValue(kStr, txMutation{ConflictRevision: state.statementRevision})
			entry := &state.writes.Entries()[idx]
			state.setMutationDocument(entry, value, false)
			state.stagedBytes += len(kStr) + len(entry.Document())
		}
		if t != nil {
			t.trackHighWater(state)
		}
		return nil
	})
	if err != nil {
		state.stagedBytes = prevBytes
	}
	return err
}

func (t *tx) tryStartBulkStream(state *txTable, incomingKey string, incomingDoc []byte) (bool, error) {
	if t == nil || t.conn == nil || t.conn.db == nil || !t.conn.db.bulkLoad ||
		t.isolation != IsolationReadCommitted || len(t.savepoints) != 0 ||
		t.distributedTarget != nil || t.ddl != nil ||
		state.readCut != nil || state.pointBacked || state.truncated ||
		state.copySlab != nil || state.copyWide != nil || state.writes.Spill() != nil {
		return false, nil
	}
	tbl := state.incarnation
	if tbl == nil || tbl.meta == nil || tbl.meta.Columnar ||
		len(tbl.meta.Indexes) != 0 || len(state.uniqueIndexes) != 0 || len(tbl.meta.ForeignKeys) != 0 {
		return false, nil
	}
	d := t.conn.db
	if tbl.collection == nil {
		d.mu.Lock()
		if tbl.collection == nil && d.tables.get(state.name) == tbl && !d.closed {
			if _, err := d.materializeLocked(state.name, nil); err != nil {
				d.mu.Unlock()
				return false, err
			}
		}
		d.mu.Unlock()
	}
	col := tbl.collection
	if col == nil || !col.SyncsDeferred() || !col.IsEmpty() || !col.CanIngestSorted() {
		return false, nil
	}
	d.mu.RLock()
	hasDerived := d.stageHasDerivedIndexesLocked(state.name)
	d.mu.RUnlock()
	n := state.writes.count()
	if hasDerived || n == 0 {
		return false, nil
	}
	var prevKey []byte
	for i := range n {
		k, m := state.writes.at(i)
		kb := byteview.Bytes(k)
		if m.Remove || m.Existed || (i > 0 && bytes.Compare(prevKey, kb) >= 0) {
			return false, nil
		}
		prevKey = kb
	}
	if bytes.Compare(prevKey, byteview.Bytes(incomingKey)) >= 0 || !tbl.bulkStreamActive.CompareAndSwap(false, true) {
		return false, nil
	}
	canonical := t.canonicalInsertActive && !state.nonCanonicalStaged
	stream, err := col.BeginBulkLeafStream(canonical)
	if err != nil {
		tbl.bulkStreamActive.Store(false)
		return false, nil
	}
	fail := func(err error) (bool, error) {
		_ = stream.Abort()
		tbl.bulkStreamActive.Store(false)
		if errors.Is(err, durable.ErrBulkStreamFallback) {
			return false, nil
		}
		return false, err
	}
	bytesAdded := 0
	for i := range n {
		k, m := state.writes.at(i)
		doc := m.Document()
		if err := stream.Append(byteview.Bytes(k), doc); err != nil {
			return fail(err)
		}
		bytesAdded += len(k) + len(doc)
	}
	if err := stream.Append(byteview.Bytes(incomingKey), incomingDoc); err != nil {
		return fail(err)
	}
	bytesAdded += len(incomingKey) + len(incomingDoc)
	state.writes.reset(false)
	state.bulkStream = &txBulkStream{owner: tbl, stream: stream, canonical: canonical, rows: n + 1, bytes: bytesAdded}
	state.stagedBytes = bytesAdded
	t.trackHighWater(state)
	return true, nil
}
