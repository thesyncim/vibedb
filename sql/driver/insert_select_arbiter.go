package driver

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// streamArbiter arbitrates a streamed INSERT ... SELECT ... ON CONFLICT
// (unique columns) against one unique index that is not the primary key.
//
// A row conflicts when another live row of the transaction's view holds the
// same non-NULL tuple. The view is the write set over the snapshot, so the
// arbiter keeps a tuple -> primary key map of every live write-set row in the
// transaction's spill file (bounded memory), filled once from the write set
// when the statement starts and maintained as the statement writes. A tuple
// it does not hold is probed in the snapshot's index; a snapshot row the
// write set has replaced or deleted is not in the view.
type streamArbiter struct {
	index     compiledUniqueIndex
	tuples    *txSpillSet
	snapshot  *durable.Snapshot
	workspace durable.IndexWorkspace
	masks     []store.Mask
	tuple     []byte
	old       []byte
	doc       []byte
}

var errInternalArbiter = errors.New("vibedb: internal ON CONFLICT arbiter maps a tuple to a row that is not live")

// newStreamArbiter builds the arbiter of index for state. The tuple map lives
// in the transaction's spill file, which is opened if needed.
func (t *tx) newStreamArbiter(state *txTable, index *indexMeta) (*streamArbiter, error) {
	compiled, err := compileSingleUniqueIndex(index)
	if err != nil {
		return nil, err
	}
	if t.spill == nil {
		spill, err := openTxSpill(t.conn.db.path)
		if err != nil {
			return nil, err
		}
		t.spill = spill
	}
	tuples, err := newTxSpillSet(t.spill)
	if err != nil {
		return nil, err
	}
	a := &streamArbiter{index: compiled, tuples: tuples}
	if state.snapshot != nil && !state.truncated {
		a.snapshot = state.snapshot
	}
	w := &state.writes
	for i := range w.count() {
		key, m := w.at(i)
		if m.remove {
			continue
		}
		if err := a.add(key, m.document()); err != nil {
			return nil, err
		}
	}
	return a, nil
}

func (a *streamArbiter) close() {
	if a != nil {
		a.workspace.Release()
	}
}

// add maps document's tuple to key.
func (a *streamArbiter) add(key string, document []byte) error {
	tuple, present, err := appendUniqueTupleKey(a.tuple[:0], document, a.index)
	a.tuple = tuple
	if err != nil || !present {
		return err
	}
	_, _, err = a.tuples.put(byteview.String(tuple), []byte(key), false, false, 0)
	return err
}

// drop removes document's tuple from the map.
func (a *streamArbiter) drop(document []byte) error {
	tuple, present, err := appendUniqueTupleKey(a.tuple[:0], document, a.index)
	a.tuple = tuple
	if err != nil || !present {
		return err
	}
	_, _, err = a.tuples.put(byteview.String(tuple), nil, true, false, 0)
	return err
}

// written records that key now holds document in the write set, replacing
// previous (nil when key held no live row).
func (a *streamArbiter) written(key string, previous, document []byte) error {
	if previous != nil {
		if err := a.drop(previous); err != nil {
			return err
		}
	}
	return a.add(key, document)
}

// conflict returns the live row of the view whose tuple equals document's.
// The returned document is valid until the next call.
func (a *streamArbiter) conflict(ctx context.Context, state *txTable, document []byte) (key string, existing []byte, found bool, err error) {
	tuple, present, err := appendUniqueTupleKey(a.tuple[:0], document, a.index)
	a.tuple = tuple
	if err != nil || !present {
		return "", nil, false, err
	}
	if m, ok := a.tuples.get(byteview.String(tuple)); ok && !m.remove {
		key = string(m.document())
		row, live := state.writes.get(key)
		if !live || row.remove {
			return "", nil, false, errInternalArbiter
		}
		a.doc = append(a.doc[:0], row.document()...)
		return key, a.doc, true, nil
	}
	if a.snapshot == nil {
		return "", nil, false, nil
	}
	key, a.doc, found, err = findUniqueConflictRowLocked(
		ctx, state.incarnation, a.snapshot, a.index, document, tuple,
		&a.workspace, &a.masks, a.doc[:0], state.limits.MaxKeyBytes,
	)
	if err != nil || !found {
		return "", nil, false, err
	}
	if state.writes.has(key) {
		// The transaction replaced or deleted that row: a live
		// replacement holding the tuple is in the map.
		return "", nil, false, nil
	}
	return key, a.doc, true, nil
}
