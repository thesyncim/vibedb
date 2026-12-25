package driver

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// commitAutocommitLocked atomically commits all dirty tables in the plan.
// Must be called with p.db.mu held for writing and p.tx == nil.
func (p *fkMutationPlan) commitAutocommitLocked(ctx context.Context) error {
	if len(p.dirtyTables) == 0 {
		return nil
	}
	if err := p.validateAllFinalOutgoingFKs(ctx); err != nil {
		return err
	}
	if err := p.validateAllFinalUniqueConstraints(ctx); err != nil {
		return err
	}
	// Close read snapshots before committing writes.
	p.closeSnapshots()

	// Ensure all dirty tables with non-empty edits are materialized.
	var names [8]string
	dirty := slices.Grow(names[:0], len(p.dirtyTables))
	for _, name := range p.dirtyTables {
		if len(p.editOrder[name]) == 0 {
			continue
		}
		t := p.db.tables[name]
		if t == nil {
			return fmt.Errorf("%w: %q", ErrTableNotFound, name)
		}
		if t.collection == nil {
			// Check if there are any PUTs; DELETEs on an unmaterialized table are no-ops.
			hasPut := false
			for _, k := range p.editOrder[name] {
				if !p.edits[name][k].remove {
					hasPut = true
					break
				}
			}
			if !hasPut {
				continue
			}
			if _, err := p.db.materializeLocked(name, nil); err != nil {
				return err
			}
		}
		dirty = append(dirty, name)
	}
	if len(dirty) == 0 {
		return nil
	}

	// Physical layout never selects the commit protocol. Count writers
	// first so a cascade cannot publish a child before its parent.
	slices.Sort(dirty)
	var generations [8]uint64
	before := slices.Grow(generations[:0], len(dirty))
	for _, name := range dirty {
		before = append(before, p.db.tables[name].collection.LatestGeneration())
	}
	var err error
	if len(dirty) == 1 {
		err = p.commitOne(dirty[0])
	} else {
		err = p.commitTogether(dirty)
	}
	for i, name := range dirty {
		t := p.db.tables[name]
		if collectionMutationPublished(t.collection, before[i], err) {
			t.conflicts.recordKeys(p.editOrder[name])
			p.db.hnswOnFKEditsLocked(name, t, p.editOrder[name], p.edits[name])
			p.db.sidecarsOnFKEditsLocked(name, t, p.editOrder[name], p.edits[name])
		}
	}
	return mapDurableUniqueConstraintError(err)
}

// Both storage entry points consume a table to exhaustion before the
// next table begins. A delete of a never-published row cancels its insert.
type fkWrites struct {
	plan  *fkMutationPlan
	index int
}

func (w *fkWrites) next(name string) ([]byte, []byte, bool, bool) {
	keys := w.plan.editOrder[name]
	for w.index < len(keys) {
		k := keys[w.index]
		w.index++
		ed := w.plan.edits[name][k]
		if ed.remove && !ed.existed {
			continue
		}
		return byteview.Bytes(k), ed.newDoc, ed.remove, true
	}
	w.index = 0
	return nil, nil, false, false
}

func (p *fkMutationPlan) commitOne(name string) error {
	t := p.db.tables[name]
	err := t.collection.Update(func(batch *durable.WriteBatch) error {
		w := fkWrites{plan: p}
		for {
			key, doc, remove, ok := w.next(name)
			if !ok {
				return nil
			}
			if remove {
				if err := batch.Delete(key); err != nil {
					return err
				}
			} else if err := batch.Put(key, doc); err != nil {
				return err
			}
		}
	})
	// A pure columnar mutation can exceed the journal batch limit
	// and still publish one physical root.
	if t.isColumnar() && (errors.Is(err, durable.ErrBatchTooLarge) || errors.Is(err, durable.ErrDocumentTooLarge)) && t.collection.PersistenceError() == nil {
		return p.commitWideColumnar(name, err)
	}
	return err
}

func (p *fkMutationPlan) commitTogether(dirty []string) error {
	if p.db.txnLog == nil {
		return errors.New("vibedb: database transaction log is not open")
	}
	var local [8]durable.NamedTable
	members := slices.Grow(local[:0], len(dirty))
	for _, name := range dirty {
		c := p.db.tables[name].collection
		members = append(members, durable.NamedTable{Name: name, Table: c, BatchDocumentsHint: min(len(p.editOrder[name]), c.MaxBatchDocuments())})
	}
	w := fkWrites{plan: p}
	return durable.ApplyTableWrites(p.db.txnLog, members, p.db.txnLimits, w.next)
}

// Only one kind of edit can use the wide columnar publication. Combining
// the two operations here would make half of a mixed write observable.
func (p *fkMutationPlan) commitWideColumnar(name string, limitErr error) error {
	w := fkWrites{plan: p}
	var keys, docs [][]byte
	var deleting bool
	for {
		key, doc, remove, ok := w.next(name)
		if !ok {
			break
		}
		if len(keys) == 0 {
			deleting = remove
		} else if deleting != remove {
			return limitErr
		}
		keys = append(keys, key)
		if !remove {
			docs = append(docs, doc)
		}
	}
	t := p.db.tables[name]
	if len(docs) > 0 {
		return putColumnarDocs(t, keys, docs)
	}
	if len(keys) == 0 {
		return nil
	}
	_, err := deleteColumnarRows(t, keys)
	return err
}
