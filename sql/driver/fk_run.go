package driver

import (
	"bytes"
	"context"
	"encoding/binary"

	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
)

// Outgoing foreign keys over a write set of any size.
//
// Each live candidate row contributes one record per foreign key: the
// referenced tuple in the parent's key order, carrying the raw values. The
// records are sorted, so equal references collapse to one probe and the
// probes walk the parent in key order. The check runs after the rows are in
// the write set, so a parent written by the same statement, including a row
// of a self-referencing table that comes later in the source, is found.

// validateForeignKeyRun checks every outgoing foreign key of the rows of w
// that mark makes candidates (all of them when mark is nil).
func validateForeignKeyRun(
	ctx context.Context,
	p *fkMutationPlan,
	childName string,
	meta *tableMeta,
	w *txWriteSet,
	mark *savepointTableMark,
	sorter *ingestSorter,
	spillLimit int64,
) error {
	if meta == nil || len(meta.ForeignKeys) == 0 || w.count() == 0 {
		return nil
	}
	if sorter == nil {
		sorter = new(ingestSorter)
	}
	sorter.Reset(spillLimit)
	defer sorter.Close()

	type fkRunKey struct {
		ptrs []vibejson.CompiledPointer
		perm []int
	}
	keys := make([]fkRunKey, len(meta.ForeignKeys))
	for i := range meta.ForeignKeys {
		fk := &meta.ForeignKeys[i]
		ptrs, err := p.pointers(fk.Columns)
		if err != nil {
			return err
		}
		parent, err := p.getTable(fk.RefTable)
		if err != nil {
			return err
		}
		_, _, perm, ok := p.effectiveTableMeta(fk.RefTable, parent.meta).matchUniqueBacking(fk.RefColumns)
		if !ok {
			return fkViolationError(childName, fk.Name, fk.RefTable)
		}
		keys[i] = fkRunKey{ptrs: ptrs, perm: perm}
	}

	var rawBuf [store.MaxIndexColumns][]byte
	var recKey, recPay []byte
	for i := 0; i < w.count(); i++ {
		if i&1023 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		key, m := w.at(i)
		if m.Remove {
			continue
		}
		if mark != nil && i < mark.orderLen {
			if mark.undo == nil || !mark.undo.HasString(key) {
				continue
			}
		}
		doc := m.Document()
		for f := range keys {
			raw, hasNull, err := extractFKRawValues(doc, keys[f].ptrs, rawBuf[:0])
			if err != nil {
				return err
			}
			if hasNull {
				continue
			}
			recKey = binary.BigEndian.AppendUint16(recKey[:0], uint16(f))
			var ok bool
			recKey, ok = appendOrderedTupleFromRaw(recKey, raw, keys[f].perm)
			if !ok {
				fk := &meta.ForeignKeys[f]
				return fkViolationError(childName, fk.Name, fk.RefTable)
			}
			recPay = recPay[:0]
			for _, v := range raw {
				recPay = binary.AppendUvarint(recPay, uint64(len(v)))
				recPay = append(recPay, v...)
			}
			if err := sorter.Add(recKey, recPay); err != nil {
				return err
			}
		}
	}
	if sorter.Empty() {
		return nil
	}
	if err := sorter.Finish(); err != nil {
		return err
	}
	var last []byte
	vals := make([][]byte, 0, store.MaxIndexColumns)
	for n := 0; ; n++ {
		if n&1023 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		key, payload, ok, err := sorter.Next()
		if err != nil || !ok {
			return err
		}
		if n > 0 && bytes.Equal(key, last) {
			continue
		}
		last = append(last[:0], key...)
		vals = vals[:0]
		for len(payload) > 0 {
			l, k := binary.Uvarint(payload)
			vals = append(vals, payload[k:k+int(l)])
			payload = payload[k+int(l):]
		}
		fk := &meta.ForeignKeys[binary.BigEndian.Uint16(key)]
		exists, err := p.parentTupleExists(fk.RefTable, fk.RefColumns, vals)
		if err != nil {
			return err
		}
		if !exists {
			return fkViolationError(childName, fk.Name, fk.RefTable)
		}
	}
}
