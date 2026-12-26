package driver

import (
	"bytes"
	"context"
	"strconv"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Use one exact integer component to reject unrelated child rows before
// reconstructing documents. The normal tuple comparison still verifies
// every candidate, including the other columns of a composite key.
func columnarFKProbe(t *table, fk foreignKeyMeta, parent [][]byte) (string, int64) {
	for i, path := range fk.Columns {
		name, ok := columnarFieldName(path)
		if !ok || i >= len(parent) {
			continue
		}
		for _, col := range t.columnarCols {
			if col.Name == name && col.Type == columnbatch.TypeInt64 {
				if v, err := strconv.ParseInt(byteview.String(parent[i]), 10, 64); err == nil {
					return name, v
				}
			}
		}
	}
	return "", 0
}

func (p *fkMutationPlan) scanColumnarFKChildren(
	ctx context.Context, childName string, t *table, snap *durable.Snapshot,
	fk foreignKeyMeta, parent [][]byte, matches func([]byte) (bool, error),
	existsOnly bool, matched *[]fkMatchedRow,
) error {
	needKey := !existsOnly || p.tableEditsLen(childName) > 0 || p.txPendingCount(childName) > 0
	if snap.Len() == 0 {
		return nil
	}
	name, want := columnarFKProbe(t, fk, parent)
	var maxKeyBytes int
	if t.collection != nil {
		maxKeyBytes = t.collection.MaxKeyBytes()
	} else {
		maxKeyBytes = durableOptions(t).MaxKeyBytes
	}
	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	buf := columnarJournalBuffers.Get().(*[512]byte)
	defer columnarJournalBuffers.Put(buf)
	doc := buf[:0]
	return snap.ScanColumnarInto(nil, batch, func(b *columnbatch.Batch) error {
		idx := -1
		if name != "" {
			for i := range b.Cols {
				if b.Cols[i].Name == name && b.Cols[i].Type == columnbatch.TypeInt64 {
					idx = i
					break
				}
			}
		}
		for row := range b.Rows {
			if row%64 == 0 {
				if err := contextCheckpoint(ctx); err != nil {
					return err
				}
			}
			if idx >= 0 {
				col := &b.Cols[idx]
				if col.IsNull(row) || col.I64[row] != want {
					continue
				}
			}
			doc = appendColumnarBatchRowJSON(doc[:0], b, row)
			ok, err := matches(doc)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
			if !needKey {
				return errFKMatch
			}
			key, err := tableDocumentKey(t, doc, maxKeyBytes)
			if err != nil {
				return err
			}
			if p.isKeyShadowed(childName, key) {
				continue
			}
			if existsOnly {
				return errFKMatch
			}
			*matched = p.appendMatchRow(*matched, byteview.Bytes(key), bytes.Clone(doc))
		}
		return nil
	})
}
