package driver

import (
	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

// scanColumnar consumes one leaf at a time. Clean, fully owned scans skip
// primary key decoding. On a dirty or shared leaf, consult physical keys
// before reconstructing documents so invisible rows never enter a page.
func (q *localCursorPages) scanColumnar() error {
	d := q.disk
	partial := d.readCut != nil && !d.readCut.FullOwnership()
	if !d.truncated && d.snapshot.Len() > 0 {
		batch := columnbatch.GetBatch()
		defer columnbatch.PutBatch(batch)
		var keys *durable.ColumnarKeys
		if partial || d.writes.count() > 0 {
			if q.columnar == nil {
				q.columnar = new(durable.ColumnarKeys)
			}
			keys = q.columnar
			defer keys.Reset()
		}
		err := d.snapshot.ScanColumnarKeysInto(nil, batch, keys, func(b *columnbatch.Batch) error {
			if err := q.ctx.Err(); err != nil {
				return err
			}
			for row := range b.Rows {
				if keys != nil {
					key := keys.Keys[row]
					if partial && !d.Keep(key) {
						continue
					}
					if value, present, shadowed := d.Lookup(key); shadowed {
						if present {
							if err := q.add(value); err != nil {
								return err
							}
						}
						continue
					}
				}
				q.doc = appendColumnarBatchRowJSON(q.doc[:0], b, row)
				if err := q.add(q.doc); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return q.scanInserts(d, partial)
}
