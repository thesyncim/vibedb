package driver

import (
	"context"
	"hash/maphash"

	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Holders implements tableaccess.Prober using the table's unique directory,
// so looking up a unique value costs the same at any table size.
func (a *memoryAccess) Holders(ctx context.Context, index string, keys, docs [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	rows := &a.table.rows
	if index == "" {
		if dst == nil {
			for i, key := range keys {
				if i&255 == 0 {
					if err := contextCheckpoint(ctx); err != nil {
						return err
					}
				}
				found[i] = rows.contains(byteview.String(key))
			}
			return nil
		}
		for i, key := range keys {
			if i&255 == 0 {
				if err := contextCheckpoint(ctx); err != nil {
					return err
				}
			}
			_, doc := rows.readKey(byteview.String(key), &a.doc)
			if found[i] = doc != nil; found[i] {
				dst.Append(key, doc)
			}
		}
		return nil
	}
	u, err := rows.openUnique(ctx, a.table.meta.Indexes)
	if err != nil {
		return err
	}
	for i, key := range keys {
		if i&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		if index == tableaccess.AnyIndex {
			found[i] = rows.contains(byteview.String(key))
		}
		for x := 0; x < len(u.indexes) && !found[i]; x++ {
			if index != tableaccess.AnyIndex && index != u.indexes[x].name {
				continue
			}
			row, err := u.holder(rows, x, docs[i], -1)
			if err != nil {
				return err
			}
			if found[i] = row >= 0; found[i] && dst != nil {
				var holderKey []byte
				if rows.columns == nil {
					holderKey = byteview.Bytes(rows.key(rows.order[row]))
				} else {
					var keyScratch [maxPageKeyBytes]byte
					holderKey = rows.columns.orderedKey(keyScratch[:0], row, rows.first)
				}
				dst.Append(holderKey, u.document(rows, row))
			}
		}
	}
	return nil
}

// Tuples implements tableaccess.Prober.
func (a *memoryAccess) Tuples(dst []uint64, index string, key, doc []byte) ([]uint64, error) {
	any := index == tableaccess.AnyIndex
	if any || index == "" {
		dst = append(dst, maphash.Bytes(probeSeed, key)|1)
	}
	if index == "" {
		return dst, nil
	}
	u, err := a.table.rows.openUnique(context.Background(), a.table.meta.Indexes)
	if err != nil {
		return dst, err
	}
	for i := range u.indexes {
		if !any && index != u.indexes[i].name {
			continue
		}
		tuple, ok, err := appendUniqueTupleKey(u.tuple[:0], doc, u.indexes[i])
		if u.tuple = tuple; err != nil {
			return dst, err
		}
		if !ok {
			dst = append(dst, 0)
			continue
		}
		dst = append(dst, maphash.Bytes(probeSeed, tuple)|1)
	}
	return dst, nil
}
