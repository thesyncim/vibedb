package driver

import (
	"context"
	"fmt"
)

// memoryUniqueProbe indexes the unique keys of one INSERT's staged rows,
// each as unique tuple -> primary key. The statement indexes the table
// once, on its first row, and then keeps the maps current as it inserts and
// updates, so each row checks its keys in constant time.
type memoryUniqueProbe struct {
	indexes []compiledUniqueIndex
	keys    []map[string]string
	tuple   []byte
	tuples  [][]byte
	has     []bool
}

// open indexes rows under every unique index of tbl. It does nothing when the
// probe is already open.
func (p *memoryUniqueProbe) open(ctx context.Context, tbl *tempTable) error {
	if p.keys != nil {
		return nil
	}
	indexes, err := compileUniqueIndexes(tbl.meta.Indexes)
	if err != nil {
		return err
	}
	p.indexes = indexes
	p.keys = make([]map[string]string, len(indexes))
	p.tuples = make([][]byte, len(indexes))
	p.has = make([]bool, len(indexes))
	for i := range indexes {
		p.keys[i] = make(map[string]string, tbl.rows.count)
	}
	n := 0
	for key, doc := range tbl.rows.all {
		if n++; n&1023 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		for i := range indexes {
			var ok bool
			p.tuple, ok, err = appendUniqueTupleKey(p.tuple[:0], doc, indexes[i])
			if err != nil {
				return err
			}
			if ok {
				p.keys[i][string(p.tuple)] = key
			}
		}
	}
	return nil
}

// lookup returns the primary key of the row whose tuple under the index named
// name equals doc's. A tuple with a NULL never matches.
func (p *memoryUniqueProbe) lookup(name string, doc []byte) (string, bool, error) {
	for i := range p.indexes {
		if p.indexes[i].name != name {
			continue
		}
		var ok bool
		var err error
		p.tuple, ok, err = appendUniqueTupleKey(p.tuple[:0], doc, p.indexes[i])
		if err != nil || !ok {
			return "", false, err
		}
		key, found := p.keys[i][string(p.tuple)]
		return key, found, nil
	}
	return "", false, nil
}

// add records doc, stored under key, after checking every index. old is the
// row doc replaces, or nil for a new row. On a violation nothing changes.
func (p *memoryUniqueProbe) add(table, key string, doc, old []byte) error {
	for i := range p.indexes {
		var err error
		p.tuples[i], p.has[i], err = appendUniqueTupleKey(p.tuples[i][:0], doc, p.indexes[i])
		if err != nil {
			return err
		}
		if !p.has[i] {
			continue
		}
		if holder, taken := p.keys[i][string(p.tuples[i])]; taken && holder != key {
			return fmt.Errorf("%w: index %q on table %q", ErrUniqueConstraint, p.indexes[i].name, table)
		}
	}
	for i := range p.indexes {
		if old != nil {
			var ok bool
			var err error
			p.tuple, ok, err = appendUniqueTupleKey(p.tuple[:0], old, p.indexes[i])
			if err != nil {
				return err
			}
			if ok && p.keys[i][string(p.tuple)] == key {
				delete(p.keys[i], string(p.tuple))
			}
		}
		if p.has[i] {
			p.keys[i][string(p.tuples[i])] = key
		}
	}
	return nil
}
