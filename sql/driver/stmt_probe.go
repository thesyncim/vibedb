package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/maphash"

	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// uniqueProbe finds the rows that hold given values of a table's unique
// indexes. Its table keeps it between statements.
type uniqueProbe struct {
	indexes []compiledUniqueIndex

	tuples []byte
	rows   []probedRow
	slots  slotTable // the first row with each value; rows chains the others
	raw    []byte    // keys and documents of the holders
	tuple  []byte

	masks     []store.Mask
	workspace durable.IndexWorkspace
	stored    []store.IndexInfo
	vrtBuf    []byte
}

// probedRow is one proposed row: its value, and the row that holds it.
type probedRow struct {
	start, end       int   // its tuple; empty when it holds a NULL
	key, doc, holder int   // the holder's bytes in raw: raw[key:doc], raw[doc:holder]
	next             int32 // the next row with the same value, plus one
	held             bool
}

var probeSeed = maphash.MakeSeed()

// open readies the probe for one statement on a table with these indexes.
func (p *uniqueProbe) open(indexes []indexMeta) (err error) {
	p.indexes, err = compileUniqueIndexes(indexes)
	return err
}

func (p *uniqueProbe) close() {
	p.workspace.Release()
	clear(p.stored)
	if p.indexes = nil; cap(p.tuples)+cap(p.raw)+cap(p.vrtBuf)+64*cap(p.rows)+4*cap(p.slots) > maxRetainedAccessBytes {
		*p = uniqueProbe{}
	}
}

func (p *uniqueProbe) index(name string) (int, error) {
	for i := range p.indexes {
		if p.indexes[i].name == name {
			return i, nil
		}
	}
	return 0, fmt.Errorf("vibedb: internal: no unique index %q", name)
}

// hashes implements Prober.Tuples.
func (p *uniqueProbe) hashes(dst []uint64, index string, key, doc []byte) ([]uint64, error) {
	if index == "" || index == tableaccess.AnyIndex {
		dst = append(dst, maphash.Bytes(probeSeed, key)|1)
	}
	for i := range p.indexes {
		if index != p.indexes[i].name && index != tableaccess.AnyIndex {
			continue
		}
		tuple, ok, err := appendUniqueTupleKey(p.tuple[:0], doc, p.indexes[i])
		if p.tuple = tuple; err != nil {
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

// find looks in base for the holders of docs' values in index x. A document
// that skip marks is not looked up. keep says to copy the holders.
func (p *uniqueProbe) find(ctx context.Context, base *uniqueBase, x int, docs [][]byte, skip []bool, keep bool) error {
	index := p.indexes[x]
	p.tuples, p.rows, p.raw = p.tuples[:0], p.rows[:0], p.raw[:0]
	written := base.writes != nil && base.writes.count() != 0
	stored := base.snapshot != nil
	built := false
	if stored {
		p.stored = base.snapshot.AppendIndexes(p.stored[:0])
		for i := range p.stored {
			built = built || p.stored[i].Name == index.name
		}
	}
	chained := written || stored && !built
	if chained {
		p.slots.reset(len(docs))
	}
	wanted := false
	for i, doc := range docs {
		start := len(p.tuples)
		row := probedRow{start: start, end: start}
		if skip == nil || !skip[i] {
			tuples, ok, err := appendUniqueTupleKey(p.tuples, doc, index)
			if err != nil {
				return err
			}
			if ok {
				p.tuples = tuples
				row.end = len(tuples)
				wanted = true
			}
		}
		if chained && row.end != row.start {
			at := p.slot(p.tuples[row.start:row.end])
			row.next = int32(p.slots[at])
			p.slots[at] = uint32(i + 1)
		}
		p.rows = append(p.rows, row)
	}
	if !wanted {
		return nil
	}
	if written {
		for i := range base.writes.count() {
			if i&1023 == 1023 {
				if err := contextCheckpoint(ctx); err != nil {
					return err
				}
			}
			key, m := base.writes.at(i)
			if m.remove {
				continue
			}
			if err := p.meet(index, byteview.Bytes(key), m.document(), keep); err != nil {
				return err
			}
		}
	}
	if !stored {
		return nil
	}
	if !built {
		n := 0
		return rangeTableSnapshotRaw(base.table, base.snapshot, base.maxKeyBytes, func(key, doc []byte) error {
			if n++; n&1023 == 0 {
				if err := contextCheckpoint(ctx); err != nil {
					return err
				}
			}
			if base.written(key) {
				return nil
			}
			return p.meet(index, key, doc, keep)
		})
	}
	for i := range p.rows {
		if row := &p.rows[i]; row.end != row.start && !row.held {
			if err := p.findStored(base, index, i, docs[i], keep); err != nil {
				return err
			}
		}
	}
	return nil
}

// slot returns where the rows with this value are listed.
func (p *uniqueProbe) slot(tuple []byte) uint64 {
	mask := uint64(len(p.slots) - 1)
	at := maphash.Bytes(probeSeed, tuple) & mask
	for p.slots[at] != 0 {
		if row := &p.rows[p.slots[at]-1]; bytes.Equal(p.tuples[row.start:row.end], tuple) {
			break
		}
		at = (at + 1) & mask
	}
	return at
}

// meet marks the proposed rows whose value this row holds.
func (p *uniqueProbe) meet(index compiledUniqueIndex, key, doc []byte, keep bool) error {
	tuple, ok, err := appendUniqueTupleKey(p.tuple[:0], doc, index)
	if p.tuple = tuple; err != nil || !ok {
		return err
	}
	for next := int32(p.slots[p.slot(tuple)]); next != 0; next = p.rows[next-1].next {
		p.hold(int(next-1), key, doc, keep)
	}
	return nil
}

func (p *uniqueProbe) hold(i int, key, doc []byte, keep bool) {
	row := &p.rows[i]
	row.held = true
	if keep {
		row.key = len(p.raw)
		p.raw = append(p.raw, key...)
		row.doc = len(p.raw)
		p.raw = append(p.raw, doc...)
		row.holder = len(p.raw)
	}
}

// findStored looks up row i's value in the store's own index.
func (p *uniqueProbe) findStored(base *uniqueBase, index compiledUniqueIndex, i int, doc []byte, keep bool) error {
	var values [store.MaxIndexColumns]vibejson.Index
	var entries [store.MaxIndexColumns]vibejson.IndexEntry
	probe, present, err := uniqueProbeValues(doc, index, &values, &entries)
	if err != nil || !present {
		return err
	}
	p.masks, err = base.snapshot.AppendIndexMasksInto(p.masks[:0], &p.workspace, index.name, probe...)
	if err != nil {
		return fmt.Errorf("vibedb: probe unique index %q: %w", index.name, err)
	}
	any := false
	for _, mask := range p.masks {
		any = any || mask.Bits != 0
	}
	if !any {
		return nil
	}
	vrt := base.snapshot.TypedTupleSchema()
	err = base.snapshot.RangeMasksRaw(p.masks, func(key, doc []byte) error {
		if base.written(key) {
			return nil
		}
		if vrt != nil && durable.IsTypedTuple(doc) {
			var derr error
			p.vrtBuf, derr = durable.AppendVRT1AsCanonicalJSON(p.vrtBuf[:0], vrt, doc)
			if derr != nil {
				return derr
			}
			doc = p.vrtBuf
		}
		p.hold(i, key, doc, keep)
		return errStopUniqueProbe
	})
	if errors.Is(err, errStopUniqueProbe) {
		return nil
	}
	return err
}

// holder returns the row that holds proposed row i's value.
func (p *uniqueProbe) holder(i int) (key, doc []byte, ok bool) {
	row := &p.rows[i]
	return p.raw[row.key:row.doc], p.raw[row.doc:row.holder], row.held
}

func (w *txTableAccess) Tuples(dst []uint64, index string, key, doc []byte) ([]uint64, error) {
	return w.probe.hashes(dst, index, key, doc)
}

// Holders implements tableaccess.Prober. The statement opens and closes the
// probe.
func (w *txTableAccess) Holders(ctx context.Context, index string, keys, docs [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	state := w.state
	base := uniqueBase{table: state.incarnation, writes: &state.writes, maxKeyBytes: state.limits.MaxKeyBytes}
	if !state.truncated {
		base.snapshot = state.snapshot
	}
	if err := w.probe.holders(ctx, &base, w, index, keys, docs, dst, found); err != nil {
		return err
	}
	if dst != nil && index != "" {
		for i := range dst.Len() {
			w.t.trackSerializablePointRead(state, byteview.String(dst.Key(i)))
		}
	}
	return nil
}

// keyedRows reads rows by key.
type keyedRows interface {
	Get(ctx context.Context, keys [][]byte, dst *tableaccess.RowBatch, found []bool) error
	Exists(ctx context.Context, keys [][]byte, found []bool) error
}

// holders implements Prober.Holders over base, whose rows rows reads by key.
func (p *uniqueProbe) holders(ctx context.Context, base *uniqueBase, rows keyedRows, index string, keys, docs [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	if index == "" {
		if dst == nil {
			return rows.Exists(ctx, keys, found)
		}
		return rows.Get(ctx, keys, dst, found)
	}
	if index == tableaccess.AnyIndex {
		if err := rows.Exists(ctx, keys, found); err != nil {
			return err
		}
		for x := range p.indexes {
			if err := p.find(ctx, base, x, docs, found, false); err != nil {
				return err
			}
			for i := range found {
				found[i] = found[i] || p.rows[i].held
			}
		}
		return nil
	}
	x, err := p.index(index)
	if err != nil {
		return err
	}
	if err := p.find(ctx, base, x, docs, nil, dst != nil); err != nil {
		return err
	}
	for i := range found {
		key, doc, ok := p.holder(i)
		if found[i] = ok; ok && dst != nil {
			dst.Append(key, doc)
		}
	}
	return nil
}
