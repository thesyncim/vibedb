package gateway

import (
	"bytes"
	"context"
	"fmt"
	"hash/maphash"
	"slices"

	"github.com/thesyncim/vibedb/internal/tableaccess"
)

// absentKeys are keys Holders found nothing under, in the order of the rows
// that will be stored under them. Whoever claims a key takes it from here
// instead of reading it again. Keys are taken in order; any other key means
// the statement does something else, and drops them all.
type absentKeys struct {
	arena []byte
	ends  []int
	next  int
}

func (a *absentKeys) reset() { a.arena, a.ends, a.next = a.arena[:0], a.ends[:0], 0 }

func (a *absentKeys) add(key []byte) {
	a.arena = append(a.arena, key...)
	a.ends = append(a.ends, len(a.arena))
}

func (a *absentKeys) take(key []byte) bool {
	if a.next == len(a.ends) {
		return false
	}
	start := 0
	if a.next > 0 {
		start = a.ends[a.next-1]
	}
	if !bytes.Equal(a.arena[start:a.ends[a.next]], key) {
		a.reset()
		return false
	}
	a.next++
	return true
}

// indexEntry says what one key of a Holders read stands for.
type indexEntry struct {
	row   int
	index int // position in t.indexes, -1 for the primary key
	key   int // where the key starts in t.rowArena, past its prefix
}

// forget drops what Holders found absent.
func (t *clusterTable) forget() {
	t.absent.reset()
	for i := range t.absentEntries {
		t.absentEntries[i].reset()
	}
}

func (x *clusterTxn) forget() {
	for _, t := range x.tables {
		t.forget()
	}
}

func (t *clusterTable) releaseProbe(maxBytes int) {
	kept := cap(t.absent.arena) + 8*cap(t.absent.ends) + 24*cap(t.entries) + 8*cap(t.claimed)
	for i := range t.absentEntries {
		kept += cap(t.absentEntries[i].arena) + 8*cap(t.absentEntries[i].ends)
	}
	if kept > maxBytes {
		t.absent, t.absentEntries, t.entries, t.claimed = absentKeys{}, nil, nil, nil
		return
	}
	t.forget()
}

// Holders looks the rows' keys up in one parallel round trip. A unique index
// takes a second one, for the rows its entries lead to.
func (t *clusterTable) Holders(ctx context.Context, index string, keys, docs [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	t.forget()
	t.beginRead()
	t.entries = t.entries[:0]
	any := index == tableaccess.AnyIndex
	if any && dst != nil {
		return tableaccess.ErrUnsupported
	}
	known := any || index == ""
	for row, key := range keys {
		if any || index == "" {
			group, err := t.route(key)
			if err != nil {
				return err
			}
			t.wantEntry(row, -1, group, t.prefix, key)
		}
		for i := range t.indexes {
			program := &t.indexes[i]
			if program.metadata.Flags&IndexUnique == 0 || !any && program.metadata.Name != index {
				continue
			}
			known = true
			route, ok, err := routeGlobalIndexEntry(*program, docs[row], &t.indexScratch)
			if err != nil {
				return err
			}
			if ok {
				t.wantEntry(row, i, DistributedShardGroupID(program.indexSpec.Name, route.IndexTarget.Shard),
					t.entryPrefix(program.metadata.Name), route.EntryKey)
			}
		}
	}
	if !known {
		return fmt.Errorf("gateway: table %q has no unique index %q", t.name, index)
	}
	if err := t.read(ctx); err != nil {
		return err
	}
	var bases [][]byte // the rows found index entries lead to
	for i, e := range t.entries {
		value, held := t.row(i)
		if !held {
			continue
		}
		found[e.row] = true
		switch {
		case dst == nil:
		case e.index < 0:
			dst.Append(keys[e.row], value)
		default:
			base, _, err := decodeGlobalIndexLocatorPrimaryKeys(t.indexes[e.index], value)
			if err != nil {
				return err
			}
			bases = append(bases, base)
		}
	}
	if len(t.absentEntries) < len(t.indexes) {
		t.absentEntries = append(t.absentEntries, make([]absentKeys, len(t.indexes)-len(t.absentEntries))...)
	}
	for i, e := range t.entries {
		if found[e.row] {
			continue
		}
		key := t.rowArena[e.key:t.rowEnds[i]]
		if e.index < 0 {
			t.absent.add(key)
		} else {
			t.absentEntries[e.index].add(key)
		}
	}
	// put takes the last read for its own keys, which only a Get reads.
	t.nextPut = len(t.rowEnds)
	if len(bases) == 0 {
		return nil
	}
	t.beginRead()
	for _, base := range bases {
		group, err := t.route(base)
		if err != nil {
			return err
		}
		t.want(group, t.prefix, base, false)
	}
	if err := t.read(ctx); err != nil {
		return err
	}
	t.nextPut = len(t.rowEnds)
	next := 0
	for row := range found {
		if !found[row] {
			continue
		}
		doc, ok := t.row(next)
		if !ok {
			return fmt.Errorf("%w: entry in %q leads to no row of %q", ErrGlobalIndexDocument, index, t.name)
		}
		dst.Append(bases[next], doc)
		next++
	}
	return nil
}

// readNewEntries looks up the unique index entries that the inserts among the
// changes will claim, except in indexes Holders just asked. An entry it finds
// taken is read again when its row claims it, since an earlier row may have
// freed it by then.
func (t *clusterTable) readNewEntries(ctx context.Context, c *tableaccess.Changes) error {
	unique := false
	for i := range t.indexes {
		unique = unique || t.indexes[i].metadata.Flags&IndexUnique != 0 && !t.knownEntries(i)
	}
	if !unique {
		return nil
	}
	if len(t.absentEntries) < len(t.indexes) {
		t.absentEntries = append(t.absentEntries, make([]absentKeys, len(t.indexes)-len(t.absentEntries))...)
	}
	t.beginRead()
	t.entries, t.claimed = t.entries[:0], t.claimed[:0]
	for row := range c.Len() {
		if c.Kind(row) == tableaccess.Delete {
			continue
		}
		_, doc := c.New(row)
		for i := range t.indexes {
			program := &t.indexes[i]
			if program.metadata.Flags&IndexUnique == 0 || t.knownEntries(i) {
				continue
			}
			route, ok, err := routeGlobalIndexEntry(*program, doc, &t.indexScratch)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
			t.claimed = append(t.claimed, tupleHash(i, route.EntryKey))
			if c.Kind(row) == tableaccess.Insert {
				t.wantEntry(row, i, DistributedShardGroupID(program.indexSpec.Name, route.IndexTarget.Shard),
					t.entryPrefix(program.metadata.Name), route.EntryKey)
			}
		}
	}
	// The second of two rows with one value must see the entry of the first.
	slices.Sort(t.claimed)
	for i := 1; i < len(t.claimed); i++ {
		if t.claimed[i] == t.claimed[i-1] {
			return nil
		}
	}
	if err := t.read(ctx); err != nil {
		return err
	}
	for i := range t.indexes {
		if !t.knownEntries(i) {
			t.absentEntries[i].reset()
		}
	}
	for i, e := range t.entries {
		if _, taken := t.row(i); !taken {
			t.absentEntries[e.index].add(t.rowArena[e.key:t.rowEnds[i]])
		}
	}
	t.nextPut = len(t.rowEnds)
	return nil
}

// knownEntries reports whether entries of index i wait to be claimed.
func (t *clusterTable) knownEntries(i int) bool {
	return i < len(t.absentEntries) && t.absentEntries[i].next < len(t.absentEntries[i].ends)
}

func (t *clusterTable) wantEntry(row, index int, group uint64, prefix, key []byte) {
	t.entries = append(t.entries, indexEntry{row: row, index: index, key: len(t.rowArena) + len(prefix)})
	t.want(group, prefix, key, false)
}

// entryPrefix builds what precedes an entry key of the named index, as
// EncodeDistributedGlobalIndexKey does, in a reused buffer.
func (t *clusterTable) entryPrefix(index string) []byte {
	b := append(append(t.routeKey[:0], distributedGlobalIndexKeyPrefix...), t.name...)
	t.routeKey = append(append(append(b, 0), index...), 0)
	return t.routeKey
}

var tupleSeed = maphash.MakeSeed()

// tupleHash keeps equal values in different indexes apart.
func tupleHash(index int, key []byte) uint64 {
	return (maphash.Bytes(tupleSeed, key) ^ uint64(index+1)*0x9e3779b97f4a7c15) | 1
}

func (t *clusterTable) Tuples(dst []uint64, index string, key, doc []byte) ([]uint64, error) {
	any := index == tableaccess.AnyIndex
	if any || index == "" {
		dst = append(dst, tupleHash(-1, key))
	}
	if index == "" {
		return dst, nil
	}
	for i := range t.indexes {
		program := &t.indexes[i]
		if program.metadata.Flags&IndexUnique == 0 || !any && program.metadata.Name != index {
			continue
		}
		route, ok, err := routeGlobalIndexEntry(*program, doc, &t.indexScratch)
		if err != nil {
			return dst, err
		}
		var h uint64
		if ok {
			h = tupleHash(i, route.EntryKey)
		}
		dst = append(dst, h)
	}
	return dst, nil
}

// Touched asks the transaction's own write set.
func (t *clusterTable) Touched(ctx context.Context, since tableaccess.Mark, keys [][]byte, touched []bool) error {
	name := markName(since.At)
	for i, key := range keys {
		group, err := t.route(key)
		if err != nil {
			return err
		}
		if touched[i], err = t.txn.WroteSince(ctx, name, group, t.rowKey(key)); err != nil {
			return wrapDistributedTxError(err)
		}
	}
	return nil
}
