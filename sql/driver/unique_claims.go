package driver

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/maphash"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// uniqueClaims checks a statement's changes against the table's unique
// indexes row by row, as PostgreSQL does: a row gives up its old values and
// then needs its new ones to be free at that moment. One UPDATE that swaps
// two unique values therefore fails.
//
// The changes are read in order into one list of events, a freed or a taken
// value each. Only a value whose first event takes it can collide with a row
// from before the statement, so only those are looked up.
type uniqueClaims struct {
	indexes []compiledUniqueIndex
	base    uniqueBase
	changes []stagedTxMutation
	own     []stagedTxMutation // storage for changes, when the caller has none

	tuples []byte
	events []uniqueEvent
	// lost is the first event known to break an index, or len(events).
	lost   int
	seed   maphash.Seed
	values slotTable // latest event of each value
	keys   slotTable // latest change of each key

	raw       []byte
	tuple     []byte
	stored    []store.IndexInfo
	masks     []store.Mask
	workspace durable.IndexWorkspace
	snapshot  durable.Snapshot // base's, for a check that takes its own
}

// uniqueEvent is one value freed or taken. Its tuple starts with the index's
// number, so one table serves every index.
type uniqueEvent struct {
	start, end int
	change     int32
	first      int32 // the value's first event
	taken      bool
}

// uniqueBase is what the table held before the changes: stored rows and a
// transaction's writes over them.
type uniqueBase struct {
	table       *table
	snapshot    *durable.Snapshot // nil when no stored row is visible
	writes      *txWriteSet       // nil outside a transaction
	metas       []indexMeta       // the table's indexes, for the directory of writes
	maxKeyBytes int
}

// written reports whether the transaction's writes hide the stored row at key.
func (b *uniqueBase) written(key []byte) bool {
	return b.writes != nil && b.writes.has(byteview.String(key))
}

// slotTable is an open-addressed table of numbers, half full at most. Its
// owner compares what they stand for.
type slotTable []uint32

func (t *slotTable) reset(n int) {
	size := 1 << bits.Len(uint(2*n))
	if cap(*t) < size {
		*t = make(slotTable, size)
		return
	}
	*t = (*t)[:size]
	clear(*t)
}

var uniqueClaimsPool = memlife.NewPool[uniqueClaims](func() *uniqueClaims { return &uniqueClaims{seed: maphash.MakeSeed()} }, (*uniqueClaims).resetForPool)

// maxPooledUniqueBytes bounds the scratch a pooled check keeps.
const maxPooledUniqueBytes = 256 << 10

// checkUniqueChanges checks changes in order. It returns the position of the
// first change that needs a value another row holds, and the error, or
// len(changes) and nil. A change with existed unset promises that no stored
// row has its key.
func checkUniqueChanges(ctx context.Context, indexes []compiledUniqueIndex, base uniqueBase, changes []stagedTxMutation) (int, error) {
	if len(indexes) == 0 || len(changes) == 0 {
		return len(changes), nil
	}
	u := uniqueClaimsPool.Get()
	u.indexes, u.base, u.changes = indexes, base, changes
	n, err := u.check(ctx)
	uniqueClaimsPool.Put(u)
	return n, err
}

func (u *uniqueClaims) resetForPool() bool {
	u.workspace.Release()
	u.snapshot = durable.Snapshot{}
	u.indexes, u.base, u.changes = nil, uniqueBase{}, nil
	u.stored = memlife.ResetSlice(u.stored[:cap(u.stored)], 256)
	u.own = memlife.ResetSlice(u.own, maxPooledUniqueBytes/48)
	u.tuple = memlife.ReuseBytes(u.tuple, maxPooledUniqueBytes)
	u.tuples = memlife.ReuseBytes(u.tuples, maxPooledUniqueBytes)
	u.raw = memlife.ReuseBytes(u.raw, maxPooledUniqueBytes)
	return 48*cap(u.own)+cap(u.tuple)+cap(u.tuples)+cap(u.raw)+32*cap(u.events)+4*(cap(u.values)+cap(u.keys))+16*cap(u.masks) <= maxPooledUniqueBytes
}

func (u *uniqueClaims) check(ctx context.Context) (int, error) {
	u.tuples, u.events = u.tuples[:0], u.events[:0]
	u.values.reset(2 * len(u.changes) * len(u.indexes))
	u.keys.reset(len(u.changes))
	if err := u.record(ctx); err != nil {
		return 0, err
	}
	if err := u.lookup(ctx); err != nil {
		return 0, err
	}
	if u.lost == len(u.events) {
		return len(u.changes), nil
	}
	e := &u.events[u.lost]
	return int(e.change), uniqueConstraintError(u.indexes[u.indexOf(e)].name, u.changes[e.change].key)
}

func (u *uniqueClaims) indexOf(e *uniqueEvent) int {
	return int(binary.BigEndian.Uint16(u.tuples[e.start:]))
}

// record lists the events of the changes, up to the first value that a change
// takes while an earlier one holds it.
func (u *uniqueClaims) record(ctx context.Context) error {
	for i := range u.changes {
		if i&1023 == 1023 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		change := &u.changes[i]
		old, found, err := u.oldRow(i)
		if err != nil {
			return err
		}
		for x := range u.indexes {
			start := len(u.tuples)
			frees, takes := false, false
			if found {
				if frees, err = u.append(x, old); err != nil {
					return err
				}
			}
			mid := len(u.tuples)
			if !change.remove {
				if takes, err = u.append(x, change.document); err != nil {
					return err
				}
			}
			if frees && takes && bytes.Equal(u.tuples[start:mid], u.tuples[mid:]) {
				u.tuples = u.tuples[:start]
				continue
			}
			if frees {
				u.event(uniqueEvent{start: start, end: mid, change: int32(i)})
			}
			if takes && !u.event(uniqueEvent{start: mid, end: len(u.tuples), change: int32(i), taken: true}) {
				u.lost = len(u.events) - 1
				return nil
			}
		}
	}
	u.lost = len(u.events)
	return nil
}

// append adds document's tuple under index x, and reports false for one that
// holds a NULL and so collides with nothing.
func (u *uniqueClaims) append(x int, document []byte) (bool, error) {
	start := len(u.tuples)
	tuples, ok, err := appendUniqueTupleKey(binary.BigEndian.AppendUint16(u.tuples, uint16(x)), document, u.indexes[x])
	if err != nil || !ok {
		u.tuples = tuples[:start]
		return false, err
	}
	u.tuples = tuples
	return true, nil
}

// event records e and reports false when it takes a value that an earlier
// change holds.
func (u *uniqueClaims) event(e uniqueEvent) bool {
	at := len(u.events)
	slot := u.value(u.tuples[e.start:e.end])
	free := true
	e.first = int32(at)
	if prior := u.values[slot]; prior != 0 {
		p := &u.events[prior-1]
		e.first = p.first
		free = !e.taken || !p.taken
	}
	u.values[slot] = uint32(at + 1)
	u.events = append(u.events, e)
	return free
}

// value returns the slot of tuple: its latest event's, or an empty one.
func (u *uniqueClaims) value(tuple []byte) uint64 {
	mask := uint64(len(u.values) - 1)
	at := maphash.Bytes(u.seed, tuple) & mask
	for u.values[at] != 0 {
		if e := &u.events[u.values[at]-1]; bytes.Equal(u.tuples[e.start:e.end], tuple) {
			break
		}
		at = (at + 1) & mask
	}
	return at
}

// oldRow returns the row change i replaces: an earlier change's or the
// table's.
func (u *uniqueClaims) oldRow(i int) ([]byte, bool, error) {
	key := u.changes[i].key
	if len(u.changes) > 1 {
		mask := uint64(len(u.keys) - 1)
		at := maphash.String(u.seed, key) & mask
		for u.keys[at] != 0 && u.changes[u.keys[at]-1].key != key {
			at = (at + 1) & mask
		}
		prior := u.keys[at]
		u.keys[at] = uint32(i + 1)
		if prior != 0 {
			p := &u.changes[prior-1]
			return p.document, !p.remove, nil
		}
	}
	if u.base.writes != nil {
		if m, ok := u.base.writes.get(key); ok {
			return m.document(), !m.remove, nil
		}
	}
	if u.base.snapshot == nil || !u.changes[i].existed {
		return nil, false, nil
	}
	var found bool
	var err error
	u.raw, found, err = u.base.table.snapshotAppendRaw(u.base.snapshot, u.raw[:0], byteview.Bytes(key))
	return u.raw, found, err
}

// lookup moves lost to the first event that takes a value some row held
// before the changes.
func (u *uniqueClaims) lookup(ctx context.Context) error {
	if !u.takesUntouched() {
		return nil
	}
	if u.base.writes != nil && u.base.metas != nil && u.base.writes.count() >= uniqueDirectoryRows {
		if err := u.meetWritten(ctx); err != nil {
			return err
		}
	} else if u.base.writes != nil {
		for i := range u.base.writes.count() {
			if _, m := u.base.writes.at(i); !m.remove {
				if err := u.meet(ctx, i, m.document()); err != nil {
					return err
				}
			}
		}
	}
	if u.base.snapshot == nil {
		return nil
	}
	u.stored = u.base.snapshot.AppendIndexes(u.stored[:0])
	for x := range u.indexes {
		if !u.built(x) {
			if err := u.meetStored(ctx, x); err != nil {
				return err
			}
		}
	}
	for i := range u.events[:u.lost] {
		e := &u.events[i]
		if !e.taken || int(e.first) != i {
			continue
		}
		if i&1023 == 1023 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		x := u.indexOf(e)
		if !u.built(x) {
			continue
		}
		held, err := u.storedRowHolds(x, u.changes[e.change].document)
		if err != nil {
			return err
		}
		if held {
			u.lost = i
			return nil
		}
	}
	return nil
}

// uniqueDirectoryRows is how many written rows a transaction has before it
// looks values up in a directory instead of reading every row.
var uniqueDirectoryRows = 64

// meetWritten moves lost to the first event that takes a value the
// transaction's writes hold.
func (u *uniqueClaims) meetWritten(ctx context.Context) error {
	if _, err := u.base.writes.openUnique(ctx, u.base.metas); err != nil {
		return err
	}
	for i := range u.events[:u.lost] {
		e := &u.events[i]
		if !e.taken || int(e.first) != i {
			continue
		}
		held, err := u.base.writes.holds(u.indexOf(e), u.tuples[e.start+2:e.end])
		if err != nil {
			return err
		}
		if held {
			u.lost = i
			return nil
		}
	}
	return nil
}

func (u *uniqueClaims) takesUntouched() bool {
	for i := range u.events[:u.lost] {
		if u.events[i].taken && int(u.events[i].first) == i {
			return true
		}
	}
	return false
}

// meet compares the n-th row from before the changes with the values they
// take.
func (u *uniqueClaims) meet(ctx context.Context, n int, document []byte) error {
	if n&1023 == 1023 {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
	}
	for x := range u.indexes {
		if err := u.meetIndex(x, document); err != nil {
			return err
		}
	}
	return nil
}

func (u *uniqueClaims) meetIndex(x int, document []byte) error {
	tuple, ok, err := appendUniqueTupleKey(binary.BigEndian.AppendUint16(u.tuple[:0], uint16(x)), document, u.indexes[x])
	u.tuple = tuple
	if err != nil || !ok {
		return err
	}
	if latest := u.values[u.value(tuple)]; latest != 0 {
		first := int(u.events[latest-1].first)
		if first < u.lost && u.events[first].taken {
			u.lost = first
		}
	}
	return nil
}

// built reports whether the store keeps index x. One created in this
// transaction is not there yet.
func (u *uniqueClaims) built(x int) bool {
	for i := range u.stored {
		if u.stored[i].Name == u.indexes[x].name {
			return true
		}
	}
	return false
}

// meetStored reads every stored row for an index the store does not keep.
func (u *uniqueClaims) meetStored(ctx context.Context, x int) error {
	n := 0
	return u.base.table.rangeSnapshotRaw(u.base.snapshot, u.base.maxKeyBytes, func(key, doc []byte) error {
		if n++; n&1023 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		if u.base.written(key) {
			return nil
		}
		return u.meetIndex(x, doc)
	})
}

// storedRowHolds reports whether a stored row the transaction has not
// written holds document's value under index x.
func (u *uniqueClaims) storedRowHolds(x int, document []byte) (bool, error) {
	index := u.indexes[x]
	var values [store.MaxIndexColumns]vibejson.Index
	var entries [store.MaxIndexColumns]vibejson.IndexEntry
	probe, present, err := uniqueProbeValues(document, index, &values, &entries)
	if err != nil || !present {
		return false, err
	}
	u.masks, err = u.base.snapshot.AppendIndexMasksInto(u.masks[:0], &u.workspace, index.name, probe...)
	if err != nil {
		return false, fmt.Errorf("vibedb: probe unique index %q: %w", index.name, err)
	}
	matches := 0
	for _, mask := range u.masks {
		matches += bits.OnesCount64(mask.Bits)
	}
	if matches == 0 || u.base.writes == nil || u.base.writes.count() == 0 {
		return matches != 0, nil
	}
	return u.unwrittenRow()
}

// unwrittenRow reports whether masks name a row the transaction has not
// written.
func (u *uniqueClaims) unwrittenRow() (bool, error) {
	err := u.base.snapshot.RangeMasksRaw(u.masks, func(key, _ []byte) error {
		if u.base.written(key) {
			return nil
		}
		return errStopUniqueProbe
	})
	if errors.Is(err, errStopUniqueProbe) {
		return true, nil
	}
	return false, err
}
