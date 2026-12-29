package driver

import (
	"bytes"
	"context"
	"hash/maphash"
	"slices"
)

// uniqueDirectory finds the row that holds a unique value, among the rows of a
// memory table or the rows a file transaction has written. It is built the
// first time a write needs it, and its owner then keeps it current, so
// checking a row costs the same at any table size.
//
// Each index has an open-addressed table of hash and one-based row position.
// Values stay in the rows. It checks nothing itself: two rows may hold one
// value while a statement is being undone.
type uniqueDirectory struct {
	metas   []indexMeta // the unique indexes it was built for
	indexes []compiledUniqueIndex
	tables  []uniqueSlots
	seed    maphash.Seed
	tuple   []byte
	other   []byte
	raw     []byte
	// hashes are those of the document check saw last: for each index the hash
	// and a low bit, or 0 without a value. keep lets the next add use them.
	hashes []uint64
	keep   bool
}

type uniqueSlots struct {
	slots []uint64 // hash in the high half, position+1 in the low half
	count int
}

// openUnique returns the directory for the unique indexes among metas,
// building it when the rows have none that fits.
func (m *memoryRows) openUnique(ctx context.Context, metas []indexMeta) (*uniqueDirectory, error) {
	if m.unique != nil && m.unique.serves(metas) {
		return m.unique, nil
	}
	m.unique = nil
	u, err := newUniqueDirectory(metas, m.count)
	if err != nil {
		return nil, err
	}
	rows := m.count
	if m.columns == nil {
		rows = len(m.order)
	}
	for row := range rows {
		if row&1023 == 1023 {
			if err := contextCheckpoint(ctx); err != nil {
				return nil, err
			}
		}
		if m.columns == nil && m.order[row].page == 0 {
			continue
		}
		if err := u.add(row, u.document(m, row)); err != nil {
			return nil, err
		}
	}
	m.unique = u
	return u, nil
}

// newUniqueDirectory returns an empty directory with room for rows rows.
func newUniqueDirectory(metas []indexMeta, rows int) (*uniqueDirectory, error) {
	indexes, err := compileUniqueIndexes(metas)
	if err != nil {
		return nil, err
	}
	u := &uniqueDirectory{indexes: indexes, tables: make([]uniqueSlots, len(indexes)), hashes: make([]uint64, len(indexes)), seed: maphash.MakeSeed()}
	size := 8
	for size*3/4 < rows+1 {
		size *= 2
	}
	for i := range u.tables {
		u.tables[i].slots = make([]uint64, size)
	}
	for i := range metas {
		if metas[i].Unique {
			u.metas = append(u.metas, indexMeta{Name: metas[i].Name, Paths: slices.Clone(metas[i].Paths)})
		}
	}
	return u, nil
}

func (u *uniqueDirectory) serves(metas []indexMeta) bool {
	n := 0
	for i := range metas {
		if !metas[i].Unique {
			continue
		}
		if n == len(u.metas) || u.metas[n].Name != metas[i].Name || !slices.Equal(u.metas[n].Paths, metas[i].Paths) {
			return false
		}
		n++
	}
	return n == len(u.metas)
}

func (u *uniqueDirectory) clone() *uniqueDirectory {
	if u == nil {
		return nil
	}
	cp := &uniqueDirectory{metas: u.metas, indexes: u.indexes, seed: u.seed, tables: slices.Clone(u.tables), hashes: make([]uint64, len(u.indexes))}
	for i := range cp.tables {
		cp.tables[i].slots = slices.Clone(cp.tables[i].slots)
	}
	return cp
}

func (u *uniqueDirectory) document(m *memoryRows, row int) []byte {
	if m.columns == nil {
		return m.value(m.order[row])
	}
	u.raw = m.columns.appendDocument(u.raw[:0], row, m.first)
	return u.raw
}

func (u *uniqueDirectory) hash(tuple []byte) uint32 { return uint32(maphash.Bytes(u.seed, tuple)) }

// holder returns the position of a row other than self that holds document's
// value under index x, or -1.
func (u *uniqueDirectory) holder(m *memoryRows, x int, document []byte, self int) (int, error) {
	u.hashes[x] = 0
	tuple, ok, err := appendUniqueTupleKey(u.tuple[:0], document, u.indexes[x])
	u.tuple = tuple
	if err != nil || !ok {
		return -1, err
	}
	hash := u.hash(tuple)
	u.hashes[x] = uint64(hash)<<1 | 1
	t := &u.tables[x]
	if t.count == 0 {
		return -1, nil
	}
	mask := uint32(len(t.slots) - 1)
	for at := hash & mask; t.slots[at] != 0; at = (at + 1) & mask {
		row := int(uint32(t.slots[at])) - 1
		if uint32(t.slots[at]>>32) != hash || row == self {
			continue
		}
		if u.other, ok, err = appendUniqueTupleKey(u.other[:0], u.document(m, row), u.indexes[x]); err != nil {
			return -1, err
		}
		if ok && bytes.Equal(u.other, tuple) {
			return row, nil
		}
	}
	return -1, nil
}

// check reports the first index under which a row other than self holds one
// of document's values. key names the row being written.
func (u *uniqueDirectory) check(m *memoryRows, key string, document []byte, self int) error {
	for x := range u.indexes {
		row, err := u.holder(m, x, document, self)
		if err != nil {
			return err
		}
		if row >= 0 {
			return uniqueConstraintError(u.indexes[x].name, key)
		}
	}
	return nil
}

func (u *uniqueDirectory) update(row int, document []byte, remove bool) error {
	if !remove && u.keep {
		u.keep = false
		for x, hash := range u.hashes {
			if hash != 0 {
				u.tables[x].add(uint32(hash>>1), row)
			}
		}
		return nil
	}
	for x := range u.indexes {
		tuple, ok, err := appendUniqueTupleKey(u.tuple[:0], document, u.indexes[x])
		u.tuple = tuple
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		if remove {
			u.tables[x].drop(u.hash(tuple), row)
		} else {
			u.tables[x].add(u.hash(tuple), row)
		}
	}
	return nil
}

// add records document's values at row.
func (u *uniqueDirectory) add(row int, document []byte) error { return u.update(row, document, false) }

// drop forgets document's values at row.
func (u *uniqueDirectory) drop(row int, document []byte) error { return u.update(row, document, true) }

func (t *uniqueSlots) add(hash uint32, row int) {
	if t.count+1 > len(t.slots)*3/4 {
		old := t.slots
		t.slots = make([]uint64, max(8, 2*len(old)))
		for _, slot := range old {
			if slot != 0 {
				t.place(slot)
			}
		}
	}
	t.place(uint64(hash)<<32 | uint64(uint32(row+1)))
	t.count++
}

func (t *uniqueSlots) place(slot uint64) {
	mask := uint32(len(t.slots) - 1)
	at := uint32(slot>>32) & mask
	for t.slots[at] != 0 {
		at = (at + 1) & mask
	}
	t.slots[at] = slot
}

// drop closes the gap it leaves, so no probe meets a tombstone.
func (t *uniqueSlots) drop(hash uint32, row int) {
	if t.count == 0 {
		return
	}
	mask := uint32(len(t.slots) - 1)
	want := uint64(hash)<<32 | uint64(uint32(row+1))
	hole := hash & mask
	for t.slots[hole] != want {
		if t.slots[hole] == 0 {
			return
		}
		hole = (hole + 1) & mask
	}
	for at := (hole + 1) & mask; t.slots[at] != 0; at = (at + 1) & mask {
		home := uint32(t.slots[at]>>32) & mask
		if (hole-home)&mask < (at-home)&mask {
			t.slots[hole] = t.slots[at]
			hole = at
		}
	}
	t.slots[hole] = 0
	t.count--
}

// moveUnique replaces old by document at row in the directory. A nil side is
// absent. A row the directory cannot read drops it, and the next write that
// needs it reports why.
func (m *memoryRows) moveUnique(row int, old, document []byte) {
	if m.unique == nil {
		return
	}
	var err error
	if old != nil {
		err = m.unique.drop(row, old)
	}
	if err == nil && document != nil {
		err = m.unique.add(row, document)
	}
	if err != nil {
		m.unique = nil
	}
}
