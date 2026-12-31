package tableaccess

import (
	"bytes"
	"context"
	"errors"
	"hash/maphash"
	"math/bits"
	"slices"
)

// ErrKeyExists reports an inserted row, or a row moved to a new key, whose
// primary key another row holds.
var ErrKeyExists = errors.New("tableaccess: primary key exists")

// ChangeKind says what a change does to its row.
type ChangeKind uint8

const (
	Insert ChangeKind = iota
	Update
	Delete
)

// Changes is one batch of row changes to one table, in the order the
// statement made them. Every write statement hands its rows to a Writer this
// way, a bounded batch at a time.
//
// The batch lends its rows: keys and documents belong to the caller and stay
// valid until Reset. Whoever takes a batch copies what it keeps, and reads
// rows only through these methods, so a columnar batch can stand in later.
// New rows are always whole documents.
type Changes struct {
	kind  ChangeKind   // of every row, while kinds is empty
	kinds []ChangeKind // one per row once two rows differ
	old   changeRows   // empty while every row is an insert
	new   changeRows
	rows  int
}

// Changes only borrows rows. Keep the first key and document inline so
// a point mutation needs no backing arrays. The tail never points into
// first, even when a caller returns a populated Changes by value.
type changeRows struct {
	first changeRow
	tail  []changeRow
	n     int
}

type changeRow struct{ key, doc []byte }

func (r *changeRows) appendBorrowed(key, doc []byte) {
	row := changeRow{key[:len(key):len(key)], doc[:len(doc):len(doc)]}
	if r.n == 0 {
		r.first = row
	} else {
		r.tail = append(r.tail, row)
	}
	r.n++
}

func (r *changeRows) at(i int) *changeRow {
	if i == 0 && r.n != 0 {
		return &r.first
	}
	return &r.tail[i-1]
}

func (r *changeRows) reset() {
	r.first = changeRow{}
	clear(r.tail)
	r.tail = r.tail[:0]
	r.n = 0
}

// Reset empties the batch and keeps its capacity.
func (c *Changes) Reset() {
	c.kinds = c.kinds[:0]
	c.old.reset()
	c.new.reset()
	c.rows = 0
}

// Len reports the number of changes.
func (c *Changes) Len() int { return c.rows }

// Kind returns what change i does.
func (c *Changes) Kind(i int) ChangeKind {
	if len(c.kinds) == 0 {
		return c.kind
	}
	return c.kinds[i]
}

// Old returns the row change i replaces or removes. An insert has none.
func (c *Changes) Old(i int) (key, doc []byte) {
	if c.old.n == 0 {
		return nil, nil
	}
	row := c.old.at(i)
	return row.key, row.doc
}

// New returns the row change i stores. A delete has none.
func (c *Changes) New(i int) (key, doc []byte) {
	row := c.new.at(i)
	return row.key, row.doc
}

// Moves reports whether change i stores a row under another key than before.
func (c *Changes) Moves(i int) bool {
	return c.Kind(i) == Update && !bytes.Equal(c.old.at(i).key, c.new.at(i).key)
}

// Insert adds a new row.
func (c *Changes) Insert(key, doc []byte) {
	c.add(Insert)
	c.new.appendBorrowed(key, doc)
}

// Update adds the replacement of the row at oldKey. A different key moves it.
func (c *Changes) Update(oldKey, old, key, doc []byte) {
	c.add(Update)
	c.old.appendBorrowed(oldKey, old)
	c.new.appendBorrowed(key, doc)
}

// Delete adds the removal of a row.
func (c *Changes) Delete(key, old []byte) {
	c.add(Delete)
	c.old.appendBorrowed(key, old)
	c.new.appendBorrowed(nil, nil)
}

// add records the kind of the next row and keeps old aligned with new.
func (c *Changes) add(kind ChangeKind) {
	switch {
	case c.rows == 0:
		c.kind = kind
	case len(c.kinds) != 0:
		c.kinds = append(c.kinds, kind)
	case kind != c.kind:
		c.kinds = slices.Grow(c.kinds, c.rows+1)
		for range c.rows {
			c.kinds = append(c.kinds, c.kind)
		}
		c.kinds = append(c.kinds, kind)
	}
	if kind != Insert {
		for c.old.n < c.rows {
			c.old.appendBorrowed(nil, nil)
		}
	} else if c.old.n != 0 {
		c.old.appendBorrowed(nil, nil)
	}
	c.rows++
}

// claims reports whether change i needs its new key to be free.
func (c *Changes) claims(i int) bool { return c.Kind(i) == Insert || c.Moves(i) }

// Claims decides, in row order, whether the primary key each change needs is
// free. It reads every such key once, in one batched Get, and follows the
// batch's own inserts, moves and deletes from there. A warmed Claims
// allocates nothing.
type Claims struct {
	keys  [][]byte
	found []bool
	next  int
	rows  RowBatch

	// slots is an open-addressed table of the keys this batch freed or took,
	// half full at most. A slot holds 2*row+side+1: side 0 is the row's old
	// key, now free, and side 1 its new key, now held. Zero is empty. It
	// holds no pointer and copies no key.
	seed  maphash.Seed
	slots []uint32
}

// Read looks up every key the batch needs.
func (k *Claims) Read(ctx context.Context, r Reader, c *Changes) error {
	k.collect(c)
	if len(k.keys) == 0 {
		return nil
	}
	k.rows.Reset()
	err := r.Get(ctx, k.keys, &k.rows, k.found)
	k.rows.Reset()
	return err
}

// KeyReader tells whether keys exist without reading their rows.
type KeyReader interface {
	Exists(ctx context.Context, keys [][]byte, found []bool) error
}

// ReadKeys is Read for a backend that need not read rows to find their keys.
func (k *Claims) ReadKeys(ctx context.Context, r KeyReader, c *Changes) error {
	k.collect(c)
	if len(k.keys) == 0 {
		return nil
	}
	return r.Exists(ctx, k.keys, k.found)
}

func (k *Claims) collect(c *Changes) {
	k.keys, k.next = k.keys[:0], 0
	n := c.Len()
	if n == 0 || (len(c.kinds) == 0 && c.kind == Delete) {
		k.found = k.found[:0]
		return
	}
	if len(c.kinds) == 0 && c.kind == Insert {
		k.keys = slices.Grow(k.keys, n)
		for i := range n {
			k.keys = append(k.keys, c.new.at(i).key)
		}
	} else {
		for i := range n {
			if c.claims(i) {
				k.keys = append(k.keys, c.new.at(i).key)
			}
		}
	}
	k.found = slices.Grow(k.found[:0], len(k.keys))[:len(k.keys)]
	clear(k.found)
	if n > 1 && len(k.keys) != 0 {
		sides := n
		if c.old.n != 0 {
			sides = 2 * n
		}
		k.reset(sides)
	}
}

// Take makes change i and reports whether its key was free. Call it once per
// change, in order.
func (k *Claims) Take(c *Changes, i int) bool {
	if len(k.found) == 0 {
		return true
	}
	kind := c.Kind(i)
	if kind == Update && !c.Moves(i) {
		return true
	}
	if kind != Insert && c.rows > 1 {
		k.mark(c, 2*i)
	}
	if kind == Delete {
		return true
	}
	free := !k.found[k.next]
	k.next++
	if c.rows > 1 {
		if prior := k.mark(c, 2*i+1); prior != untouched {
			free = prior == freed
		}
	}
	return free
}

// Release drops the batch's keys and any scratch larger than maxBytes.
func (k *Claims) Release(maxBytes int) {
	k.rows.Reset()
	clear(k.keys)
	k.keys = k.keys[:0]
	if 24*cap(k.keys)+cap(k.found)+4*cap(k.slots) > maxBytes {
		*k = Claims{}
	}
}

type keyState uint8

const (
	untouched keyState = iota
	freed
	held
)

func (c *Changes) sideKey(side int) []byte {
	if side&1 == 0 {
		return c.old.at(side >> 1).key
	}
	return c.new.at(side >> 1).key
}

// reset empties the table and sizes it for n keys.
func (k *Claims) reset(n int) {
	if k.slots == nil {
		k.seed = maphash.MakeSeed()
	}
	size := 1 << bits.Len(uint(2*n-1))
	if cap(k.slots) < size {
		k.slots = make([]uint32, size)
		return
	}
	k.slots = k.slots[:size]
	clear(k.slots)
}

// mark records what a change did to one of its keys and returns the state an
// earlier change of the batch left the key in.
func (k *Claims) mark(c *Changes, side int) keyState {
	key := c.sideKey(side)
	mask := uint64(len(k.slots) - 1)
	for at := maphash.Bytes(k.seed, key) & mask; ; at = (at + 1) & mask {
		slot := k.slots[at]
		if slot == 0 {
			k.slots[at] = uint32(side + 1)
			return untouched
		}
		prior := int(slot - 1)
		if bytes.Equal(c.sideKey(prior), key) {
			k.slots[at] = uint32(side + 1)
			return freed + keyState(prior&1)
		}
	}
}
