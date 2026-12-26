package stmt

import (
	"context"
	"errors"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/tableaccess"
)

// ErrRowChangedTwice reports an ON CONFLICT DO UPDATE that meets a row its
// own statement inserted or updated.
var ErrRowChangedTwice = errors.New("stmt: ON CONFLICT DO UPDATE command cannot affect row a second time")

// ConflictAction is DO UPDATE's SET and WHERE, with the table's rules for an
// updated row.
type ConflictAction interface {
	// Update appends to dst the key and then the document that replace old,
	// and reports the key's length, or 0 without a key when the row keeps the
	// one it has. excluded is the row that was proposed.
	// ok is false when WHERE leaves old as it is.
	Update(ctx context.Context, dst, old, excluded []byte) (row []byte, key int, ok bool, err error)
}

// Upsert is the source of INSERT ... ON CONFLICT. It takes the proposed rows
// of another source and turns each into an insert, an update of the row it
// conflicts with, or nothing.
//
// Rows are decided one after another, as in PostgreSQL: each sees what the
// rows before it did. The conflicting rows of a batch are still looked up
// together. Only a row that shares its unique value with a row this batch
// wrote or replaced is looked up again, once those are written; its answer
// then comes from the transaction's own writes.
//
// It keeps its scratch between runs, so a warmed run allocates nothing.
type Upsert struct {
	Rows  Source // proposes rows, as inserts
	Rules Rules  // completes and checks a proposed row; may be nil

	Table  tableaccess.Prober
	Writer tableaccess.Writer
	// Arbiter names the unique index that decides a conflict, "" for the
	// primary key. AnyIndex is DO NOTHING without a target.
	Arbiter string
	// Action is nil for DO NOTHING.
	Action ConflictAction
	// Keeps says that no update by Action changes the arbiter's values. An
	// update that returns no key keeps the primary key's anyway.
	Keeps bool

	since tableaccess.Mark

	// The running statement.
	ctx     context.Context
	to      *tableaccess.Changes
	emit    func() error
	propose func() error // u.take, bound once
	wrote   bool         // u.emit has run in this statement

	in, ready tableaccess.Changes
	keys      [][]byte // the batch's rows
	docs      [][]byte
	oneKey    [1][]byte // avoids clearing keys/docs on single-row batches
	oneDoc    [1][]byte
	batch     lookup // every row of the batch
	again     lookup // one row, after earlier rows were written
	arena     []byte // updated rows
	tuples    []uint64
	changed   hashSet // unique values the batch wrote or replaced
}

// lookup is the answer for some proposed rows: the row each conflicts with.
type lookup struct {
	found   []bool
	holders tableaccess.RowBatch // the found ones, in order
	keys    [][]byte
	touched []bool // this statement wrote holder i
	checked bool   // touched was populated after the last write
}

func (l *lookup) reset() {
	l.holders.Reset()
	clear(l.keys)
}

func (l *lookup) bytes() int { return l.holders.Cap() + 24*cap(l.keys) + cap(l.found) + cap(l.touched) }

// Since takes the statement's mark.
func (u *Upsert) Since(mark tableaccess.Mark) { u.since = mark }

// Each decides every proposed row.
func (u *Upsert) Each(ctx context.Context, c *tableaccess.Changes, emit func() error) error {
	if u.propose == nil {
		u.propose = u.take
	}
	u.ctx, u.to, u.emit, u.wrote = ctx, c, emit, false
	err := u.Rows.Each(ctx, &u.in, u.propose)
	if err == nil && u.in.Len() != 0 {
		err = u.take()
	}
	u.ctx, u.to, u.emit, u.wrote = nil, nil, nil, false
	u.in.Reset()
	if u.Rules != nil {
		u.ready.Reset()
	}
	u.batch.reset()
	u.again.reset()
	clear(u.keys)
	clear(u.docs)
	u.oneKey[0], u.oneDoc[0] = nil, nil
	return err
}

// take decides the rows waiting in u.in and empties it.
func (u *Upsert) take() error {
	if u.Rules == nil {
		if err := u.decide(&u.in); err != nil {
			return err
		}
	} else {
		for from := 0; from < u.in.Len(); {
			u.ready.Reset()
			n, refused := u.Rules.Apply(u.ctx, &u.in, from, &u.ready)
			if err := u.decide(&u.ready); err != nil {
				return err
			}
			if refused != nil {
				return refused
			}
			from += n
		}
	}
	u.in.Reset()
	return nil
}

// decide turns proposed rows into changes and has them written.
func (u *Upsert) decide(rows *tableaccess.Changes) error {
	n := rows.Len()
	if n == 0 {
		return nil
	}
	var keys, docs [][]byte
	if n == 1 {
		u.oneKey[0], u.oneDoc[0] = rows.New(0)
		keys, docs = u.oneKey[:], u.oneDoc[:]
	} else {
		u.keys = slices.Grow(u.keys[:0], n)[:n]
		u.docs = slices.Grow(u.docs[:0], n)[:n]
		for i := range n {
			u.keys[i], u.docs[i] = rows.New(i)
		}
		keys, docs = u.keys, u.docs
	}
	if err := u.look(&u.batch, keys, docs); err != nil {
		return err
	}
	u.arena = u.arena[:0]
	u.changed.reset()
	holder := 0
	for i := range n {
		at := holder
		if u.batch.found[i] {
			holder++
		}
		if err := u.row(rows, i, at); err != nil {
			// The changes so far come first: an earlier row's duplicate
			// key decides the statement's error.
			if first := u.write(); first != nil {
				return first
			}
			return err
		}
	}
	return u.write()
}

// write makes the waiting changes.
func (u *Upsert) write() error {
	if u.to.Len() == 0 {
		return nil
	}
	u.wrote = true
	return u.emit()
}

// look finds the rows that keys and docs conflict with.
func (u *Upsert) look(l *lookup, keys, docs [][]byte) error {
	l.found = slices.Grow(l.found[:0], len(keys))[:len(keys)]
	clear(l.found)
	l.holders.Reset()
	l.checked = false
	holders := &l.holders
	if u.Action == nil {
		holders = nil
	}
	if err := u.Table.Holders(u.ctx, u.Arbiter, keys, docs, holders, l.found); err != nil {
		return err
	}
	held := l.holders.Len()
	if held == 0 || !u.wrote {
		return nil
	}
	l.keys = slices.Grow(l.keys[:0], held)[:held]
	for i := range held {
		l.keys[i] = l.holders.Key(i)
	}
	l.touched = slices.Grow(l.touched[:0], held)[:held]
	clear(l.touched)
	l.checked = true
	return u.Writer.Touched(u.ctx, u.since, l.keys, l.touched)
}

// row decides row i. If the batch lookup found a row it conflicts with, that
// is holder at.
func (u *Upsert) row(rows *tableaccess.Changes, i, at int) error {
	var err error
	key, doc := rows.New(i)
	from, found := &u.batch, u.batch.found[i]
	if found && u.Action == nil {
		return nil // nothing this statement does frees a unique value
	}
	many := rows.Len() > 1
	if many {
		if u.tuples, err = u.Table.Tuples(u.tuples[:0], u.Arbiter, key, doc); err != nil {
			return err
		}
		if u.changed.has(u.tuples) {
			if err := u.write(); err != nil {
				return err
			}
			if err := u.look(&u.again, u.keys[i:i+1], u.docs[i:i+1]); err != nil {
				return err
			}
			from, found, at = &u.again, u.again.found[0], 0
		}
	}
	if !found {
		u.to.Insert(key, doc)
		if many {
			u.changed.add(u.tuples)
		}
		return nil
	}
	if u.Action == nil {
		return nil
	}
	if from.checked && from.touched[at] {
		return ErrRowChangedTwice
	}
	oldKey, old := from.holders.Key(at), from.holders.Doc(at)
	start := len(u.arena)
	row, keyLen, ok, err := u.Action.Update(u.ctx, u.arena, old, doc)
	if err != nil || !ok {
		return err
	}
	u.arena = row
	mid := start + keyLen
	key, doc = row[start:mid:mid], row[mid:len(row):len(row)]
	if keyLen == 0 {
		key = oldKey
	}
	u.to.Update(oldKey, old, key, doc)
	if many {
		// The proposed and the old row share the arbiter's value, so u.tuples
		// already has the old one. A row that keeps its key keeps the primary
		// key's value too.
		if u.Arbiter == "" && keyLen != 0 || u.Arbiter != "" && !u.Keeps {
			if u.tuples, err = u.Table.Tuples(u.tuples, u.Arbiter, key, doc); err != nil {
				return err
			}
		}
		u.changed.add(u.tuples)
	}
	return nil
}

// Release drops scratch that grew past maxBytes, for an Upsert its owner
// pools, and everything the last statement gave it.
func (u *Upsert) Release(maxBytes int) {
	slotBytes := 0
	if !u.changed.isInline() {
		slotBytes = 8 * cap(u.changed.slots)
	}
	if cap(u.arena)+24*(cap(u.keys)+cap(u.docs))+8*cap(u.tuples)+slotBytes+u.batch.bytes()+u.again.bytes() > maxBytes {
		*u = Upsert{}
		return
	}
	u.Rows, u.Rules, u.Table, u.Writer, u.Action = nil, nil, nil, nil, nil
}

// hashSet is a pointer-free (noscan) open-addressed set of hashes, half full
// at most. Zero is no member. Up to 8 entries fit in the inline slab with zero
// heap allocations.
type hashSet struct {
	inline [16]uint64
	slots  []uint64
	n      int
}

func (s *hashSet) isInline() bool {
	return len(s.slots) == 0 || &s.slots[0] == &s.inline[0]
}

func (s *hashSet) reset() {
	if s.n != 0 {
		clear(s.slots)
		s.n = 0
	}
}

func (s *hashSet) has(hashes []uint64) bool {
	if s.n == 0 {
		return false
	}
	for _, h := range hashes {
		if h != 0 && s.slots[s.slot(h)] == h {
			return true
		}
	}
	return false
}

// slot returns where h is, or where it would go.
func (s *hashSet) slot(h uint64) uint64 {
	mask := uint64(len(s.slots) - 1)
	at := h & mask
	for s.slots[at] != 0 && s.slots[at] != h {
		at = (at + 1) & mask
	}
	return at
}

func (s *hashSet) add(hashes []uint64) {
	if need := 2 * (s.n + len(hashes)); need > len(s.slots) && len(hashes) != 0 {
		old := s.slots
		if need <= len(s.inline) {
			s.slots = s.inline[:]
		} else {
			size := 1 << bits.Len(uint(need-1))
			s.slots = make([]uint64, size)
		}
		if len(old) != 0 && &old[0] != &s.slots[0] {
			for _, h := range old {
				if h != 0 {
					s.slots[s.slot(h)] = h
				}
			}
		}
	}
	for _, h := range hashes {
		if h == 0 {
			continue
		}
		if at := s.slot(h); s.slots[at] == 0 {
			s.slots[at] = h
			s.n++
		}
	}
}
