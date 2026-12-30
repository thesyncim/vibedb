package stmt

import (
	"bytes"
	"context"
	"slices"

	ast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/pkg/rowkey"
	"github.com/thesyncim/vibedb/pkg/tableaccess"
)

// ForeignKey is one foreign key. The paths are JSON pointers of the columns,
// pair by pair.
type ForeignKey struct {
	tableaccess.Reference
	Name                    string
	ChildPaths, ParentPaths []string
	OnDelete, OnUpdate      ast.ReferentialAction
}

// ForeignKeyEngine is what the foreign keys of a statement need of their
// engine. Implementations are long-lived pointers.
type ForeignKeyEngine interface {
	tableaccess.References
	// ForeignKeys returns the foreign keys table declares and those that refer
	// to it, each in the order they were created. The statement keeps them.
	ForeignKeys(table string) (declared, referring []*ForeignKey, err error)
	// Cascaded opens a table that a referential action updates or deletes
	// from. The statement closes it. began reports that the table is the
	// statement's own and event one it performs: its BEFORE STATEMENT triggers
	// have run, and the table took over the AFTER ones with Triggers.Take.
	Cascaded(ctx context.Context, table string, event ast.TriggerEvent) (to Cascaded, began bool, err error)
	// MissingParent is the error of a child row whose parent does not exist.
	MissingParent(fk *ForeignKey, child []byte) error
	// StillReferenced is the error of a parent row that a child refers to.
	StillReferenced(fk *ForeignKey, parent []byte) error
}

// Cascaded is a table that referential actions change, and the one event they
// cause there.
type Cascaded interface {
	tableaccess.Writer
	// Follow adds to c the one change the action makes to a child row, once its rules
	// have run. parent is the row it refers to, as it is now: nil when it was
	// deleted. What c lends stays valid until the next Apply.
	Follow(ctx context.Context, c *tableaccess.Changes, fk *ForeignKey, action ast.ReferentialAction, key, child, parent []byte) error
	// Triggers reports whether the event has statement and AFTER ROW triggers,
	// and whether the table's rules may change the foreign key Follow set.
	Triggers() (statement, row, rewrites bool)
	// Statement runs the statement triggers. again reports that the AFTER
	// triggers read transition rows: a later action on the table is then a
	// new statement to them, as in PostgreSQL.
	Statement(ctx context.Context, after bool) (again bool, err error)
	// Row runs the AFTER ROW triggers.
	Row(ctx context.Context, doc, old []byte) error
	Close()
}

// ForeignKeys enforces the foreign keys of one statement, as PostgreSQL does
// at the end of the statement, a level at a time: the rows it wrote, the
// child rows their referential actions change, the children of those, and so
// on. In a level the checks and actions run first. A child's BEFORE STATEMENT
// triggers run ahead of the level's AFTER ROW triggers, its other AFTER
// triggers with the next level.
//
// It is an After step that must see the statement's changes when all of them
// are written, as a Reader of its Log does, ahead of the statement's own AFTER
// triggers. Cascades is the step that follows those triggers.
//
// Close ends the statement. The value can then run another one.
type ForeignKeys struct {
	Engine ForeignKeyEngine
	Table  string

	keys   []*tableKeys
	tables []cascadeTable
	// rows is the current level in the order PostgreSQL's queue has it. next
	// collects the following one. Both are pointer-free and index into arena/spare.
	rows, next []cascadeRow
	arena      docArena // of rows
	spare      docArena // of next

	// Scratch of one batch.
	docs      [][]byte
	found     []bool
	tuple     []byte
	parents   []int32   // rows position of each parent in docs
	position  byteTable // tuple of a parent to its place in docs
	fresh     byteTable // referenced keys taken in this level
	children  []childRow
	changes   tableaccess.Changes
	ran       []cascadeRun
	curFK     *keyState
	collectFn tableaccess.Sink
	fires     bool // a table of the cascade has triggers
}

// tableKeys holds the foreign keys of one table.
type tableKeys struct {
	table               string
	declared, referring []keyState
}

// keyState is a foreign key and its encoders.
type keyState struct {
	*ForeignKey
	child, parent rowkey.Encoder
}

// maxKeptBytes is the scratch a ForeignKeys keeps between statements.
const maxKeptBytes = 64 << 10

// maxKeptKeyTables bounds how many tables' compiled FK encoders are kept
// between statements so cascading statements reuse them without allocating.
const maxKeptKeyTables = 8

// Changed checks the parents of the rows a batch stored, and keeps the rows
// whose children need an action.
func (f *ForeignKeys) Changed(ctx context.Context, c *tableaccess.Changes) error {
	keys, err := f.keysOf(f.Table)
	if err != nil {
		return err
	}
	for i := range keys.declared {
		if err := f.check(ctx, &keys.declared[i], c.Len(), func(row int) (doc, old []byte, skip bool) {
			_, doc = c.New(row)
			_, old = c.Old(row)
			return doc, old, c.Kind(row) == tableaccess.Delete
		}); err != nil {
			return err
		}
	}
	if len(keys.referring) == 0 {
		return nil
	}
	for i := range c.Len() {
		var doc, old []byte
		kind := c.Kind(i)
		if kind != tableaccess.Insert {
			_, old = c.Old(i)
		}
		if kind != tableaccess.Delete {
			_, doc = c.New(i)
		}
		switch kind {
		case tableaccess.Insert:
			// It may hold a key the statement took from another row.
			if err := f.freshKeys(keys, doc); err != nil {
				return err
			}
			continue
		case tableaccess.Update:
			moved, err := f.movesReferenced(keys, doc, old)
			if err != nil {
				return err
			}
			if !moved {
				continue
			}
		}
		f.rows = append(f.rows, cascadeRow{
			doc: f.arena.add(doc), old: f.arena.add(old), table: -1, cause: -1,
		})
	}
	return nil
}

// Done runs the actions of the statement's own rows.
func (f *ForeignKeys) Done(ctx context.Context) error {
	if len(f.rows) == 0 {
		return nil
	}
	keys, err := f.keysOf(f.Table)
	if err != nil {
		return err
	}
	if err := f.act(ctx, keys, -1, f.rows); err != nil {
		return err
	}
	f.queue()
	for i := range f.ran {
		if err := f.begin(ctx, f.ran[i].table); err != nil {
			return err
		}
	}
	f.descend()
	return nil
}

// Cascades returns the step that finishes the cascade, once the statement's
// own AFTER triggers have run.
func (f *ForeignKeys) Cascades() After { return (*cascades)(f) }

type cascades ForeignKeys

func (*cascades) Changed(context.Context, *tableaccess.Changes) error { return nil }

func (c *cascades) Done(ctx context.Context) error {
	f := (*ForeignKeys)(c)
	for len(f.rows) != 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		// f.tables grows meanwhile. A table it gains has no row in this level.
		for i := range len(f.tables) {
			tIdx := int32(i)
			hasRow := false
			for j := range f.rows {
				if f.rows[j].table == tIdx && f.rows[j].after == 0 {
					hasRow = true
					break
				}
			}
			if !hasRow {
				continue
			}
			if err := f.checkLevel(ctx, tIdx); err != nil {
				return err
			}
			if err := f.act(ctx, f.tables[tIdx].keys, tIdx, f.rows); err != nil {
				return err
			}
		}
		f.queue()
		if err := f.fire(ctx); err != nil {
			return err
		}
		f.descend()
	}
	return nil
}

// Pending reports whether Done left work for Cascades.
func (f *ForeignKeys) Pending() bool { return len(f.rows) != 0 }

// Close ends the statement, also after an error.
func (f *ForeignKeys) Close() {
	for i := range f.tables {
		f.tables[i].to.Close()
	}
	clear(f.tables)
	clear(f.docs[:cap(f.docs)])
	f.fresh.release()
	f.position.release()
	f.changes.Reset()
	f.Engine, f.Table, f.curFK = nil, "", nil
	f.tables, f.rows, f.next, f.docs = f.tables[:0], f.rows[:0], f.next[:0], f.docs[:0]
	f.children, f.ran, f.fires = f.children[:0], f.ran[:0], false
	// The encoders stay, for the next statement on the same tables.
	if len(f.keys) > maxKeptKeyTables {
		clear(f.keys[maxKeptKeyTables:])
		f.keys = f.keys[:maxKeptKeyTables]
	}
	for _, k := range f.keys {
		k.table = ""
		clearKeyStates(k.declared)
		clearKeyStates(k.referring)
	}
	f.arena.release()
	f.spare.release()
	if cap(f.rows)+cap(f.next)+cap(f.docs)+cap(f.children) > maxKeptBytes/32 {
		*f = ForeignKeys{}
		return
	}
	if cap(f.tuple) > maxKeptBytes {
		f.tuple = nil
	}
	if cap(f.parents) > maxKeptBytes/4 {
		f.parents = nil
	}
	if cap(f.found) > maxKeptBytes {
		f.found = nil
	}
	if cap(f.ran) > maxKeptBytes/16 {
		f.ran = nil
	}
}

// keysOf returns the foreign keys of table.
func (f *ForeignKeys) keysOf(table string) (*tableKeys, error) {
	var keys *tableKeys
	for _, k := range f.keys {
		if k.table == table {
			return k, nil
		}
		if k.table == "" && keys == nil {
			keys = k
		}
	}
	declared, referring, err := f.Engine.ForeignKeys(table)
	if err != nil {
		return nil, err
	}
	if keys == nil {
		keys = new(tableKeys)
		f.keys = append(f.keys, keys)
	}
	if keys.declared, err = bindKeys(keys.declared, declared); err != nil {
		return nil, err
	}
	if keys.referring, err = bindKeys(keys.referring, referring); err != nil {
		return nil, err
	}
	keys.table = table
	return keys, nil
}

func clearKeyStates(states []keyState) {
	for i := range states {
		states[i].ForeignKey = nil
	}
}

func bindKeys(states []keyState, keys []*ForeignKey) ([]keyState, error) {
	states = growSlice(states, len(keys))
	for i, fk := range keys {
		s := &states[i]
		s.ForeignKey = fk
		if err := s.child.Bind(fk.ChildPaths); err != nil {
			return nil, err
		}
		if err := s.parent.Bind(fk.ParentPaths); err != nil {
			return nil, err
		}
	}
	return states, nil
}

// compareKeyPair encodes leftDoc with left and rightDoc with right into
// f.tuple and reports whether both are non-null and equal.
func (f *ForeignKeys) compareKeyPair(left *rowkey.Encoder, leftDoc []byte, right *rowkey.Encoder, rightDoc []byte) (equal, leftOK, rightOK bool, err error) {
	if f.tuple, leftOK, err = left.AppendNullable(f.tuple[:0], leftDoc); err != nil {
		return false, false, false, err
	}
	n := len(f.tuple)
	if f.tuple, rightOK, err = right.AppendNullable(f.tuple, rightDoc); err != nil {
		return false, leftOK, false, err
	}
	return leftOK && rightOK && bytes.Equal(f.tuple[:n], f.tuple[n:]), leftOK, rightOK, nil
}

// same reports whether two images of a row hold the same key, or both a NULL.
// known is false when old holds a NULL, which nothing refers to.
func (f *ForeignKeys) same(e *rowkey.Encoder, doc, old []byte) (same, known bool, err error) {
	eq, oldOK, docOK, err := f.compareKeyPair(e, old, e, doc)
	if err != nil {
		return false, oldOK, err
	}
	return oldOK == docOK && (!oldOK || eq), oldOK, nil
}

// movesReferenced reports whether an update changes a key that may be
// referred to, and records the row's new keys.
func (f *ForeignKeys) movesReferenced(keys *tableKeys, doc, old []byte) (bool, error) {
	moved := false
	for i := range keys.referring {
		same, known, err := f.same(&keys.referring[i].parent, doc, old)
		if err != nil {
			return false, err
		}
		moved = moved || known && !same
		if !same {
			if err := f.freshKey(&keys.referring[i], i, doc); err != nil {
				return false, err
			}
		}
	}
	return moved, nil
}

func (f *ForeignKeys) freshKeys(keys *tableKeys, doc []byte) error {
	for i := range keys.referring {
		if err := f.freshKey(&keys.referring[i], i, doc); err != nil {
			return err
		}
	}
	return nil
}

func (f *ForeignKeys) encodeFreshKey(fk *keyState, at int, doc []byte) (bool, error) {
	var ok bool
	var err error
	f.tuple, ok, err = fk.parent.AppendNullable(append(f.tuple[:0], byte(at), byte(at>>8)), doc)
	return ok, err
}

// freshKey records that the row at doc took its referenced key in this
// level. NO ACTION, and the check after SET DEFAULT, let children refer to it.
func (f *ForeignKeys) freshKey(fk *keyState, at int, doc []byte) error {
	if !fk.rechecks() {
		return nil
	}
	ok, err := f.encodeFreshKey(fk, at, doc)
	if err != nil || !ok {
		return err
	}
	f.fresh.add(f.tuple)
	return nil
}

func (fk *ForeignKey) rechecks() bool {
	return fk.OnDelete == ast.ReferentialNoAction || fk.OnUpdate == ast.ReferentialNoAction ||
		fk.OnDelete == ast.ReferentialSetDefault || fk.OnUpdate == ast.ReferentialSetDefault
}

// isFresh reports whether a row took the key of old in this level.
func (f *ForeignKeys) isFresh(fk *keyState, at int, old []byte) (bool, error) {
	if f.fresh.len() == 0 {
		return false, nil
	}
	if _, err := f.encodeFreshKey(fk, at, old); err != nil {
		return false, err
	}
	_, ok := f.fresh.get(f.tuple)
	return ok, nil
}

// check looks up the parents of n rows. An update that keeps the key needs no
// lookup.
func (f *ForeignKeys) check(ctx context.Context, fk *keyState, n int, row func(int) (doc, old []byte, skip bool)) error {
	flush := func() error {
		if len(f.docs) == 0 {
			return nil
		}
		f.found = growSlice(f.found, len(f.docs))
		clear(f.found)
		if err := f.Engine.HasParent(ctx, &fk.Reference, f.docs, f.found); err != nil {
			return err
		}
		if i := slices.Index(f.found, false); i >= 0 {
			return f.Engine.MissingParent(fk.ForeignKey, f.docs[i])
		}
		f.docs = f.docs[:0]
		return nil
	}
	f.docs = f.docs[:0]
	for i := range n {
		doc, old, skip := row(i)
		if skip {
			continue
		}
		if old != nil {
			same, _, err := f.same(&fk.child, doc, old)
			if err != nil {
				return err
			}
			if same {
				continue
			}
		}
		if f.docs = append(f.docs, doc); len(f.docs) == tableaccess.DefaultBatchRows {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	return flush()
}

// checkLevel checks the parents of the rows the last level's actions updated,
// and records the referenced keys those rows took.
func (f *ForeignKeys) checkLevel(ctx context.Context, tIdx int32) error {
	f.fresh.reset()
	t := &f.tables[tIdx]
	if t.event == ast.TriggerDelete {
		return nil
	}
	for i := range t.keys.declared {
		fk := &t.keys.declared[i]
		fkIdx := int32(i)
		if err := f.check(ctx, fk, len(f.rows), func(row int) (doc, old []byte, skip bool) {
			r := &f.rows[row]
			return f.arena.bytes(r.doc), f.arena.bytes(r.old), r.table != tIdx || r.after != 0 || r.cause == fkIdx
		}); err != nil {
			return err
		}
	}
	for i := range f.rows {
		if r := &f.rows[i]; r.table == tIdx && r.after == 0 && len(t.keys.referring) != 0 {
			if _, err := f.movesReferenced(t.keys, f.arena.bytes(r.doc), f.arena.bytes(r.old)); err != nil {
				return err
			}
		}
	}
	return nil
}
