package stmt

import (
	"bytes"
	"cmp"
	"context"
	"hash/maphash"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/rowkey"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	ast "github.com/thesyncim/vibedb/sql"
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
	fires      bool     // a table of the cascade has triggers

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

// cascadeTable is a table and the event that referential actions cause there.
type cascadeTable struct {
	name           string
	event          ast.TriggerEvent
	to             Cascaded
	keys           *tableKeys
	statement, row bool
	rewrites       bool
	began          bool
	after          int32 // which of its AFTER STATEMENT entries counts
}

// rowSpan identifies a byte slice inside a docArena without Go pointers.
// The zero value (off == 0) represents nil; off >= 1 addresses data[off-1 : off-1+len].
type rowSpan struct {
	off uint32
	len uint32
}

func (s rowSpan) isNil() bool { return s.off == 0 }

// cascadeRow is a pointer-free entry of the queue: a changed row, or the AFTER
// STATEMENT triggers of a table when both images are nil.
type cascadeRow struct {
	doc, old rowSpan
	table    int32 // index into ForeignKeys.tables, -1 for the statement's own table
	cause    int32 // index into table.keys.declared, -1 when a check is needed
	parent   int32 // place of the parent row in its level
	key      int32 // place of the foreign key among the parent's
	after    int32
}

// childRow is a pointer-free reference to a child row stored in ForeignKeys.spare.
type childRow struct {
	parent int32
	key    rowSpan
	doc    rowSpan
}

// cascadeRun records that an action ran on a table for the rows from first to
// last of a level.
type cascadeRun struct {
	table       int32
	first, last int32
	key         int32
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

// act runs the referential actions of the rows of table tIdx that this level
// deleted or gave another key.
func (f *ForeignKeys) act(ctx context.Context, keys *tableKeys, tIdx int32, rows []cascadeRow) error {
	for i := range keys.referring {
		fk := &keys.referring[i]
		for _, deleted := range [...]bool{true, false} {
			f.docs, f.parents = f.docs[:0], f.parents[:0]
			for at := range rows {
				r := &rows[at]
				if r.table != tIdx || r.after != 0 || r.doc.isNil() != deleted {
					continue
				}
				old := f.arena.bytes(r.old)
				if !deleted {
					same, known, err := f.same(&fk.parent, f.arena.bytes(r.doc), old)
					if err != nil {
						return err
					}
					if same || !known {
						continue
					}
				}
				f.docs, f.parents = append(f.docs, old), append(f.parents, int32(at))
			}
			if len(f.docs) == 0 {
				continue
			}
			if err := f.actOn(ctx, fk, i, deleted, rows); err != nil {
				return err
			}
		}
	}
	return nil
}

// actOn runs one foreign key's action for the parents in f.docs.
func (f *ForeignKeys) actOn(ctx context.Context, fk *keyState, at int, deleted bool, rows []cascadeRow) error {
	action := fk.OnUpdate
	if deleted {
		action = fk.OnDelete
	}
	if action != ast.ReferentialCascade && action != ast.ReferentialSetNull && action != ast.ReferentialSetDefault {
		if action != ast.ReferentialRestrict {
			// NO ACTION: another row may hold the key by now.
			n := 0
			for i, old := range f.docs {
				fresh, err := f.isFresh(fk, at, old)
				if err != nil {
					return err
				}
				if !fresh {
					f.docs[n], f.parents[n] = f.docs[i], f.parents[i]
					n++
				}
			}
			if f.docs, f.parents = f.docs[:n], f.parents[:n]; n == 0 {
				return nil
			}
		}
		return f.refuse(ctx, fk)
	}
	event := ast.TriggerUpdate
	if deleted && action == ast.ReferentialCascade {
		event = ast.TriggerDelete
	}
	tIdx, err := f.cascaded(ctx, fk.Child, event)
	if err != nil {
		return err
	}
	f.ranOn(tIdx, f.parents[0], f.parents[len(f.parents)-1], int32(at))

	f.position.reset()
	for i, doc := range f.docs {
		var ok bool
		if f.tuple, ok, err = fk.parent.AppendNullable(f.tuple[:0], doc); err != nil {
			return err
		}
		if ok {
			f.position.set(f.tuple, int32(i))
		}
	}
	// The children come in no order. They are changed in the order of their
	// parents, as PostgreSQL does it: a unique value is checked row by row,
	// and triggers see that order.
	f.children = f.children[:0]
	if f.collectFn == nil {
		f.collectFn = f.collectChild
	}
	f.curFK = fk
	err = f.Engine.Children(ctx, &fk.Reference, f.docs, nil, 0, f.collectFn)
	f.curFK = nil
	if err != nil || len(f.children) == 0 {
		return err
	}
	slices.SortFunc(f.children, func(a, b childRow) int {
		return cmp.Or(cmp.Compare(a.parent, b.parent), bytes.Compare(f.spare.bytes(a.key), f.spare.bytes(b.key)))
	})
	for start := 0; start < len(f.children); start += tableaccess.DefaultBatchRows {
		end := min(start+tableaccess.DefaultBatchRows, len(f.children))
		if err := f.follow(ctx, fk, at, action, tIdx, f.children[start:end], rows); err != nil {
			return err
		}
	}
	return nil
}

func (f *ForeignKeys) collectChild(b *tableaccess.RowBatch) error {
	fk := f.curFK
	for i := range b.Len() {
		doc := b.Doc(i)
		var ok bool
		var err error
		if f.tuple, ok, err = fk.child.AppendNullable(f.tuple[:0], doc); err != nil {
			return err
		}
		parent, hit := f.position.get(f.tuple)
		if !ok || !hit {
			continue
		}
		f.children = append(f.children, childRow{
			parent: f.parents[parent], key: f.spare.add(b.Key(i)), doc: f.spare.add(doc),
		})
	}
	return nil
}

// refuse fails when a row refers to one of f.docs. The parent named is the
// first one with a child.
func (f *ForeignKeys) refuse(ctx context.Context, fk *keyState) error {
	return f.Engine.Children(ctx, &fk.Reference, f.docs, f.Engine.StillReferenced(fk.ForeignKey, f.docs[0]), 0, nil)
}

// follow changes a batch of child rows and queues them.
func (f *ForeignKeys) follow(ctx context.Context, fk *keyState, at int, action ast.ReferentialAction, tIdx int32, children []childRow, rows []cascadeRow) error {
	t := &f.tables[tIdx]
	f.changes.Reset()
	for i := range children {
		c := &children[i]
		if err := t.to.Follow(ctx, &f.changes, fk.ForeignKey, action, f.spare.bytes(c.key), f.spare.bytes(c.doc), f.arena.bytes(rows[c.parent].doc)); err != nil {
			return err
		}
	}
	if _, err := t.to.Apply(ctx, &f.changes); err != nil {
		return err
	}
	if len(t.keys.referring) == 0 && !t.row &&
		(t.event == ast.TriggerDelete || len(t.keys.declared) == 1 && !t.rewrites && action != ast.ReferentialSetDefault) {
		return nil
	}
	fkDeclared := t.keys.declaredIndex(fk.ForeignKey)
	for i := range children {
		c := &children[i]
		row := cascadeRow{table: tIdx, old: c.doc, cause: -1, parent: c.parent, key: int32(at)}
		if t.event != ast.TriggerDelete {
			_, doc := f.changes.New(i)
			parent := &rows[c.parent]
			switch action {
			case ast.ReferentialCascade:
				// The child follows its parent's new key, unless a trigger
				// changed it. That parent exists.
				same, err := f.follows(fk, doc, f.arena.bytes(parent.doc))
				if err != nil {
					return err
				}
				if same {
					row.cause = fkDeclared
				}
			case ast.ReferentialSetNull:
				// A trigger may have put a value back.
				var held bool
				var err error
				if f.tuple, held, err = fk.child.AppendNullable(f.tuple[:0], doc); err != nil {
					return err
				}
				if !held {
					row.cause = fkDeclared
				}
			case ast.ReferentialSetDefault:
				parentOld := f.arena.bytes(parent.old)
				same, err := f.follows(fk, doc, parentOld)
				if err != nil {
					return err
				}
				if same {
					fresh, err := f.isFresh(fk, at, parentOld)
					if err != nil {
						return err
					}
					if !fresh {
						return f.Engine.StillReferenced(fk.ForeignKey, parentOld)
					}
				}
			}
			row.doc = f.spare.add(doc)
		}
		f.next = append(f.next, row)
	}
	return nil
}

func (keys *tableKeys) declaredIndex(target *ForeignKey) int32 {
	for i := range keys.declared {
		if keys.declared[i].ForeignKey == target {
			return int32(i)
		}
	}
	return -1
}

// follows reports whether child refers to parent.
func (f *ForeignKeys) follows(fk *keyState, child, parent []byte) (bool, error) {
	eq, _, _, err := f.compareKeyPair(&fk.child, child, &fk.parent, parent)
	return eq, err
}

// cascaded opens a table once for each event.
func (f *ForeignKeys) cascaded(ctx context.Context, table string, event ast.TriggerEvent) (int32, error) {
	for i := range f.tables {
		if f.tables[i].name == table && f.tables[i].event == event {
			return int32(i), nil
		}
	}
	keys, err := f.keysOf(table)
	if err != nil {
		return -1, err
	}
	to, began, err := f.Engine.Cascaded(ctx, table, event)
	if err != nil {
		return -1, err
	}
	statement, row, rewrites := to.Triggers()
	f.fires = f.fires || statement || row
	f.tables = append(f.tables, cascadeTable{
		name: table, event: event, to: to, keys: keys,
		statement: statement, row: row, rewrites: rewrites, began: began,
	})
	return int32(len(f.tables) - 1), nil
}

func (f *ForeignKeys) ranOn(tIdx int32, first, last, key int32) {
	if !f.tables[tIdx].statement {
		return
	}
	for i := range f.ran {
		r := &f.ran[i]
		if r.table != tIdx {
			continue
		}
		r.first = min(r.first, first)
		if last >= r.last {
			r.last, r.key = last, key
		}
		return
	}
	f.ran = append(f.ran, cascadeRun{table: tIdx, first: first, last: last, key: key})
}

// queue puts the next level in PostgreSQL's order: by parent row, then by
// foreign key. The AFTER STATEMENT triggers of a table stand behind the last
// action that ran on it, whether or not that changed a row.
func (f *ForeignKeys) queue() {
	if !f.fires {
		return
	}
	slices.SortStableFunc(f.ran, func(a, b cascadeRun) int { return cmp.Compare(a.first, b.first) })
	for i := range f.ran {
		r := &f.ran[i]
		f.next = append(f.next, cascadeRow{
			table: r.table, cause: -1, parent: r.last, key: r.key, after: f.tables[r.table].after + 1,
		})
	}
	slices.SortStableFunc(f.next, func(a, b cascadeRow) int {
		return cmp.Or(cmp.Compare(a.parent, b.parent), cmp.Compare(a.key, b.key))
	})
}

// begin runs t's BEFORE STATEMENT triggers, once for all actions on it. An
// action that runs again moves t's AFTER STATEMENT triggers behind it.
func (f *ForeignKeys) begin(ctx context.Context, tIdx int32) error {
	t := &f.tables[tIdx]
	t.after++
	if t.began {
		return nil
	}
	t.began = true
	_, err := t.to.Statement(ctx, false)
	return err
}

// fire runs the triggers of the level.
func (f *ForeignKeys) fire(ctx context.Context) error {
	if !f.fires {
		return nil
	}
	ran := f.ran
	for i := range f.rows {
		for len(ran) != 0 && int(ran[0].first) == i {
			if err := f.begin(ctx, ran[0].table); err != nil {
				return err
			}
			ran = ran[1:]
		}
		r := &f.rows[i]
		t := &f.tables[r.table]
		switch {
		case r.after == 0:
			if t.row {
				if err := t.to.Row(ctx, f.arena.bytes(r.doc), f.arena.bytes(r.old)); err != nil {
					return err
				}
			}
		case r.after == t.after:
			again, err := t.to.Statement(ctx, true)
			if err != nil {
				return err
			}
			t.began = !again
		}
	}
	return nil
}

// descend makes the next level the current one.
func (f *ForeignKeys) descend() {
	f.rows, f.next = f.next, f.rows[:0]
	f.arena.release()
	f.arena, f.spare = f.spare, f.arena
	f.ran = f.ran[:0]
	f.fresh.reset()
}

// docArena packs row images into a single pointer-free byte slab. It keeps at
// most maxKeptBytes when released.
type docArena struct{ data []byte }

func growSlab(data, b []byte, pad uint64, minCap int, overflowMsg string) []byte {
	if uint64(len(data))+uint64(len(b))+pad > math.MaxUint32 {
		panic(overflowMsg)
	}
	if len(b) > cap(data)-len(data) {
		next := make([]byte, len(data), max(len(data)+len(b), 2*cap(data), minCap))
		copy(next, data)
		return next
	}
	return data
}

func (a *docArena) add(b []byte) rowSpan {
	if b == nil {
		return rowSpan{}
	}
	a.data = growSlab(a.data, b, 1, 1<<10, "stmt: foreign key arena exceeds 4 GiB")
	off := uint32(len(a.data)) + 1
	a.data = append(a.data, b...)
	return rowSpan{off: off, len: uint32(len(b))}
}

func (a *docArena) bytes(s rowSpan) []byte {
	if s.off == 0 {
		return nil
	}
	start := s.off - 1
	end := start + s.len
	return a.data[start:end:end]
}

func (a *docArena) release() {
	if cap(a.data) > maxKeptBytes {
		a.data = nil
	}
	a.data = a.data[:0]
}

// byteEntry is a 16-byte pointer-free entry in byteTable.
type byteEntry struct {
	hash uint32
	off  uint32
	len  uint32
	val  int32
}

// byteTable is a pointer-free open-addressed map from []byte keys to int32
// values backed by flat contiguous slabs. It allocates nothing once warmed.
type byteTable struct {
	slots   []uint32 // 0 = empty, else 1-based index into entries
	entries []byteEntry
	data    []byte
	seed    maphash.Seed
	seeded  bool
}

func (t *byteTable) len() int { return len(t.entries) }

func (t *byteTable) hash(key []byte) uint32 {
	if !t.seeded {
		t.seed = maphash.MakeSeed()
		t.seeded = true
	}
	h := maphash.Bytes(t.seed, key)
	return uint32(h ^ (h >> 32))
}

func (t *byteTable) find(key []byte, h uint32) (slot uint32, entry int, ok bool) {
	mask := uint32(len(t.slots) - 1)
	at := h & mask
	for {
		ref := t.slots[at]
		if ref == 0 {
			return at, -1, false
		}
		idx := int(ref - 1)
		e := &t.entries[idx]
		if e.hash == h && e.len == uint32(len(key)) && bytes.Equal(t.data[e.off:e.off+e.len], key) {
			return at, idx, true
		}
		at = (at + 1) & mask
	}
}

func (t *byteTable) grow() {
	n := max(16, 2*len(t.slots))
	t.slots = make([]uint32, n)
	mask := uint32(n - 1)
	for i := range t.entries {
		at := t.entries[i].hash & mask
		for t.slots[at] != 0 {
			at = (at + 1) & mask
		}
		t.slots[at] = uint32(i + 1)
	}
}

func (t *byteTable) insert(key []byte, val int32, replace bool) {
	if 2*(len(t.entries)+1) > len(t.slots) {
		t.grow()
	}
	h := t.hash(key)
	slot, idx, ok := t.find(key, h)
	if ok {
		if replace {
			t.entries[idx].val = val
		}
		return
	}
	t.data = growSlab(t.data, key, 0, 256, "stmt: foreign key map exceeds 4 GiB")
	off := uint32(len(t.data))
	t.data = append(t.data, key...)
	t.entries = append(t.entries, byteEntry{hash: h, off: off, len: uint32(len(key)), val: val})
	t.slots[slot] = uint32(len(t.entries))
}

func (t *byteTable) add(key []byte)          { t.insert(key, 0, false) }
func (t *byteTable) set(key []byte, v int32) { t.insert(key, v, true) }

func (t *byteTable) get(key []byte) (int32, bool) {
	if len(t.entries) == 0 {
		return 0, false
	}
	_, idx, ok := t.find(key, t.hash(key))
	if !ok {
		return 0, false
	}
	return t.entries[idx].val, true
}

func (t *byteTable) reset() {
	if len(t.entries) == 0 {
		return
	}
	clear(t.slots)
	t.entries = t.entries[:0]
	t.data = t.data[:0]
}

func (t *byteTable) release() {
	t.reset()
	if cap(t.data) > maxKeptBytes || cap(t.slots) > maxKeptBytes/4 || cap(t.entries) > maxKeptBytes/16 {
		t.slots, t.entries, t.data = nil, nil, nil
	}
}
