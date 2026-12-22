package stmt

import (
	"bytes"
	"cmp"
	"context"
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
	tables []*cascadeTable
	// rows is the current level in the order PostgreSQL's queue has it. next
	// collects the following one.
	rows, next []cascadeRow
	arena      docArena // of rows
	spare      docArena // of next
	fires      bool     // a table of the cascade has triggers

	// Scratch of one batch.
	docs     [][]byte
	found    []bool
	tuple    []byte
	parents  []int32          // rows position of each parent in docs
	position map[string]int32 // tuple of a parent to its place in docs
	fresh    map[string]struct{}
	children []childRow
	changes  tableaccess.Changes
	ran      []cascadeRun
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
	after          int // which of its AFTER STATEMENT entries counts
}

// cascadeRow is an entry of the queue: a changed row, or the AFTER STATEMENT
// triggers of a table when both images are nil.
type cascadeRow struct {
	table    *cascadeTable // nil for a row of the statement itself
	doc, old []byte
	cause    *ForeignKey // needs no check: the row follows its parent
	parent   int32       // place of the parent row in its level
	key      int32       // place of the foreign key among the parent's
	after    int
}

type childRow struct {
	parent   int32
	key, doc []byte
}

// cascadeRun records that an action ran on a table for the rows from first to
// last of a level.
type cascadeRun struct {
	table       *cascadeTable
	first, last int32
	key         int32
}

// maxKeptBytes is the scratch a ForeignKeys keeps between statements.
const maxKeptBytes = 64 << 10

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
		f.rows = append(f.rows, cascadeRow{doc: f.arena.clone(doc), old: f.arena.clone(old)})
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
	if err := f.act(ctx, keys, nil, f.rows); err != nil {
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
			t := f.tables[i]
			if !slices.ContainsFunc(f.rows, func(r cascadeRow) bool { return r.table == t && r.after == 0 }) {
				continue
			}
			if err := f.checkLevel(ctx, t); err != nil {
				return err
			}
			if err := f.act(ctx, t.keys, t, f.rows); err != nil {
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
	for _, t := range f.tables {
		t.to.Close()
	}
	clear(f.tables)
	clear(f.rows[:cap(f.rows)])
	clear(f.next[:cap(f.next)])
	clear(f.docs[:cap(f.docs)])
	clear(f.children[:cap(f.children)])
	clear(f.ran[:cap(f.ran)])
	clear(f.fresh)
	clear(f.position)
	f.changes.Reset()
	f.Engine, f.Table = nil, ""
	f.tables, f.rows, f.next, f.docs = f.tables[:0], f.rows[:0], f.next[:0], f.docs[:0]
	f.children, f.ran, f.fires = f.children[:0], f.ran[:0], false
	// The encoders stay, for the next statement on the same tables.
	if len(f.keys) > 1 {
		clear(f.keys[1:])
		f.keys = f.keys[:1]
	}
	if len(f.keys) == 1 {
		f.keys[0].table = ""
	}
	f.arena.release()
	f.spare.release()
	if cap(f.rows)+cap(f.next)+cap(f.docs)+cap(f.children) > maxKeptBytes/32 {
		*f = ForeignKeys{}
	}
}

// keysOf returns the foreign keys of table.
func (f *ForeignKeys) keysOf(table string) (*tableKeys, error) {
	var keys *tableKeys
	for _, k := range f.keys {
		if k.table == table {
			return k, nil
		}
		if k.table == "" {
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

func bindKeys(states []keyState, keys []*ForeignKey) ([]keyState, error) {
	states = slices.Grow(states[:0], len(keys))[:len(keys)]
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

// same reports whether two images of a row hold the same key, or both a NULL.
// known is false when old holds a NULL, which nothing refers to.
func (f *ForeignKeys) same(e *rowkey.Encoder, doc, old []byte) (same, known bool, err error) {
	if f.tuple, known, err = e.AppendNullable(f.tuple[:0], old); err != nil {
		return false, false, err
	}
	n := len(f.tuple)
	var ok bool
	if f.tuple, ok, err = e.AppendNullable(f.tuple, doc); err != nil {
		return false, known, err
	}
	return ok == known && (!ok || bytes.Equal(f.tuple[:n], f.tuple[n:])), known, nil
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

// freshKey records that the row at doc took its referenced key in this
// level. NO ACTION, and the check after SET DEFAULT, let children refer to it.
func (f *ForeignKeys) freshKey(fk *keyState, at int, doc []byte) error {
	if !fk.rechecks() {
		return nil
	}
	var ok bool
	var err error
	if f.tuple, ok, err = fk.parent.AppendNullable(append(f.tuple[:0], byte(at), byte(at>>8)), doc); err != nil || !ok {
		return err
	}
	if f.fresh == nil {
		f.fresh = make(map[string]struct{})
	}
	if _, ok := f.fresh[string(f.tuple)]; !ok {
		f.fresh[string(f.tuple)] = struct{}{}
	}
	return nil
}

func (fk *ForeignKey) rechecks() bool {
	return fk.OnDelete == ast.ReferentialNoAction || fk.OnUpdate == ast.ReferentialNoAction ||
		fk.OnDelete == ast.ReferentialSetDefault || fk.OnUpdate == ast.ReferentialSetDefault
}

// isFresh reports whether a row took the key of old in this level.
func (f *ForeignKeys) isFresh(fk *keyState, at int, old []byte) (bool, error) {
	if len(f.fresh) == 0 {
		return false, nil
	}
	var err error
	if f.tuple, _, err = fk.parent.AppendNullable(append(f.tuple[:0], byte(at), byte(at>>8)), old); err != nil {
		return false, err
	}
	_, ok := f.fresh[string(f.tuple)]
	return ok, nil
}

// check looks up the parents of n rows. An update that keeps the key needs no
// lookup.
func (f *ForeignKeys) check(ctx context.Context, fk *keyState, n int, row func(int) (doc, old []byte, skip bool)) error {
	flush := func() error {
		if len(f.docs) == 0 {
			return nil
		}
		f.found = slices.Grow(f.found[:0], len(f.docs))[:len(f.docs)]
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
func (f *ForeignKeys) checkLevel(ctx context.Context, t *cascadeTable) error {
	clear(f.fresh)
	if t.event == ast.TriggerDelete {
		return nil
	}
	for i := range t.keys.declared {
		fk := &t.keys.declared[i]
		if err := f.check(ctx, fk, len(f.rows), func(row int) (doc, old []byte, skip bool) {
			r := &f.rows[row]
			return r.doc, r.old, r.table != t || r.after != 0 || r.cause == fk.ForeignKey
		}); err != nil {
			return err
		}
	}
	for i := range f.rows {
		if r := &f.rows[i]; r.table == t && r.after == 0 && len(t.keys.referring) != 0 {
			if _, err := f.movesReferenced(t.keys, r.doc, r.old); err != nil {
				return err
			}
		}
	}
	return nil
}

// act runs the referential actions of the rows of table t that this level
// deleted or gave another key.
func (f *ForeignKeys) act(ctx context.Context, keys *tableKeys, t *cascadeTable, rows []cascadeRow) error {
	for i := range keys.referring {
		fk := &keys.referring[i]
		for _, deleted := range [...]bool{true, false} {
			f.docs, f.parents = f.docs[:0], f.parents[:0]
			for at := range rows {
				r := &rows[at]
				if r.table != t || r.after != 0 || (r.doc == nil) != deleted {
					continue
				}
				if !deleted {
					same, known, err := f.same(&fk.parent, r.doc, r.old)
					if err != nil {
						return err
					}
					if same || !known {
						continue
					}
				}
				f.docs, f.parents = append(f.docs, r.old), append(f.parents, int32(at))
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
	t, err := f.cascaded(ctx, fk.Child, event)
	if err != nil {
		return err
	}
	f.ranOn(t, f.parents[0], f.parents[len(f.parents)-1], int32(at))

	if f.position == nil {
		f.position = make(map[string]int32)
	}
	clear(f.position)
	for i, doc := range f.docs {
		var ok bool
		if f.tuple, ok, err = fk.parent.AppendNullable(f.tuple[:0], doc); err != nil {
			return err
		}
		if ok {
			f.position[string(f.tuple)] = int32(i)
		}
	}
	// The children come in no order. They are changed in the order of their
	// parents, as PostgreSQL does it: a unique value is checked row by row,
	// and triggers see that order.
	f.children = f.children[:0]
	err = f.Engine.Children(ctx, &fk.Reference, f.docs, nil, 0, func(b *tableaccess.RowBatch) error {
		for i := range b.Len() {
			doc := b.Doc(i)
			var ok bool
			var err error
			if f.tuple, ok, err = fk.child.AppendNullable(f.tuple[:0], doc); err != nil {
				return err
			}
			parent, hit := f.position[string(f.tuple)]
			if !ok || !hit {
				continue
			}
			f.children = append(f.children, childRow{
				parent: f.parents[parent], key: f.spare.clone(b.Key(i)), doc: f.spare.clone(doc),
			})
		}
		return nil
	})
	if err != nil || len(f.children) == 0 {
		return err
	}
	slices.SortFunc(f.children, func(a, b childRow) int {
		return cmp.Or(cmp.Compare(a.parent, b.parent), bytes.Compare(a.key, b.key))
	})
	for batch := range slices.Chunk(f.children, tableaccess.DefaultBatchRows) {
		if err := f.follow(ctx, fk, at, action, t, batch, rows); err != nil {
			return err
		}
	}
	return nil
}

// refuse fails when a row refers to one of f.docs. The parent named is the
// first one with a child.
func (f *ForeignKeys) refuse(ctx context.Context, fk *keyState) error {
	return f.Engine.Children(ctx, &fk.Reference, f.docs, f.Engine.StillReferenced(fk.ForeignKey, f.docs[0]), 0, nil)
}

// follow changes a batch of child rows and queues them.
func (f *ForeignKeys) follow(ctx context.Context, fk *keyState, at int, action ast.ReferentialAction, t *cascadeTable, children []childRow, rows []cascadeRow) error {
	f.changes.Reset()
	for i := range children {
		c := &children[i]
		if err := t.to.Follow(ctx, &f.changes, fk.ForeignKey, action, c.key, c.doc, rows[c.parent].doc); err != nil {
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
	for i := range children {
		c := &children[i]
		row := cascadeRow{table: t, old: c.doc, parent: c.parent, key: int32(at)}
		if t.event != ast.TriggerDelete {
			_, doc := f.changes.New(i)
			parent := &rows[c.parent]
			switch action {
			case ast.ReferentialCascade:
				// The child follows its parent's new key, unless a trigger
				// changed it. That parent exists.
				same, err := f.follows(fk, doc, parent.doc)
				if err != nil {
					return err
				}
				if same {
					row.cause = fk.ForeignKey
				}
			case ast.ReferentialSetNull:
				// A trigger may have put a value back.
				var held bool
				var err error
				if f.tuple, held, err = fk.child.AppendNullable(f.tuple[:0], doc); err != nil {
					return err
				}
				if !held {
					row.cause = fk.ForeignKey
				}
			case ast.ReferentialSetDefault:
				same, err := f.follows(fk, doc, parent.old)
				if err != nil {
					return err
				}
				if same {
					fresh, err := f.isFresh(fk, at, parent.old)
					if err != nil {
						return err
					}
					if !fresh {
						return f.Engine.StillReferenced(fk.ForeignKey, parent.old)
					}
				}
			}
			row.doc = f.spare.clone(doc)
		}
		f.next = append(f.next, row)
	}
	return nil
}

// follows reports whether child refers to parent.
func (f *ForeignKeys) follows(fk *keyState, child, parent []byte) (bool, error) {
	var ok bool
	var err error
	if f.tuple, ok, err = fk.child.AppendNullable(f.tuple[:0], child); err != nil || !ok {
		return false, err
	}
	n := len(f.tuple)
	if f.tuple, ok, err = fk.parent.AppendNullable(f.tuple, parent); err != nil || !ok {
		return false, err
	}
	return bytes.Equal(f.tuple[:n], f.tuple[n:]), nil
}

// cascaded opens a table once for each event.
func (f *ForeignKeys) cascaded(ctx context.Context, table string, event ast.TriggerEvent) (*cascadeTable, error) {
	for _, t := range f.tables {
		if t.name == table && t.event == event {
			return t, nil
		}
	}
	keys, err := f.keysOf(table)
	if err != nil {
		return nil, err
	}
	to, began, err := f.Engine.Cascaded(ctx, table, event)
	if err != nil {
		return nil, err
	}
	t := &cascadeTable{name: table, event: event, to: to, keys: keys, began: began}
	t.statement, t.row, t.rewrites = to.Triggers()
	f.fires = f.fires || t.statement || t.row
	f.tables = append(f.tables, t)
	return t, nil
}

func (f *ForeignKeys) ranOn(t *cascadeTable, first, last, key int32) {
	if !t.statement {
		return
	}
	for i := range f.ran {
		r := &f.ran[i]
		if r.table != t {
			continue
		}
		r.first = min(r.first, first)
		if last >= r.last {
			r.last, r.key = last, key
		}
		return
	}
	f.ran = append(f.ran, cascadeRun{table: t, first: first, last: last, key: key})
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
		f.next = append(f.next, cascadeRow{table: r.table, parent: r.last, key: r.key, after: r.table.after + 1})
	}
	slices.SortStableFunc(f.next, func(a, b cascadeRow) int {
		return cmp.Or(cmp.Compare(a.parent, b.parent), cmp.Compare(a.key, b.key))
	})
}

// begin runs t's BEFORE STATEMENT triggers, once for all actions on it. An
// action that runs again moves t's AFTER STATEMENT triggers behind it.
func (f *ForeignKeys) begin(ctx context.Context, t *cascadeTable) error {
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
		switch {
		case r.after == 0:
			if r.table.row {
				if err := r.table.to.Row(ctx, r.doc, r.old); err != nil {
					return err
				}
			}
		case r.after == r.table.after:
			again, err := r.table.to.Statement(ctx, true)
			if err != nil {
				return err
			}
			r.table.began = !again
		}
	}
	return nil
}

// descend makes the next level the current one.
func (f *ForeignKeys) descend() {
	clear(f.rows)
	f.rows, f.next = f.next, f.rows[:0]
	f.arena.release()
	f.arena, f.spare = f.spare, f.arena
	clear(f.ran)
	f.ran = f.ran[:0]
	clear(f.fresh)
}

// docArena copies rows. It keeps one block of at most maxKeptBytes when it is
// released.
type docArena struct{ block []byte }

func (a *docArena) clone(b []byte) []byte {
	if b == nil {
		return nil
	}
	if len(b) > cap(a.block)-len(a.block) {
		a.block = make([]byte, 0, max(len(b), min(2*cap(a.block), 1<<20), 1<<10))
	}
	start := len(a.block)
	a.block = append(a.block, b...)
	return a.block[start:len(a.block):len(a.block)]
}

func (a *docArena) release() {
	if cap(a.block) > maxKeptBytes {
		a.block = nil
	}
	a.block = a.block[:0]
}
