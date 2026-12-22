package stmt

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/tableaccess"
	ast "github.com/thesyncim/vibedb/sql"
	vibejson "github.com/thesyncim/vibejson"
)

// fkEngine is a small database of tables of integers.
type fkEngine struct {
	tables   map[string]map[string]string // row by primary key
	unique   map[string]string            // table to its unique column
	keys     []*ForeignKey
	triggers bool
	log      []string
	lookups  int
	own      Triggers[fkTable] // of the running statement
}

func fkRow(id int, columns ...any) string {
	var b strings.Builder
	fmt.Fprintf(&b, `{"id":%d`, id)
	for i := 0; i < len(columns); i += 2 {
		fmt.Fprintf(&b, `,%q:%v`, columns[i], columns[i+1])
	}
	return b.String() + "}"
}

func fkValue(doc []byte, column string) string {
	pointer, err := vibejson.CompilePointer("/" + column)
	if err != nil {
		panic(err)
	}
	value, found, err := pointer.GetRaw(doc)
	if err != nil {
		panic(err)
	}
	if !found {
		return "null"
	}
	return string(value.Bytes())
}

func (e *fkEngine) refer(child, column, parent, referenced string, onDelete, onUpdate ast.ReferentialAction) {
	e.keys = append(e.keys, &ForeignKey{
		Reference:  tableaccess.Reference{Child: child, Parent: parent, ChildColumns: []string{column}, ParentColumns: []string{referenced}},
		Name:       child + "_" + column + "_fkey",
		ChildPaths: []string{"/" + column}, ParentPaths: []string{"/" + referenced},
		OnDelete: onDelete, OnUpdate: onUpdate,
	})
}

func (e *fkEngine) ForeignKeys(table string) (declared, referring []*ForeignKey, err error) {
	for _, fk := range e.keys {
		if fk.Child == table {
			declared = append(declared, fk)
		}
		if fk.Parent == table {
			referring = append(referring, fk)
		}
	}
	return declared, referring, nil
}

func (e *fkEngine) HasParent(_ context.Context, ref *tableaccess.Reference, children [][]byte, found []bool) error {
	e.lookups += len(children)
	for i, child := range children {
		value := fkValue(child, ref.ChildColumns[0])
		found[i] = value == "null"
		for _, row := range e.tables[ref.Parent] {
			found[i] = found[i] || fkValue([]byte(row), ref.ParentColumns[0]) == value
		}
	}
	return nil
}

func (e *fkEngine) Children(_ context.Context, ref *tableaccess.Reference, parents [][]byte, refuse error, _ int, sink tableaccess.Sink) error {
	var batch tableaccess.RowBatch
	table := e.tables[ref.Child]
	for _, key := range slices.Backward(slices.Sorted(maps.Keys(table))) {
		value := fkValue([]byte(table[key]), ref.ChildColumns[0])
		if value == "null" || !slices.ContainsFunc(parents, func(p []byte) bool { return fkValue(p, ref.ParentColumns[0]) == value }) {
			continue
		}
		if refuse != nil {
			return refuse
		}
		batch.AppendString(key, []byte(table[key]))
	}
	if batch.Len() == 0 {
		return nil
	}
	return sink(&batch)
}

func (e *fkEngine) MissingParent(fk *ForeignKey, child []byte) error {
	return fmt.Errorf("%s: no parent %s", fk.Name, fkValue(child, fk.ChildColumns[0]))
}

func (e *fkEngine) StillReferenced(fk *ForeignKey, _ []byte) error {
	return fmt.Errorf("%s: still referenced", fk.Name)
}

type fkTable struct {
	e     *fkEngine
	name  string
	event string
}

func (e *fkEngine) FireStatement(ctx context.Context, t *fkTable, _ int, _ ast.TriggerEvent, after bool) error {
	_, err := t.Statement(ctx, after)
	return err
}

func (e *fkEngine) FireRow(ctx context.Context, t *fkTable, _ int, _ ast.TriggerEvent, doc, old []byte) error {
	return t.Row(ctx, doc, old)
}

func (e *fkEngine) Cascaded(_ context.Context, table string, event ast.TriggerEvent) (Cascaded, bool, error) {
	name := "update"
	if event == ast.TriggerDelete {
		name = "delete"
	}
	began := false
	if table == e.own.Table.name {
		_, began = e.own.Take(event)
	}
	return &fkTable{e, table, name}, began, nil
}

func (t *fkTable) Touched(context.Context, tableaccess.Mark, [][]byte, []bool) error { return nil }
func (t *fkTable) Triggers() (statement, row, rewrites bool) {
	return t.e.triggers, t.e.triggers, false
}
func (t *fkTable) Close() {}

func (t *fkTable) Apply(_ context.Context, c *tableaccess.Changes) (int, error) {
	rows := t.e.tables[t.name]
	for i := range c.Len() {
		if c.Kind(i) != tableaccess.Insert {
			key, _ := c.Old(i)
			delete(rows, string(key))
		}
		if c.Kind(i) == tableaccess.Delete {
			continue
		}
		key, doc := c.New(i)
		if column := t.e.unique[t.name]; column != "" {
			for _, row := range rows {
				if fkValue([]byte(row), column) == fkValue(doc, column) {
					return i, errUnique
				}
			}
		}
		if _, ok := rows[string(key)]; ok {
			return i, tableaccess.ErrKeyExists
		}
		rows[string(key)] = string(doc)
	}
	return c.Len(), nil
}

func (t *fkTable) Follow(_ context.Context, c *tableaccess.Changes, fk *ForeignKey, action ast.ReferentialAction, key, child, parent []byte) error {
	if t.event == "delete" {
		c.Delete(key, child)
		return nil
	}
	column, value := fk.ChildColumns[0], "null"
	switch action {
	case ast.ReferentialCascade:
		value = fkValue(parent, fk.ParentColumns[0])
	case ast.ReferentialSetDefault:
		value = "7"
	}
	doc := strings.Replace(string(child), fmt.Sprintf("%q:%s", column, fkValue(child, column)), fmt.Sprintf("%q:%s", column, value), 1)
	c.Update(key, child, fkKey(doc), []byte(doc))
	return nil
}

func fkKey(doc string) []byte { return fmt.Appendf(nil, "%04s", fkValue([]byte(doc), "id")) }

func (t *fkTable) Statement(_ context.Context, after bool) (bool, error) {
	mark := "<"
	if after {
		mark = ">"
	}
	t.e.log = append(t.e.log, mark+t.event+" "+t.name)
	return false, nil
}

func (t *fkTable) Row(_ context.Context, _, old []byte) error {
	t.e.log = append(t.e.log, t.event+" "+t.name+fkValue(old, "id"))
	return nil
}

func (e *fkEngine) put(table string, rows ...string) {
	if e.tables == nil {
		e.tables = map[string]map[string]string{}
	}
	if e.tables[table] == nil {
		e.tables[table] = map[string]string{}
	}
	for _, row := range rows {
		e.tables[table][string(fkKey(row))] = row
	}
}

// run writes the changes as a statement of table: each pair is the old and
// the new row, "" for none.
func (e *fkEngine) run(f *ForeignKeys, table string, pairs ...string) error {
	ctx := context.Background()
	var c tableaccess.Changes
	for i := 0; i < len(pairs); i += 2 {
		old, doc := pairs[i], pairs[i+1]
		switch {
		case old == "":
			c.Insert(fkKey(doc), []byte(doc))
		case doc == "":
			c.Delete(fkKey(old), []byte(old))
		default:
			c.Update(fkKey(old), []byte(old), fkKey(doc), []byte(doc))
		}
	}
	root, event := &fkTable{e, table, "update"}, ast.TriggerUpdate
	if pairs[1] == "" {
		root.event, event = "delete", ast.TriggerDelete
	}
	e.own = Triggers[fkTable]{Table: root, Engine: e}
	e.own.Add(event, e.triggers)
	if err := e.own.Before(ctx); err != nil {
		return err
	}
	if _, err := root.Apply(ctx, &c); err != nil {
		return err
	}
	f.Engine, f.Table = e, table
	defer f.Close()
	if err := f.Changed(ctx, &c); err != nil {
		return err
	}
	if err := f.Done(ctx); err != nil {
		return err
	}
	if e.triggers {
		if err := e.own.Changed(ctx, &c); err != nil {
			return err
		}
	}
	if err := e.own.Done(ctx); err != nil {
		return err
	}
	return f.Cascades().Done(ctx)
}

func (e *fkEngine) dump(table string) string {
	var rows []string
	for _, key := range slices.Sorted(maps.Keys(e.tables[table])) {
		rows = append(rows, e.tables[table][key])
	}
	return strings.Join(rows, " ")
}

const (
	noAction   = ast.ReferentialNoAction
	restrict   = ast.ReferentialRestrict
	cascade    = ast.ReferentialCascade
	setNull    = ast.ReferentialSetNull
	setDefault = ast.ReferentialSetDefault
)

// The orders were read from PostgreSQL 16.16, with a BEFORE STATEMENT, an
// AFTER STATEMENT and an AFTER ROW trigger on every table.
func TestForeignKeyTriggerOrder(t *testing.T) {
	a := func(id, u int) string { return fkRow(id, "u", u) }
	fill := func() *fkEngine {
		e := &fkEngine{triggers: true}
		e.refer("b", "a", "a", "id", cascade, cascade)
		e.refer("x", "a", "a", "u", noAction, cascade)
		e.refer("d", "a", "a", "id", setNull, setNull)
		e.refer("c", "b", "b", "id", cascade, noAction)
		e.refer("x", "b", "b", "id", setNull, noAction)
		e.refer("t", "p", "t", "id", cascade, noAction)
		e.put("a", a(1, 1), a(2, 2), a(3, 3))
		e.put("b", fkRow(11, "a", 1), fkRow(12, "a", 1), fkRow(21, "a", 2))
		e.put("c", fkRow(111, "b", 11), fkRow(121, "b", 12), fkRow(211, "b", 21))
		e.put("d", fkRow(91, "a", 1), fkRow(92, "a", 2))
		e.put("x", fkRow(5, "a", 3, "b", 21), fkRow(6, "a", 1, "b", 11))
		e.put("t", fkRow(1, "p", "null"), fkRow(2, "p", 1), fkRow(3, "p", 1), fkRow(4, "p", 2))
		return e
	}
	for _, test := range []struct {
		name, table string
		setup       func(*fkEngine)
		pairs       []string
		want        string
	}{
		{name: "three levels", table: "a", setup: func(e *fkEngine) {
			e.put("x", fkRow(5, "a", "null", "b", 21), fkRow(6, "a", "null", "b", 11))
		}, pairs: []string{a(1, 1), "", a(2, 2), ""},
			want: "<delete a, <delete b, <update d, delete a1, delete a2, >delete a, <delete c, <update x, delete b11, delete b12, update d91, delete b21, >delete b, update d92, >update d, delete c111, update x6, delete c121, delete c211, >delete c, update x5, >update x"},
		{name: "no children", table: "a", setup: func(e *fkEngine) { e.tables["x"] = nil }, pairs: []string{a(3, 3), ""},
			want: "<delete a, <delete b, <update d, delete a3, >delete a, >delete b, >update d"},
		{name: "one key moves", table: "a", pairs: []string{a(1, 1), a(11, 1), a(2, 2), a(12, 2)},
			want: "<update a, <update b, <update d, update a1, update a2, >update a, update b11, update b12, update d91, update b21, >update b, update d92, >update d"},
		{name: "two keys move", table: "a", pairs: []string{a(1, 1), a(11, 11), a(2, 2), a(12, 12), a(3, 3), a(13, 13)},
			want: "<update a, <update b, <update x, <update d, update a1, update a2, update a3, >update a, update b11, update b12, update x6, update d91, update b21, update d92, >update b, update x5, >update x, >update d"},
		{name: "same key", table: "a", pairs: []string{a(1, 1), a(1, 1), a(2, 2), a(2, 2), a(3, 3), a(3, 3)},
			want: "<update a, update a1, update a2, update a3, >update a"},
		{name: "a tree", table: "t", pairs: []string{fkRow(1, "p", "null"), ""},
			want: "<delete t, delete t1, delete t2, delete t3, delete t4, >delete t"},
		{name: "a whole tree", table: "t", pairs: []string{fkRow(1, "p", "null"), "", fkRow(2, "p", 1), "", fkRow(3, "p", 1), "", fkRow(4, "p", 2), ""},
			want: "<delete t, delete t1, delete t2, delete t3, delete t4, >delete t"},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := fill()
			if test.setup != nil {
				test.setup(e)
			}
			if err := e.run(new(ForeignKeys), test.table, test.pairs...); err != nil {
				t.Fatal(err)
			}
			if got := strings.Join(e.log, ", "); got != test.want {
				t.Errorf("order\n got %s\nwant %s", got, test.want)
			}
		})
	}
}

// The outcomes were read from PostgreSQL 16.16.
func TestForeignKeyActions(t *testing.T) {
	p := func(id int) string { return fkRow(id) }
	k := func(id int, parent any) string { return fkRow(id, "p", parent) }
	for _, test := range []struct {
		name               string
		onDelete, onUpdate ast.ReferentialAction
		unique             bool
		parents, children  []string
		table              string
		pairs              []string
		want               string // the children, or the error
	}{
		{name: "a child without parent", table: "k", pairs: []string{"", k(1, 5)}, want: "k_p_fkey: no parent 5"},
		{name: "a child with NULL", table: "k", pairs: []string{"", k(1, "null")}, want: k(1, "null")},
		{name: "a child and its parent", parents: []string{p(5)}, table: "k", pairs: []string{"", k(1, 5)}, want: k(1, 5)},
		{name: "a child moves to no parent", parents: []string{p(5)}, children: []string{k(1, 5)}, table: "k", pairs: []string{k(1, 5), k(1, 6)}, want: "k_p_fkey: no parent 6"},
		{name: "delete with NO ACTION", parents: []string{p(1)}, children: []string{k(1, 1)}, table: "p", pairs: []string{p(1), ""}, want: "k_p_fkey: still referenced"},
		{name: "delete an unused parent", parents: []string{p(1), p(2)}, children: []string{k(1, 1)}, table: "p", pairs: []string{p(2), ""}, want: k(1, 1)},
		{name: "NO ACTION and the key is held again", parents: []string{p(2), p(3)}, children: []string{k(1, 2)}, table: "p", pairs: []string{p(2), p(1), p(3), p(2)}, want: k(1, 2)},
		{name: "NO ACTION and the key is gone", parents: []string{p(2), p(3)}, children: []string{k(1, 3)}, table: "p", pairs: []string{p(2), p(1), p(3), p(2)}, want: "k_p_fkey: still referenced"},
		{name: "RESTRICT and the key is held again", onUpdate: restrict, parents: []string{p(2), p(3)}, children: []string{k(1, 2)}, table: "p", pairs: []string{p(2), p(1), p(3), p(2)}, want: "k_p_fkey: still referenced"},
		{name: "cascade over unique values, down", onUpdate: cascade, unique: true, parents: []string{p(1), p(2)}, children: []string{k(1, 2), k(2, 1)}, table: "p", pairs: []string{p(1), p(0), p(2), p(1)}, want: k(1, 1) + " " + k(2, 0)},
		{name: "SET NULL on delete", onDelete: setNull, parents: []string{p(1)}, children: []string{k(1, 1), k(2, 1)}, table: "p", pairs: []string{p(1), ""}, want: k(1, "null") + " " + k(2, "null")},
		{name: "SET DEFAULT with the parent", onDelete: setDefault, parents: []string{p(1), p(7)}, children: []string{k(1, 1)}, table: "p", pairs: []string{p(1), ""}, want: k(1, 7)},
		{name: "SET DEFAULT without it", onDelete: setDefault, parents: []string{p(1)}, children: []string{k(1, 1)}, table: "p", pairs: []string{p(1), ""}, want: "k_p_fkey: no parent 7"},
		{name: "SET DEFAULT to the deleted key", onDelete: setDefault, parents: []string{p(7)}, children: []string{k(1, 7)}, table: "p", pairs: []string{p(7), ""}, want: "k_p_fkey: still referenced"},
		{name: "SET DEFAULT on update", onUpdate: setDefault, parents: []string{p(1), p(7)}, children: []string{k(1, 1)}, table: "p", pairs: []string{p(1), p(2)}, want: k(1, 7)},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := &fkEngine{unique: map[string]string{}}
			e.refer("k", "p", "p", "id", test.onDelete, test.onUpdate)
			if test.unique {
				e.unique["k"] = "p"
			}
			e.put("p", test.parents...)
			e.put("k", test.children...)
			got := ""
			if err := e.run(new(ForeignKeys), test.table, test.pairs...); err != nil {
				got = err.Error()
			} else {
				got = e.dump("k")
			}
			if got != test.want {
				t.Errorf("got %s, want %s", got, test.want)
			}
		})
	}
}

// A child that follows its parent needs no lookup. Another foreign key of the
// child is looked up when the action changed it.
func TestForeignKeyCascadeLookups(t *testing.T) {
	e := &fkEngine{}
	e.refer("k", "p", "p", "id", cascade, cascade)
	e.refer("k", "q", "q", "id", noAction, noAction)
	e.put("p", fkRow(1))
	e.put("q", fkRow(9))
	e.put("k", fkRow(1, "p", 1, "q", 9), fkRow(2, "p", 1, "q", "null"))
	if err := e.run(new(ForeignKeys), "p", fkRow(1), fkRow(2)); err != nil {
		t.Fatal(err)
	}
	if e.lookups != 0 {
		t.Errorf("%d parents looked up, want none", e.lookups)
	}
	if got, want := e.dump("k"), fkRow(1, "p", 2, "q", 9)+" "+fkRow(2, "p", 2, "q", "null"); got != want {
		t.Errorf("children %s, want %s", got, want)
	}
}

// A referential action may run far deeper than one statement of a user would.
func TestForeignKeyDeepCascade(t *testing.T) {
	e := &fkEngine{}
	e.refer("t", "p", "t", "id", cascade, noAction)
	e.put("t", fkRow(1, "p", "null"))
	for i := 2; i <= 200; i++ {
		e.put("t", fkRow(i, "p", i-1))
	}
	if err := e.run(new(ForeignKeys), "t", fkRow(1, "p", "null"), ""); err != nil {
		t.Fatal(err)
	}
	if got := e.dump("t"); got != "" {
		t.Errorf("rows left: %s", got)
	}
}

type parentsEngine struct{ fkEngine }

func (*parentsEngine) HasParent(_ context.Context, _ *tableaccess.Reference, _ [][]byte, found []bool) error {
	for i := range found {
		found[i] = true
	}
	return nil
}

// ForeignKeys returns kept lists, as an engine does.
func (e *parentsEngine) ForeignKeys(table string) (declared, referring []*ForeignKey, err error) {
	if table == "k" {
		return e.keys, nil, nil
	}
	return nil, e.keys, nil
}

func (*parentsEngine) Children(context.Context, *tableaccess.Reference, [][]byte, error, int, tableaccess.Sink) error {
	return nil
}

func TestForeignKeysZeroAlloc(t *testing.T) {
	e := new(parentsEngine)
	e.refer("k", "p", "p", "id", restrict, restrict)
	ctx := context.Background()
	var insert, remove tableaccess.Changes
	for i := range 10 {
		child, parent := fkRow(i, "p", 5), fkRow(i)
		insert.Insert(fkKey(child), []byte(child))
		remove.Update(fkKey(parent), []byte(parent), fkKey(parent), []byte(parent))
	}
	f := new(ForeignKeys)
	run := func(table string, c *tableaccess.Changes) {
		f.Engine, f.Table = e, table
		if err := errors.Join(f.Changed(ctx, c), f.Done(ctx)); err != nil {
			t.Fatal(err)
		}
		f.Close()
	}
	for name, test := range map[string]struct {
		table string
		c     *tableaccess.Changes
	}{"insert children": {"k", &insert}, "update parents": {"p", &remove}} {
		run(test.table, test.c)
		if n := testing.AllocsPerRun(100, func() { run(test.table, test.c) }); n != 0 {
			t.Errorf("%s: %v allocations", name, n)
		}
	}
}
