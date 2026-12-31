package stmt

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/pkg/tableaccess"
)

// uniqueTable holds rows "id,a": a primary key and a unique value, "-" for
// NULL. Its writer checks both row by row.
type uniqueTable struct {
	rows   map[string]string
	order  []string
	at     map[string]uint64 // when the statement wrote a key
	clock  uint64
	probes int
	seed   maphash.Seed
}

var errUnique = errors.New("unique")

func (t *uniqueTable) Get(context.Context, [][]byte, *tableaccess.RowBatch, []bool) error { return nil }
func (t *uniqueTable) Ordered() bool                                                      { return true }
func (t *uniqueTable) Scan(context.Context, tableaccess.Span, *tableaccess.Pushdown, int, tableaccess.Sink) error {
	return nil
}

func fields(doc []byte) (id, a []byte) {
	id, a, _ = bytes.Cut(doc, []byte(","))
	return id, a
}

func (t *uniqueTable) holder(index string, doc []byte) (string, bool) {
	id, a := fields(doc)
	if index != "a" {
		if _, ok := t.rows[string(id)]; ok {
			return string(id), true
		}
	}
	if index != "" && string(a) != "-" {
		for _, key := range t.order {
			if _, held := fields([]byte(t.rows[key])); bytes.Equal(held, a) {
				return key, true
			}
		}
	}
	return "", false
}

func (t *uniqueTable) Holders(_ context.Context, index string, _, docs [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	t.probes++
	for i, doc := range docs {
		var key string
		if key, found[i] = t.holder(index, doc); found[i] && dst != nil {
			dst.AppendString(key, []byte(t.rows[key]))
		}
	}
	return nil
}

func (t *uniqueTable) Tuples(dst []uint64, index string, key, doc []byte) ([]uint64, error) {
	if index != "a" {
		dst = append(dst, maphash.Bytes(t.seed, key)|1)
	}
	if index != "" {
		_, a := fields(doc)
		if string(a) == "-" {
			return append(dst, 0), nil
		}
		dst = append(dst, maphash.Bytes(t.seed, a)&^1)
	}
	return dst, nil
}

func (t *uniqueTable) Apply(_ context.Context, c *tableaccess.Changes) (int, error) {
	for i := range c.Len() {
		if c.Kind(i) == tableaccess.Update {
			old, _ := c.Old(i)
			delete(t.rows, string(old))
			t.order = slices.DeleteFunc(t.order, func(k string) bool { return k == string(old) })
		}
		key, doc := c.New(i)
		if _, held := t.holder(tableaccess.AnyIndex, doc); held {
			return i, errUnique
		}
		t.clock++
		t.rows[string(key)], t.at[string(key)] = string(doc), t.clock
		t.order = append(t.order, string(key))
	}
	return c.Len(), nil
}

func (t *uniqueTable) Touched(_ context.Context, since tableaccess.Mark, keys [][]byte, touched []bool) error {
	for i, key := range keys {
		touched[i] = t.at[string(key)] > since.At
	}
	return nil
}

type proposed []string

func (p proposed) Each(_ context.Context, c *tableaccess.Changes, _ Emitter) error {
	for _, row := range p {
		id, _ := fields([]byte(row))
		c.Insert(id, []byte(row))
	}
	return nil
}

type action func(old, excluded string) (string, bool)

func (f action) Update(_ context.Context, dst, old, excluded []byte) ([]byte, int, bool, error) {
	doc, ok := f(string(old), string(excluded))
	if doc == "fail" {
		return dst, 0, false, errRule
	}
	id, _ := fields([]byte(doc))
	return append(append(dst, id...), doc...), len(id), ok, nil
}

func replaceID(from, to string) action {
	return func(old, _ string) (string, bool) {
		id, a := fields([]byte(old))
		return strings.Replace(string(id), from, to, 1) + "," + string(a), true
	}
}

// The outcomes were read from PostgreSQL 16.16; testdata/upsert_pg16.json has
// the statements.
func TestUpsert(t *testing.T) {
	setA := func(a string) action {
		return func(old, _ string) (string, bool) { id, _ := fields([]byte(old)); return string(id) + "," + a, true }
	}
	for _, tc := range []struct {
		name    string
		rows    proposed
		arbiter string
		action  action
		want    string
		changed int64
		probes  int
		err     error
	}{
		{name: "nothing on any index", rows: proposed{"1,99", "5,20", "6,60", "6,61", "7,60"}, arbiter: "*", want: "1,10 2,20 6,60", changed: 1, probes: 3},
		{name: "nothing, second index violated", rows: proposed{"8,10"}, err: errUnique, probes: 1},
		{name: "nothing on a, key violated", rows: proposed{"1,77"}, arbiter: "a", err: errUnique, probes: 1},
		{name: "a freed key", rows: proposed{"1,-", "2,-", "1,30"}, action: replaceID("", "2"), want: "21,10 22,20 1,30", changed: 3, probes: 2},
		{name: "a moved row met again", rows: proposed{"1,-", "21,-"}, action: replaceID("", "2"), err: ErrRowChangedTwice, probes: 2},
		{name: "a freed unique value", rows: proposed{"1,1", "70,10"}, action: setA("11"), want: "2,20 1,11 70,10", changed: 2, probes: 1},
		{name: "a row met twice", rows: proposed{"1,1", "1,2"}, action: setA("9"), err: ErrRowChangedTwice, probes: 2},
		{name: "a new row met again, WHERE false", rows: proposed{"5,50", "5,51"}, action: func(string, string) (string, bool) { return "", false }, err: ErrRowChangedTwice, probes: 2},
		{name: "WHERE false twice", rows: proposed{"1,1", "1,2"}, action: func(string, string) (string, bool) { return "", false }, want: "1,10 2,20", probes: 1},
		{name: "WHERE true the second time", rows: proposed{"1,1", "1,2"}, action: func(_, e string) (string, bool) { return e, e == "1,2" }, want: "2,20 1,2", changed: 1, probes: 1},
		{name: "NULLs never conflict", rows: proposed{"8,-", "9,-"}, arbiter: "a", want: "1,10 2,20 8,- 9,-", changed: 2, probes: 1},
		{name: "an earlier duplicate comes first", rows: proposed{"1,1", "2,2"}, action: func(old, _ string) (string, bool) {
			if old == "1,10" {
				return "1,20", true
			}
			return "fail", true
		}, err: errUnique, probes: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := &uniqueTable{
				rows: map[string]string{"1": "1,10", "2": "2,20"}, order: []string{"1", "2"},
				at: map[string]uint64{}, seed: maphash.MakeSeed(),
			}
			txn, _ := open(t)
			u := &Upsert{Rows: tc.rows, Table: table, Writer: table, Arbiter: tc.arbiter}
			if tc.action != nil {
				u.Action = tc.action
			}
			var w Write
			n, err := w.Run(t.Context(), u, Target{Txn: txn, Writer: table})
			if u.dst != nil || u.to != nil || u.ctx != nil {
				t.Fatal("upsert held on to a statement borrow")
			}
			if !errors.Is(err, tc.err) || n != tc.changed || table.probes != tc.probes {
				t.Fatalf("%d rows, %d probes, %v; want %d, %d, %v", n, table.probes, err, tc.changed, tc.probes, tc.err)
			}
			if tc.err == nil {
				var got []string
				for _, key := range table.order {
					got = append(got, table.rows[key])
				}
				if s := strings.Join(got, " "); s != tc.want {
					t.Fatalf("table holds %q, want %q", s, tc.want)
				}
			}
		})
	}
}

type failedMark struct{ discard }

func (failedMark) Mark(context.Context) (tableaccess.Mark, error) {
	return tableaccess.Mark{At: 1}, errRule
}

func TestUpsertMarkFailurePrecedesFirstRow(t *testing.T) {
	var w Write
	var u Upsert // A failed mark must return before accessing Rows.
	n, err := w.Run(t.Context(), &u, Target{Txn: failedMark{}})
	if n != 0 || err != errRule || w.held || w.mark.At != 0 || u.dst != nil || u.since.At != 0 {
		t.Fatalf("unexpected state after failed mark, rows=%d err=%v", n, err)
	}
}

// stillTable answers without storing, so only the statement's own work counts.
type stillTable struct{ uniqueTable }

func (t *stillTable) Holders(_ context.Context, _ string, _, docs [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	for i, doc := range docs {
		if found[i] = i%2 == 0; found[i] {
			id, _ := fields(doc)
			dst.Append(id, doc)
		}
	}
	return nil
}
func (t *stillTable) Apply(_ context.Context, c *tableaccess.Changes) (int, error) {
	return c.Len(), nil
}

type stillTxn struct{ tableaccess.Txn }

func (stillTxn) Mark(context.Context) (tableaccess.Mark, error)  { return tableaccess.Mark{}, nil }
func (stillTxn) Release(context.Context, tableaccess.Mark) error { return nil }

type split struct{ ids, docs [][]byte }

func (s *split) Each(_ context.Context, c *tableaccess.Changes, _ Emitter) error {
	for i := range s.ids {
		c.Insert(s.ids[i], s.docs[i])
	}
	return nil
}

type keepExcluded struct{}

func (keepExcluded) Update(_ context.Context, dst, _, excluded []byte) ([]byte, int, bool, error) {
	id, _ := fields(excluded)
	return append(append(dst, id...), excluded...), len(id), true, nil
}

func TestUpsertAllocatesNothing(t *testing.T) {
	for _, rows := range []int{1, 100} {
		table := &stillTable{}
		table.seed = maphash.MakeSeed()
		src := &split{}
		for i := range rows {
			doc := []byte(fmt.Sprintf("%d,%d", i, 1000+i))
			id, _ := fields(doc)
			src.ids, src.docs = append(src.ids, id), append(src.docs, doc)
		}
		u := &Upsert{Rows: src, Table: table, Writer: table, Action: keepExcluded{}}
		var w Write
		to := Target{Txn: stillTxn{}, Writer: table}
		if n := testing.AllocsPerRun(50, func() {
			if n, err := w.Run(t.Context(), u, to); err != nil || n != int64(rows) {
				t.Fatal(n, err)
			}
		}); n != 0 {
			t.Errorf("%d rows allocate %v times", rows, n)
		}
	}
}
