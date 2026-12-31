package tableaccess

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
)

func openTxn(t testing.TB, be backend, rows map[string]string) (*LocalTxn, Reader, Writer) {
	reader, publisher, closeFn := be.open(t, rows)
	t.Cleanup(closeFn)
	txn := NewLocalTxn(map[string]LocalTable{"t": {Reader: reader(), Publisher: publisher}}, false)
	r, err := txn.Reader("t")
	if err != nil {
		t.Fatal(err)
	}
	w, err := txn.Writer("t")
	if err != nil {
		t.Fatal(err)
	}
	return txn, r, w
}

// change is one row change in a test script: an insert has no from, a delete
// no to.
type change struct{ from, to string }

func (c change) add(b *Changes) {
	doc := []byte(`{"id":"` + c.to + `"}`)
	switch {
	case c.from == "":
		b.Insert([]byte(c.to), doc)
	case c.to == "":
		b.Delete([]byte(c.from), nil)
	default:
		b.Update([]byte(c.from), nil, []byte(c.to), doc)
	}
}

func TestApplyInOrder(t *testing.T) {
	for _, tc := range []struct {
		name    string
		changes []change
		refused int // the change that fails, or -1
		want    []string
	}{
		{"inserts", []change{{"", "c"}, {"", "d"}}, -1, []string{"a", "b", "c", "d"}},
		{"stored key", []change{{"", "c"}, {"", "a"}}, 1, nil},
		{"repeated key", []change{{"", "c"}, {"", "c"}}, 1, nil},
		{"insert after delete", []change{{"a", ""}, {"", "a"}}, -1, []string{"a", "b"}},
		{"insert after move", []change{{"a", "c"}, {"", "a"}}, -1, []string{"a", "b", "c"}},
		{"move onto a stored key", []change{{"a", "b"}, {"b", "c"}}, 0, nil},
		{"move after the key is free", []change{{"b", "c"}, {"a", "b"}}, -1, []string{"b", "c"}},
		{"move there and back", []change{{"a", "c"}, {"c", "a"}, {"", "c"}}, -1, []string{"a", "b", "c"}},
		{"insert after update in place", []change{{"a", "a"}, {"", "a"}}, 1, nil},
		{"delete an inserted row", []change{{"", "c"}, {"c", ""}, {"", "c"}}, -1, []string{"a", "b", "c"}},
	} {
		for _, be := range backends() {
			t.Run(tc.name+"/"+be.name, func(t *testing.T) {
				_, r, w := openTxn(t, be, map[string]string{"a": `{"id":"a"}`, "b": `{"id":"b"}`})
				var batch Changes
				for _, c := range tc.changes {
					c.add(&batch)
				}
				n, err := w.Apply(t.Context(), &batch)
				if tc.refused >= 0 {
					if !errors.Is(err, ErrKeyExists) || n != tc.refused {
						t.Fatalf("applied %d, error %v, want change %d refused", n, err, tc.refused)
					}
					return
				}
				if err != nil || n != len(tc.changes) {
					t.Fatalf("applied %d: %v", n, err)
				}
				var keys []string
				for _, row := range scanAll(t, r, Span{}, 0) {
					keys = append(keys, row[:1])
				}
				if !slices.Equal(keys, tc.want) {
					t.Fatalf("rows %v, want %v", keys, tc.want)
				}
			})
		}
	}
}

// TestScanMovesEveryRowOnce moves each row ahead of the scan that reads it.
func TestScanMovesEveryRowOnce(t *testing.T) {
	for _, be := range backends() {
		t.Run(be.name, func(t *testing.T) {
			_, r, w := openTxn(t, be, seedRows(500))
			ctx := t.Context()
			// Rows of an earlier statement are visible and move as well.
			for i := range 200 {
				if err := storeRow(ctx, w, fmt.Appendf(nil, "k%04dx", i), []byte(`{}`)); err != nil {
					t.Fatal(err)
				}
			}
			visited := map[string]int{}
			var batch Changes
			if err := r.Scan(ctx, Span{}, nil, 16, func(b *RowBatch) error {
				batch.Reset()
				for i := range b.Len() {
					visited[string(b.Key(i))]++
					batch.Update(b.Key(i), b.Doc(i), append([]byte("z"), b.Key(i)...), b.Doc(i))
				}
				_, err := w.Apply(ctx, &batch)
				return err
			}); err != nil {
				t.Fatal(err)
			}
			if len(visited) != 700 {
				t.Fatalf("visited %d rows, want 700", len(visited))
			}
			for key, n := range visited {
				if n != 1 || key[0] != 'k' {
					t.Fatalf("visited %s %d times", key, n)
				}
			}
			for _, row := range scanAll(t, r, Span{}, 0) {
				if row[0] != 'z' {
					t.Fatalf("row %s did not move", row)
				}
			}
		})
	}
}

func TestMarksAndTouched(t *testing.T) {
	for _, be := range backends() {
		t.Run(be.name, func(t *testing.T) {
			txn, r, w := openTxn(t, be, seedRows(20))
			ctx := t.Context()
			apply := func(changes ...change) {
				t.Helper()
				var batch Changes
				for _, c := range changes {
					c.add(&batch)
				}
				if _, err := w.Apply(ctx, &batch); err != nil {
					t.Fatal(err)
				}
			}
			touched := func(since Mark, key string) bool {
				t.Helper()
				var out [1]bool
				if err := w.Touched(ctx, since, [][]byte{[]byte(key)}, out[:]); err != nil {
					t.Fatal(err)
				}
				return out[0]
			}
			apply(change{"", "first"}, change{"k0001", "k0001"})
			before := scanAll(t, r, Span{}, 0)
			mark, err := txn.Mark(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if touched(mark, "k0001") || !touched(Mark{}, "k0001") {
				t.Fatal("an earlier statement's row counts as this one's")
			}
			for range 3 {
				apply(change{"k0001", "k0001"}, change{"k0002", ""}, change{"first", "moved"}, change{"", "new"})
				if !touched(mark, "k0001") || !touched(mark, "new") || touched(mark, "k0005") {
					t.Fatal("wrong rows touched")
				}
				if err := txn.RollbackTo(ctx, mark); err != nil {
					t.Fatal(err)
				}
				if got := scanAll(t, r, Span{}, 0); !slices.Equal(got, before) {
					t.Fatalf("after rollback:\n got %v\nwant %v", got, before)
				}
				if touched(mark, "k0001") {
					t.Fatal("a rolled back write still counts")
				}
			}
		})
	}
}

func TestClaimsAllocs(t *testing.T) {
	var batch Changes
	var claims Claims
	empty, ctx := &noRows{}, context.Background()
	keys := make([][]byte, 500)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "key-%d", i)
	}
	if n := testing.AllocsPerRun(100, func() {
		batch.Reset()
		for i, key := range keys {
			if i%3 == 0 {
				batch.Update(key, nil, keys[(i+1)%len(keys)], nil)
			} else {
				batch.Insert(key, key)
			}
		}
		if err := claims.Read(ctx, empty, &batch); err != nil {
			t.Fatal(err)
		}
		for i := range batch.Len() {
			claims.Take(&batch, i)
		}
	}); n != 0 {
		t.Fatalf("a warmed batch allocates %v times", n)
	}
}

type noRows struct{}

func (*noRows) Get(context.Context, [][]byte, *RowBatch, []bool) error { return nil }
func (*noRows) Ordered() bool                                          { return false }
func (*noRows) Scan(context.Context, Span, *Pushdown, int, Sink) error { return nil }

func BenchmarkFirstRowChange(b *testing.B) {
	key, old, doc := []byte("a"), []byte("before"), []byte("after")
	b.ReportAllocs()
	for b.Loop() {
		var c Changes
		c.Update(key, old, key, doc)
		if c.Moves(0) {
			b.Fatal("unexpected move")
		}
		c.Reset()
	}
}

func TestFirstRowChangeZeroAlloc(t *testing.T) {
	key, old, doc := []byte("a"), []byte("before"), []byte("after")
	if n := testing.AllocsPerRun(100, func() {
		var c Changes
		c.Update(key, old, key, doc)
		if c.Moves(0) {
			t.Fatal("unexpected move")
		}
		c.Reset()
	}); n != 0 {
		t.Fatalf("first update allocated %g objects", n)
	}
	var c Changes
	c.Insert(key, doc)
	c.Update(key, old, key, doc)
	c.Delete(key, old)
	if k, d := c.Old(0); k != nil || d != nil {
		t.Fatal("insert has old row")
	}
	if k, d := c.Old(1); string(k) != "a" || string(d) != "before" || cap(d) != len(d) {
		t.Fatal("old row misaligned or unbounded")
	}
	if k, d := c.New(2); k != nil || d != nil {
		t.Fatal("delete has new row")
	}
	c.Reset()
	for _, r := range []*changeRows{&c.old, &c.new} {
		if r.n != 0 || r.first.key != nil || r.first.doc != nil || len(r.tail) != 0 || cap(r.tail) < 2 {
			t.Fatal("unexpected reset state")
		}
		for _, row := range r.tail[:cap(r.tail)] {
			if row.key != nil || row.doc != nil {
				t.Fatal("retained row after reset")
			}
		}
	}
}
