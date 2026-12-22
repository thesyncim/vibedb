package stmt

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/tableaccess"
)

// table is a map-backed Reader and Writer that counts batched reads.
type table struct {
	rows map[string]string
	gets int
	fail error
}

func (t *table) Get(_ context.Context, keys [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	t.gets++
	for i, key := range keys {
		if doc, ok := t.rows[string(key)]; ok {
			dst.Append(key, []byte(doc))
			found[i] = true
		}
	}
	return t.fail
}

func (t *table) Ordered() bool { return false }

func (t *table) Scan(context.Context, tableaccess.Span, *tableaccess.Pushdown, int, tableaccess.Sink) error {
	return nil
}

func (t *table) Put(_ context.Context, key, doc []byte) error {
	t.rows[string(key)] = string(doc)
	return nil
}

func (t *table) Delete(_ context.Context, key []byte) error {
	delete(t.rows, string(key))
	return nil
}

type hookFunc func(doc []byte) error

func (f hookFunc) BeforeInsert(_ context.Context, doc []byte) error { return f(doc) }

func rows(names ...string) (keys, docs [][]byte) {
	for i, name := range names {
		keys, docs = append(keys, []byte(name)), append(docs, fmt.Appendf(nil, "doc-%d", i))
	}
	return keys, docs
}

func TestInsert(t *testing.T) {
	refused := errors.New("refused")
	for _, tc := range []struct {
		name   string
		keys   []string
		refuse string // doc the hook refuses
		want   error
	}{
		{name: "new rows", keys: []string{"a", "b", "c"}},
		{name: "none", keys: nil},
		{name: "stored key", keys: []string{"a", "old"}, want: ErrDuplicateKey},
		{name: "single stored key", keys: []string{"old"}, want: ErrDuplicateKey},
		{name: "repeated key", keys: []string{"a", "b", "a"}, want: ErrDuplicateKey},
		{name: "hook before duplicate", keys: []string{"a", "old"}, refuse: "doc-0", want: refused},
		{name: "duplicate before hook", keys: []string{"old", "a"}, refuse: "doc-1", want: ErrDuplicateKey},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tbl := &table{rows: map[string]string{"old": "kept"}}
			keys, docs := rows(tc.keys...)
			var insert Insert
			err := insert.Run(t.Context(), tbl, tbl, keys, docs, hookFunc(func(doc []byte) error {
				if string(doc) == tc.refuse {
					return refused
				}
				return nil
			}))
			if !errors.Is(err, tc.want) {
				t.Fatalf("error %v, want %v", err, tc.want)
			}
			if tbl.gets != 1 || tbl.rows["old"] != "kept" {
				t.Fatalf("%d reads, stored row %q", tbl.gets, tbl.rows["old"])
			}
			if tc.want == nil && len(tbl.rows) != len(keys)+1 {
				t.Fatalf("%d rows stored for %d", len(tbl.rows)-1, len(keys))
			}
		})
	}
}

func TestInsertReadFailureWritesNothing(t *testing.T) {
	failed := errors.New("failed")
	tbl := &table{rows: map[string]string{}, fail: failed}
	keys, docs := rows("a", "b")
	if err := new(Insert).Run(t.Context(), tbl, tbl, keys, docs, nil); err != failed || len(tbl.rows) != 0 {
		t.Fatalf("error %v, %d rows stored", err, len(tbl.rows))
	}
}

// TestKeySet compares the set with a map across reuse, growth and shrink.
func TestKeySet(t *testing.T) {
	var set keySet
	for _, n := range []int{2, 1000, 3, 257} {
		var keys [][]byte
		for i := range n {
			keys = append(keys, fmt.Appendf(nil, "k%d", i*i%(n/2+1)))
		}
		set.reset(n)
		seen := map[string]bool{}
		for i, key := range keys {
			if got, want := set.add(keys, i), !seen[string(key)]; got != want {
				t.Fatalf("n=%d row %d: new=%v, want %v", n, i, got, want)
			}
			seen[string(key)] = true
		}
	}
}

type discard struct{ table }

func (d *discard) Get(context.Context, [][]byte, *tableaccess.RowBatch, []bool) error { return nil }
func (d *discard) Put(context.Context, []byte, []byte) error                          { return nil }

func TestInsertAllocs(t *testing.T) {
	var names []string
	for i := range 500 {
		names = append(names, fmt.Sprint("key-", i))
	}
	keys, docs := rows(names...)
	tbl, insert := &discard{}, new(Insert)
	ctx := context.Background()
	if n := testing.AllocsPerRun(100, func() {
		if err := insert.Run(ctx, tbl, tbl, keys, docs, nil); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("a warmed insert allocates %v times", n)
	}
}
