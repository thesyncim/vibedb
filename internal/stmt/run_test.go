package stmt

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/store"
)

func open(t *testing.T, keys ...string) (*tableaccess.LocalTxn, Target) {
	table, err := store.New(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range keys {
		if _, err := table.Put([]byte(key), []byte(`{}`)); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	txn := tableaccess.NewLocalTxn(map[string]tableaccess.LocalTable{
		"t": {Reader: tableaccess.NewHeapReader(snap), Publisher: tableaccess.HeapPublisher{Table: table}},
	}, false)
	w, err := txn.Writer("t")
	if err != nil {
		t.Fatal(err)
	}
	return txn, Target{Txn: txn, Writer: w}
}

func stored(t *testing.T, txn *tableaccess.LocalTxn) (keys []string) {
	r, err := txn.Reader("t")
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Scan(t.Context(), tableaccess.Span{}, nil, 0, func(b *tableaccess.RowBatch) error {
		for i := range b.Len() {
			keys = append(keys, string(b.Key(i)))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	slices.Sort(keys)
	return keys
}

// inserts is a Source of new rows, two to a batch.
type inserts []string

func (s inserts) Each(_ context.Context, c *tableaccess.Changes, emit func() error) error {
	for _, key := range s {
		if c.Insert([]byte(key), []byte(`{}`)); c.Len() == 2 {
			if err := emit(); err != nil {
				return err
			}
		}
	}
	return nil
}

var errRule = errors.New("rule")

// rules refuses the key "bad", leaves "skip" out and takes one row at a time
// when single is set.
type rules struct{ single bool }

func (r rules) Apply(_ context.Context, in *tableaccess.Changes, from int, out *tableaccess.Changes) (int, error) {
	for i := from; i < in.Len(); i++ {
		key, doc := in.New(i)
		switch string(key) {
		case "bad":
			return i - from, errRule
		case "skip":
		default:
			out.Insert(key, doc)
		}
		if r.single {
			return 1, nil
		}
	}
	return in.Len() - from, nil
}

type watcher struct {
	seen []string
	done int
	fail error
}

func (w *watcher) Changed(_ context.Context, c *tableaccess.Changes) error {
	for i := range c.Len() {
		oldKey, old := c.Old(i)
		key, doc := c.New(i)
		w.seen = append(w.seen, fmt.Sprintf("%d %s=%s %s=%s", c.Kind(i), oldKey, old, key, doc))
	}
	return nil
}

func (w *watcher) Done(context.Context) error { w.done++; return w.fail }

func TestRun(t *testing.T) {
	failed := errors.New("after")
	for _, tc := range []struct {
		name   string
		rows   inserts
		single bool
		after  error
		want   []string
		err    error
	}{
		{name: "rows", rows: inserts{"a", "b", "c"}, want: []string{"a", "b", "c", "old"}},
		{name: "one at a time", rows: inserts{"a", "b", "c"}, single: true, want: []string{"a", "b", "c", "old"}},
		{name: "none", want: []string{"old"}},
		{name: "row left out", rows: inserts{"a", "skip", "c"}, want: []string{"a", "c", "old"}},
		{name: "rule in a later batch", rows: inserts{"a", "b", "c", "bad"}, err: errRule},
		{name: "duplicate before rule", rows: inserts{"old", "bad"}, err: tableaccess.ErrKeyExists},
		{name: "rule before duplicate", rows: inserts{"bad", "old"}, err: errRule},
		{name: "duplicate across batches", rows: inserts{"a", "b", "a"}, err: tableaccess.ErrKeyExists},
		{name: "after step", rows: inserts{"a", "b", "c"}, after: failed, err: failed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			txn, to := open(t, "old")
			after := &watcher{fail: tc.after}
			to.Rules, to.After = rules{tc.single}, []After{after}
			n, err := new(Write).Run(t.Context(), tc.rows, to)
			if !errors.Is(err, tc.err) {
				t.Fatalf("error %v, want %v", err, tc.err)
			}
			if err != nil {
				if got := stored(t, txn); n != 0 || !slices.Equal(got, []string{"old"}) {
					t.Fatalf("%d rows, stored %v after a failed statement", n, got)
				}
				return
			}
			if got := stored(t, txn); !slices.Equal(got, tc.want) || int(n) != len(tc.want)-1 {
				t.Fatalf("%d rows, stored %v, want %v", n, got, tc.want)
			}
			if after.done != 1 || len(after.seen) != int(n) {
				t.Fatalf("the after step saw %d rows and %d ends", len(after.seen), after.done)
			}
		})
	}
}

// marks counts the marks a statement takes.
type marks struct {
	tableaccess.Txn
	taken int
}

func (m *marks) Mark(ctx context.Context) (tableaccess.Mark, error) {
	m.taken++
	return m.Txn.Mark(ctx)
}

// TestRunMarks checks that only a statement that may have to undo a batch
// takes a mark.
func TestRunMarks(t *testing.T) {
	for _, tc := range []struct {
		name  string
		rows  inserts
		rules Rules
		after []After
		stops bool // a failed Apply may change something
		want  int
	}{
		{name: "one batch", rows: inserts{"a"}},
		{name: "one batch through rules", rows: inserts{"a"}, rules: rules{}},
		{name: "duplicate", rows: inserts{"old"}, rules: rules{}},
		{name: "refused before any row", rows: inserts{"bad"}, rules: rules{}},
		{name: "two batches", rows: inserts{"a", "b", "c"}, rules: rules{}, want: 1},
		{name: "after step", rows: inserts{"a"}, after: []After{&watcher{}}, want: 1},
		{name: "writer that may stop halfway", rows: inserts{"a"}, stops: true, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			txn, to := open(t, "old")
			m := &marks{Txn: txn}
			to.Txn, to.Rules, to.After, to.Whole = m, tc.rules, tc.after, !tc.stops
			_, err := new(Write).Run(t.Context(), tc.rows, to)
			if m.taken != tc.want {
				t.Fatalf("%d marks, want %d (error %v)", m.taken, tc.want, err)
			}
			if err != nil && !slices.Equal(stored(t, txn), []string{"old"}) {
				t.Fatalf("stored %v after a failed statement", stored(t, txn))
			}
		})
	}
}

// TestLogReplays checks that every reader sees each change once and in
// order, from memory and from the scratch file.
func TestLogReplays(t *testing.T) {
	for _, docBytes := range []int{10, 40 << 10} {
		doc := make([]byte, docBytes)
		for i := range doc {
			doc[i] = 'x'
		}
		direct, first, second := &watcher{}, &watcher{}, &watcher{}
		log := &Log{Dir: t.TempDir(), Readers: []After{first, second}}
		var c tableaccess.Changes
		for i := range 40 {
			c.Reset()
			key := fmt.Appendf(nil, "k%d", i)
			c.Insert(key, doc)
			c.Update(key, doc, fmt.Appendf(nil, "m%d", i), []byte(`{}`))
			c.Delete(key, nil)
			for _, step := range []After{direct, log} {
				if err := step.Changed(t.Context(), &c); err != nil {
					t.Fatal(err)
				}
			}
		}
		if spilled := log.file != nil; spilled != (docBytes > 1000) {
			t.Fatalf("%d-byte rows: spilled %v", docBytes, spilled)
		}
		if err := log.Done(t.Context()); err != nil {
			t.Fatal(err)
		}
		for _, r := range []*watcher{first, second} {
			if r.done != 1 || !slices.Equal(r.seen, direct.seen) {
				t.Fatalf("%d-byte rows: replay differs", docBytes)
			}
		}
		if err := log.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// discard is a table that is always empty.
type discard struct{ tableaccess.Txn }

func (discard) Mark(context.Context) (tableaccess.Mark, error)  { return tableaccess.Mark{}, nil }
func (discard) Release(context.Context, tableaccess.Mark) error { return nil }
func (discard) Apply(_ context.Context, c *tableaccess.Changes) (int, error) {
	return c.Len(), nil
}
func (discard) Touched(context.Context, tableaccess.Mark, [][]byte, []bool) error { return nil }

type sameRow struct{ key, doc []byte }

func (s *sameRow) Each(_ context.Context, c *tableaccess.Changes, emit func() error) error {
	for i := range 500 {
		if c.Insert(s.key, s.doc); i%100 == 99 {
			if err := emit(); err != nil {
				return err
			}
		}
	}
	return nil
}

func TestRunAllocs(t *testing.T) {
	w, src, ctx := new(Write), &sameRow{[]byte("k"), []byte(`{}`)}, context.Background()
	to := Target{Txn: &discard{}, Writer: &discard{}}
	if n := testing.AllocsPerRun(100, func() {
		if rows, err := w.Run(ctx, src, to); err != nil || rows != 500 {
			t.Fatal(rows, err)
		}
	}); n != 0 {
		t.Fatalf("a warmed statement allocates %v times", n)
	}
}
