package stmt

import (
	"context"
	"testing"

	"github.com/thesyncim/vibedb/pkg/tableaccess"
)

type pointReader struct {
	rowReader
	doc  []byte
	lend bool
	fail error
}

func (r *pointReader) Get(_ context.Context, keys [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	for i, k := range keys {
		if r.lend {
			tableaccess.AppendBorrowed(dst, k, r.doc)
		} else {
			dst.Append(k, r.doc)
		}
		found[i] = true
	}
	return r.fail
}

func TestTargetPointZeroAlloc(t *testing.T) {
	ctx := t.Context()
	reader := &pointReader{doc: make([]byte, 80)}
	keys := []string{"k:00001234"}
	var u Update
	var w Write
	target := Target{Writer: &discard{}, Whole: true}
	n := testing.AllocsPerRun(1, func() {
		for range 100 {
			for _, lend := range []bool{false, true} {
				reader.lend = lend
				u, w = Update{}, Write{}
				u.Select(Rows{Reader: reader, Keys: keys, Whole: true})
				if n, err := w.Run(ctx, &u, target); n != 1 || err != nil {
					t.Fatal(n, err)
				}
				u.End()
			}
		}
	})
	if n != 0 {
		t.Fatalf("200 cold point writes allocated %v times", n)
	}
}

func TestTargetPointRelease(t *testing.T) {
	var d Delete
	var c tableaccess.Changes
	for _, test := range []struct {
		reader  pointReader
		emitErr error
	}{
		{reader: pointReader{doc: []byte("owned")}},
		{reader: pointReader{doc: []byte("lent"), lend: true}, emitErr: errGone},
		{reader: pointReader{doc: []byte("lent"), lend: true, fail: errGone}},
		{reader: pointReader{doc: make([]byte, maxRetainedBytes+1), fail: errGone}},
	} {
		d.Select(Rows{Reader: &test.reader, Keys: []string{"key"}})
		err := d.Each(t.Context(), &c, emitFunc(func() error {
			k, doc := c.Old(0)
			if test.reader.fail != nil || string(k) != "key" || string(doc) != string(test.reader.doc) {
				t.Fatal("unexpected row")
			}
			return test.emitErr
		}))
		want := test.reader.fail
		if want == nil {
			want = test.emitErr
		}
		if err != want {
			t.Fatalf("got %v, want %v", err, want)
		}
		c.Reset()
		d.End()
		if d.old.Cap() != 0 || d.keys != nil || d.found != nil || d.oneKey[0] != nil || d.Reader != nil || d.Keys != nil {
			t.Fatal("End retained point storage or a caller reference")
		}
	}
}

func TestTargetReleaseKeysAfterShortBatch(t *testing.T) {
	var d Delete
	var c tableaccess.Changes
	for _, keys := range [][]string{{"first", "second", "third"}, {"last"}} {
		d.Select(Rows{Keys: keys})
		d.KeysOnly = true
		if err := d.Each(t.Context(), &c, emitFunc(func() error { c.Reset(); return nil })); err != nil {
			t.Fatal(err)
		}
		d.End()
		for _, key := range d.keys[:cap(d.keys)] {
			if key != nil {
				t.Fatal("End pinned a key outside the active slice")
			}
		}
	}
}

// The cold cases start each SELECT/End cycle with a zeroed caller-owned
// UPDATE. Only the reader, input and statement owner are set up in advance.
func BenchmarkTargetRows(b *testing.B) {
	for _, test := range []struct {
		name         string
		lend, cold   bool
		width, count int
	}{
		{"ColdOwned", false, true, 80, 1},
		{"ColdLent", true, true, 80, 1},
		{"WarmOwned", false, false, 80, 1},
		{"WarmLent", true, false, 80, 1},
		{"WarmLarge", false, false, 1024, 1},
		{"WarmBatch", false, false, 80, 128},
	} {
		b.Run(test.name, func(b *testing.B) {
			ctx := context.Background()
			reader := &pointReader{doc: make([]byte, test.width), lend: test.lend}
			keys := make([]string, test.count)
			for i := range keys {
				keys[i] = "k:00001234"
			}
			var u Update
			var c tableaccess.Changes
			emit := func() error {
				k, doc := c.Old(c.Len() - 1)
				if c.Len() != test.count || len(k) != len(keys[0]) || len(doc) != test.width {
					b.Fatal("bad row")
				}
				c.Reset()
				return nil
			}
			run := func() {
				if test.cold {
					u = Update{}
				}
				u.Select(Rows{Reader: reader, Keys: keys, Whole: true})
				if err := u.Each(ctx, &c, emitFunc(emit)); err != nil {
					b.Fatal(err)
				}
				u.End()
			}
			run()
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}

// Isolate the first Write.Run, with the same reader and writer for every
// iteration. The cold case starts from a zero-value Write on every call.
func BenchmarkTargetWrite(b *testing.B) {
	for _, name := range []string{"Cold", "Warm"} {
		b.Run(name, func(b *testing.B) {
			ctx := context.Background()
			var w Write
			var d Delete
			rows := Rows{Reader: &pointReader{doc: make([]byte, 80)}, Keys: []string{"k:00001234"}, Whole: true}
			target := Target{Writer: &discard{}, Whole: true}
			b.ReportAllocs()
			for b.Loop() {
				if name == "Cold" {
					w = Write{}
				}
				d.Select(rows)
				if n, err := w.Run(ctx, &d, target); n != 1 || err != nil {
					b.Fatal(n, err)
				}
				d.End()
			}
		})
	}
}
