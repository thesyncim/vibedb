package tableaccess

import (
	"context"
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

// backend is one storage implementation under the shared contract tests.
type backend struct {
	name string
	open func(t testing.TB, rows map[string]string) (reader func() Reader, publisher Publisher, closeFn func())
}

func backends() []backend {
	return []backend{
		{"heap", openHeap},
		{"durable", openDurable},
	}
}

func openHeap(t testing.TB, rows map[string]string) (func() Reader, Publisher, func()) {
	table, err := store.New(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range rows {
		if _, err := table.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	reader := func() Reader {
		snap, err := table.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		return NewHeapReader(snap)
	}
	return reader, HeapPublisher{Table: table}, func() {}
}

func openDurable(t testing.TB, rows map[string]string) (func() Reader, Publisher, func()) {
	file, err := os.CreateTemp(t.TempDir(), "tableaccess-*")
	if err != nil {
		t.Fatal(err)
	}
	table, err := durable.Create(file, durable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	keys := make([]string, 0, len(rows))
	for k := range rows {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for len(keys) > 0 {
		chunk := keys[:min(len(keys), 64)]
		keys = keys[len(chunk):]
		if err := table.Update(func(b *durable.WriteBatch) error {
			for _, k := range chunk {
				if err := b.Put([]byte(k), []byte(rows[k])); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	var snaps []*durable.Snapshot
	reader := func() Reader {
		snap, err := table.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		snaps = append(snaps, snap)
		return NewDurableReader(snap)
	}
	return reader, DurablePublisher{Table: table}, func() {
		for _, s := range snaps {
			_ = s.Close()
		}
		_ = table.Close()
		_ = file.Close()
	}
}

// storeRow puts doc at key, whether or not the row exists.
func storeRow(ctx context.Context, w Writer, key, doc []byte) error {
	var c Changes
	c.Update(key, nil, key, doc)
	_, err := w.Apply(ctx, &c)
	return err
}

func deleteRow(ctx context.Context, w Writer, key []byte) error {
	var c Changes
	c.Delete(key, nil)
	_, err := w.Apply(ctx, &c)
	return err
}

func seedRows(n int) map[string]string {
	rows := make(map[string]string, n)
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("k%04d", i)
		rows[k] = fmt.Sprintf(`{"id":%q,"n":%d}`, k, i)
	}
	return rows
}

// scanAll collects every row of a scan as key=doc strings, sorted when the
// reader is unordered.
func scanAll(t testing.TB, r Reader, span Span, batchRows int) []string {
	t.Helper()
	var out []string
	if err := r.Scan(context.Background(), span, nil, batchRows, func(b *RowBatch) error {
		if b.Len() > batchRows && batchRows > 0 {
			t.Fatalf("batch of %d rows, limit %d", b.Len(), batchRows)
		}
		for i := 0; i < b.Len(); i++ {
			out = append(out, string(b.Key(i))+"="+string(b.Doc(i)))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !r.Ordered() {
		slices.Sort(out)
	} else if !slices.IsSorted(out) {
		t.Fatalf("ordered reader returned unsorted rows: %v", out)
	}
	return out
}

func want(rows map[string]string, span Span) []string {
	var out []string
	for k, v := range rows {
		if span.Contains([]byte(k)) {
			out = append(out, k+"="+v)
		}
	}
	slices.Sort(out)
	return out
}

func TestReaderContract(t *testing.T) {
	rows := seedRows(300)
	for _, be := range backends() {
		t.Run(be.name, func(t *testing.T) {
			reader, _, closeFn := be.open(t, rows)
			defer closeFn()
			r := reader()
			for _, span := range []Span{{}, {Lower: []byte("k0100")}, {Upper: []byte("k0050")}, {Lower: []byte("k0010"), Upper: []byte("k0020")}} {
				got := scanAll(t, r, span, 64)
				if w := want(rows, span); !slices.Equal(got, w) {
					t.Fatalf("scan %q..%q: %d rows, want %d", span.Lower, span.Upper, len(got), len(w))
				}
			}
			keys := [][]byte{[]byte("k0007"), []byte("missing"), []byte("k0299")}
			var dst RowBatch
			found := make([]bool, len(keys))
			if err := r.Get(context.Background(), keys, &dst, found); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(found, []bool{true, false, true}) || dst.Len() != 2 ||
				string(dst.Key(0)) != "k0007" || string(dst.Doc(1)) != rows["k0299"] {
				t.Fatalf("get found=%v rows=%d", found, dst.Len())
			}
			// Early stop.
			seen := 0
			if err := r.Scan(context.Background(), Span{}, nil, 10, func(b *RowBatch) error {
				seen += b.Len()
				return ErrStop
			}); err != nil || seen != 10 {
				t.Fatalf("early stop: seen=%d err=%v", seen, err)
			}
		})
	}
}

func TestLocalTxnReadsOwnWritesAndCommitsAtomically(t *testing.T) {
	rows := seedRows(50)
	for _, be := range backends() {
		t.Run(be.name, func(t *testing.T) {
			reader, publisher, closeFn := be.open(t, rows)
			defer closeFn()
			ctx := context.Background()
			txn := NewLocalTxn(map[string]LocalTable{"t": {Reader: reader(), Publisher: publisher}}, false)
			w, err := txn.Writer("t")
			if err != nil {
				t.Fatal(err)
			}
			expect := maps(rows)
			mustPut := func(k, v string) {
				if err := storeRow(ctx, w, []byte(k), []byte(v)); err != nil {
					t.Fatal(err)
				}
				expect[k] = v
			}
			mustDelete := func(k string) {
				if err := deleteRow(ctx, w, []byte(k)); err != nil {
					t.Fatal(err)
				}
				delete(expect, k)
			}
			mustPut("k0003", `{"id":"k0003","n":-3}`) // replace
			mustPut("a-first", `{"id":"a-first"}`)    // before every base key
			mustPut("k0010x", `{"id":"k0010x"}`)      // between base keys
			mustPut("zz-last", `{"id":"zz-last"}`)    // after every base key
			mustDelete("k0004")
			mustPut("gone", `{"id":"gone"}`)
			mustDelete("gone") // staged then deleted
			r, err := txn.Reader("t")
			if err != nil {
				t.Fatal(err)
			}
			for _, batch := range []int{1, 7, 1024} {
				if got, w := scanAll(t, r, Span{}, batch), want(expect, Span{}); !slices.Equal(got, w) {
					t.Fatalf("overlay scan batch=%d:\n got %v\nwant %v", batch, got, w)
				}
			}
			span := Span{Lower: []byte("k0003"), Upper: []byte("k0011")}
			if got, w := scanAll(t, r, span, 3), want(expect, span); !slices.Equal(got, w) {
				t.Fatalf("overlay span scan:\n got %v\nwant %v", got, w)
			}
			keys := [][]byte{[]byte("k0003"), []byte("k0004"), []byte("gone"), []byte("k0005"), []byte("zz-last")}
			var dst RowBatch
			found := make([]bool, len(keys))
			if err := r.Get(ctx, keys, &dst, found); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(found, []bool{true, false, false, true, true}) || string(dst.Doc(0)) != expect["k0003"] {
				t.Fatalf("overlay get found=%v", found)
			}
			// Nothing is visible outside the transaction before Commit.
			if got := scanAll(t, reader(), Span{}, 0); !slices.Equal(got, want(rows, Span{})) {
				t.Fatal("uncommitted writes are visible")
			}
			if err := txn.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if got, w := scanAll(t, reader(), Span{}, 0), want(expect, Span{}); !slices.Equal(got, w) {
				t.Fatalf("after commit:\n got %v\nwant %v", got, w)
			}
			if err := txn.Commit(ctx); err != ErrTxnDone {
				t.Fatalf("second commit = %v", err)
			}
		})
	}
}

func TestLocalTxnRollbackAndReadOnly(t *testing.T) {
	rows := seedRows(5)
	reader, publisher, closeFn := openDurable(t, rows)
	defer closeFn()
	ctx := context.Background()
	txn := NewLocalTxn(map[string]LocalTable{"t": {Reader: reader(), Publisher: publisher}}, false)
	w, _ := txn.Writer("t")
	_ = storeRow(ctx, w, []byte("new"), []byte(`{"id":"new"}`))
	if err := txn.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := scanAll(t, reader(), Span{}, 0); !slices.Equal(got, want(rows, Span{})) {
		t.Fatal("rolled-back write published")
	}
	ro := NewLocalTxn(map[string]LocalTable{"t": {Reader: reader(), Publisher: publisher}}, true)
	if _, err := ro.Writer("t"); err != ErrReadOnly {
		t.Fatalf("read-only writer = %v", err)
	}
	if _, err := ro.Reader("other"); err != ErrUnknownTable {
		t.Fatalf("unknown table = %v", err)
	}
}

func maps[V any](m map[string]V) map[string]V {
	out := make(map[string]V, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// Warmed reads allocate nothing on either backend, directly or through an
// untouched transaction view.
func TestWarmedReadsAllocateNothing(t *testing.T) {
	rows := seedRows(2048)
	for _, be := range backends() {
		t.Run(be.name, func(t *testing.T) {
			reader, publisher, closeFn := be.open(t, rows)
			defer closeFn()
			base := reader()
			txn := NewLocalTxn(map[string]LocalTable{"t": {Reader: base, Publisher: publisher}}, true)
			view, _ := txn.Reader("t")
			ctx := context.Background()
			keys := [][]byte{[]byte("k0001"), []byte("k1500"), []byte("nope")}
			found := make([]bool, len(keys))
			var dst RowBatch
			var total int
			sink := func(b *RowBatch) error { total += b.Len(); return nil }
			push, err := NewPushdown([]string{"n", "id"}, []Term{
				{Column: 0, Op: OpGE, Kind: LitNumber, Lit: []byte("100")},
				{Column: 1, Op: OpLT, Kind: LitString, Lit: []byte("k1900")},
			}, []int{1})
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range []Reader{base, view} {
				run := func() {
					dst.Reset()
					if err := r.Get(ctx, keys, &dst, found); err != nil {
						t.Fatal(err)
					}
					if err := r.Scan(ctx, Span{}, nil, 0, sink); err != nil {
						t.Fatal(err)
					}
					// Filtered and projected at the source, still allocation-free.
					if err := r.Scan(ctx, Span{}, push, 0, sink); err != nil {
						t.Fatal(err)
					}
				}
				run()
				if allocs := testing.AllocsPerRun(20, run); allocs != 0 {
					t.Fatalf("%T: %.1f allocs per warmed Get+Scan, want 0", r, allocs)
				}
			}
		})
	}
}

func BenchmarkScan(b *testing.B) {
	rows := seedRows(64 << 10)
	for _, be := range backends() {
		b.Run(be.name, func(b *testing.B) {
			reader, _, closeFn := be.open(b, rows)
			defer closeFn()
			r := reader()
			ctx := context.Background()
			var n, bytes int
			// Touch every key and document, as a real consumer would.
			sink := func(batch *RowBatch) error {
				for i := 0; i < batch.Len(); i++ {
					bytes += len(batch.Key(i)) + len(batch.Doc(i))
				}
				n += batch.Len()
				return nil
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := r.Scan(ctx, Span{}, nil, 0, sink); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(n), "ns/row")
		})
	}
}

func BenchmarkGet(b *testing.B) {
	rows := seedRows(64 << 10)
	keys := make([][]byte, 1024)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("k%04d", (i*37)%len(rows)))
	}
	for _, be := range backends() {
		b.Run(be.name, func(b *testing.B) {
			reader, _, closeFn := be.open(b, rows)
			defer closeFn()
			r := reader()
			ctx := context.Background()
			found := make([]bool, len(keys))
			var dst RowBatch
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dst.Reset()
				if err := r.Get(ctx, keys, &dst, found); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(keys)), "ns/key")
		})
	}
}

// Baselines: the backend's own iteration with no contract in between, to
// measure what the batch contract costs per row.
func BenchmarkScanBaseline(b *testing.B) {
	rows := seedRows(64 << 10)
	b.Run("heap", func(b *testing.B) {
		table, _ := store.New(store.Options{})
		for k, v := range rows {
			_, _ = table.Put([]byte(k), []byte(v))
		}
		snap, _ := table.Snapshot()
		var n, bytes int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			snap.Range(func(key []byte, value vibejson.RawValue) bool {
				n++
				bytes += len(key) + len(value.Src)
				return true
			})
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(n), "ns/row")
	})
	b.Run("durable", func(b *testing.B) {
		reader, _, closeFn := openDurable(b, rows)
		defer closeFn()
		snap := reader().(*DurableReader).snap
		var n, bytes int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = snap.RangeBoundsRaw(nil, nil, false, func(key, value []byte) error {
				n++
				bytes += len(key) + len(value)
				return nil
			})
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(n), "ns/row")
	})
}
