package stmt

import (
	"context"
	"fmt"
	"hash/maphash"
	"reflect"
	"runtime"
	"slices"
	"testing"
	"time"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/tableaccess"
	ast "github.com/thesyncim/vibedb/sql"
)

type benchFKEngine struct {
	declared  []*ForeignKey
	referring []*ForeignKey
	children  tableaccess.RowBatch
	table     benchCascadeTable
}

func (e *benchFKEngine) ForeignKeys(table string) (declared, referring []*ForeignKey, err error) {
	if table == "k" {
		return e.declared, nil, nil
	}
	return nil, e.referring, nil
}

func (e *benchFKEngine) HasParent(_ context.Context, _ *tableaccess.Reference, _ [][]byte, found []bool) error {
	for i := range found {
		found[i] = true
	}
	return nil
}

func (e *benchFKEngine) Children(_ context.Context, _ *tableaccess.Reference, _ [][]byte, _ error, _ int, sink tableaccess.Sink) error {
	if sink == nil || e.children.Len() == 0 {
		return nil
	}
	return sink(&e.children)
}

func (e *benchFKEngine) MissingParent(*ForeignKey, []byte) error   { return errRule }
func (e *benchFKEngine) StillReferenced(*ForeignKey, []byte) error { return errRule }

type benchCascadeTable struct {
	keyBuf   [16]byte
	onFollow func()
}

func (t *benchCascadeTable) Apply(_ context.Context, c *tableaccess.Changes) (int, error) {
	return c.Len(), nil
}
func (t *benchCascadeTable) Touched(context.Context, tableaccess.Mark, [][]byte, []bool) error {
	return nil
}
func (t *benchCascadeTable) Follow(_ context.Context, c *tableaccess.Changes, _ *ForeignKey, action ast.ReferentialAction, key, child, parent []byte) error {
	if t.onFollow != nil {
		fn := t.onFollow
		t.onFollow = nil
		fn()
	}
	if action == ast.ReferentialCascade && parent == nil {
		c.Delete(key, child)
		return nil
	}
	c.Update(key, child, key, child)
	return nil
}
func (t *benchCascadeTable) Triggers() (statement, row, rewrites bool) { return false, false, false }
func (t *benchCascadeTable) Statement(context.Context, bool) (bool, error) {
	return false, nil
}
func (t *benchCascadeTable) Row(context.Context, []byte, []byte) error { return nil }
func (t *benchCascadeTable) Close()                                    {}

func (e *benchFKEngine) Cascaded(context.Context, string, ast.TriggerEvent) (Cascaded, bool, error) {
	return &e.table, false, nil
}

func makeBenchFKEngine(onDelete, onUpdate ast.ReferentialAction, nChildren int) *benchFKEngine {
	fk := &ForeignKey{
		Reference:   tableaccess.Reference{Child: "k", Parent: "p", ChildColumns: []string{"p"}, ParentColumns: []string{"id"}},
		Name:        "k_p_fkey",
		ChildPaths:  []string{"/p"},
		ParentPaths: []string{"/id"},
		OnDelete:    onDelete,
		OnUpdate:    onUpdate,
	}
	e := &benchFKEngine{
		declared:  []*ForeignKey{fk},
		referring: []*ForeignKey{fk},
	}
	for i := range nChildren {
		row := fmt.Sprintf(`{"id":%d,"p":%d,"pad":"0123456789abcdef"}`, i, i)
		e.children.AppendString(fmt.Sprintf("%08d", i), []byte(row))
	}
	return e
}

func makeParentChanges(n int, del bool) tableaccess.Changes {
	var c tableaccess.Changes
	for i := range n {
		k := fmt.Appendf(nil, "%08d", i)
		doc := fmt.Appendf(nil, `{"id":%d,"pad":"0123456789abcdef"}`, i)
		if del {
			c.Delete(k, doc)
		} else {
			c.Insert(k, doc)
		}
	}
	return c
}

func makeChildChanges(n int) tableaccess.Changes {
	var c tableaccess.Changes
	for i := range n {
		k := fmt.Appendf(nil, "%08d", i)
		doc := fmt.Appendf(nil, `{"id":%d,"p":%d,"pad":"0123456789abcdef"}`, i, i)
		c.Insert(k, doc)
	}
	return c
}

// TestForeignKeysNoActionAndCascadeGCPause measures resident RAM and runtime.GC()
// mark pause when 65,536 parent rows with NO ACTION keys or CASCADE children are queued.
func TestForeignKeysGCPause(t *testing.T) {
	if testing.Short() {
		t.Skip("short mode")
	}
	const n = 65536
	t.Logf("sizes: cascadeRow=%d childRow=%d cascadeRun=%d", unsafe.Sizeof(cascadeRow{}), unsafe.Sizeof(childRow{}), unsafe.Sizeof(cascadeRun{}))

	ctx := context.Background()

	// Case 1: NO ACTION parent insert populating f.fresh with 65,536 keys.
	{
		e := makeBenchFKEngine(ast.ReferentialNoAction, ast.ReferentialNoAction, 0)
		c := makeParentChanges(n, false)
		f := new(ForeignKeys)
		f.Engine, f.Table = e, "p"
		if err := f.Changed(ctx, &c); err != nil {
			t.Fatal(err)
		}
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		pauses := make([]time.Duration, 7)
		for i := range pauses {
			start := time.Now()
			runtime.GC()
			pauses[i] = time.Since(start)
		}
		slices.Sort(pauses)
		t.Logf("noaction_fresh n=%d heapAlloc=%d heapObjects=%d gcMin=%v gcMed=%v gcMax=%v",
			n, ms.HeapAlloc, ms.HeapObjects, pauses[0], pauses[len(pauses)/2], pauses[len(pauses)-1])
		f.Close()
	}

	// Case 2: CASCADE parent delete queueing 65,536 rows in f.rows + f.position + f.children.
	{
		e := makeBenchFKEngine(ast.ReferentialCascade, ast.ReferentialNoAction, n)
		c := makeParentChanges(n, true)
		f := new(ForeignKeys)
		f.Engine, f.Table = e, "p"
		if err := f.Changed(ctx, &c); err != nil {
			t.Fatal(err)
		}
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		pauses := make([]time.Duration, 7)
		for i := range pauses {
			start := time.Now()
			runtime.GC()
			pauses[i] = time.Since(start)
		}
		slices.Sort(pauses)
		t.Logf("cascade_rows n=%d heapAlloc=%d heapObjects=%d gcMin=%v gcMed=%v gcMax=%v",
			n, ms.HeapAlloc, ms.HeapObjects, pauses[0], pauses[len(pauses)/2], pauses[len(pauses)-1])
		e.table.onFollow = func() {
			runtime.GC()
			var ms2 runtime.MemStats
			runtime.ReadMemStats(&ms2)
			p2 := make([]time.Duration, 7)
			for i := range p2 {
				start := time.Now()
				runtime.GC()
				p2[i] = time.Since(start)
			}
			slices.Sort(p2)
			t.Logf("cascade_full_live n=%d heapAlloc=%d heapObjects=%d gcMin=%v gcMed=%v gcMax=%v",
				n, ms2.HeapAlloc, ms2.HeapObjects, p2[0], p2[len(p2)/2], p2[len(p2)-1])
		}
		if err := f.Done(ctx); err != nil {
			t.Fatal(err)
		}
		f.Close()
	}
}

func BenchmarkForeignKeysNoActionFresh(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("rows=%d", n), func(b *testing.B) {
			ctx := context.Background()
			e := makeBenchFKEngine(ast.ReferentialNoAction, ast.ReferentialNoAction, 0)
			c := makeParentChanges(n, false)
			f := new(ForeignKeys)
			// Warm once.
			f.Engine, f.Table = e, "p"
			if err := f.Changed(ctx, &c); err != nil {
				b.Fatal(err)
			}
			if err := f.Done(ctx); err != nil {
				b.Fatal(err)
			}
			f.Close()

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				f.Engine, f.Table = e, "p"
				if err := f.Changed(ctx, &c); err != nil {
					b.Fatal(err)
				}
				if err := f.Done(ctx); err != nil {
					b.Fatal(err)
				}
				f.Close()
			}
		})
	}
}

func BenchmarkForeignKeysCascadeDelete(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("rows=%d", n), func(b *testing.B) {
			ctx := context.Background()
			e := makeBenchFKEngine(ast.ReferentialCascade, ast.ReferentialNoAction, n)
			c := makeParentChanges(n, true)
			f := new(ForeignKeys)
			// Warm once.
			f.Engine, f.Table = e, "p"
			if err := f.Changed(ctx, &c); err != nil {
				b.Fatal(err)
			}
			if err := f.Done(ctx); err != nil {
				b.Fatal(err)
			}
			f.Close()

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				f.Engine, f.Table = e, "p"
				if err := f.Changed(ctx, &c); err != nil {
					b.Fatal(err)
				}
				if err := f.Done(ctx); err != nil {
					b.Fatal(err)
				}
				f.Close()
			}
		})
	}
}

func BenchmarkForeignKeysCheckParents(b *testing.B) {
	for _, n := range []int{100, 1000} {
		b.Run(fmt.Sprintf("rows=%d", n), func(b *testing.B) {
			ctx := context.Background()
			e := makeBenchFKEngine(ast.ReferentialNoAction, ast.ReferentialNoAction, 0)
			c := makeChildChanges(n)
			f := new(ForeignKeys)
			f.Engine, f.Table = e, "k"
			if err := f.Changed(ctx, &c); err != nil {
				b.Fatal(err)
			}
			f.Close()

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				f.Engine, f.Table = e, "k"
				if err := f.Changed(ctx, &c); err != nil {
					b.Fatal(err)
				}
				f.Close()
			}
		})
	}
}

type noopAfter struct{}

func (noopAfter) Changed(context.Context, *tableaccess.Changes) error { return nil }
func (noopAfter) Done(context.Context) error                          { return nil }

func BenchmarkLogReplay(b *testing.B) {
	for _, n := range []int{100, 1000} {
		b.Run(fmt.Sprintf("rows=%d", n), func(b *testing.B) {
			ctx := context.Background()
			c := makeChildChanges(n)
			log := &Log{Readers: []After{noopAfter{}}}
			if err := log.Changed(ctx, &c); err != nil {
				b.Fatal(err)
			}
			if err := log.Done(ctx); err != nil {
				b.Fatal(err)
			}
			_ = log.Close()

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := log.Changed(ctx, &c); err != nil {
					b.Fatal(err)
				}
				if err := log.Done(ctx); err != nil {
					b.Fatal(err)
				}
				_ = log.Close()
			}
		})
	}
}

func BenchmarkUpsertBatch(b *testing.B) {
	for _, rows := range []int{1, 100, 1000} {
		b.Run(fmt.Sprintf("rows=%d", rows), func(b *testing.B) {
			table := &stillTable{}
			table.seed = maphash.MakeSeed()
			src := &split{}
			for i := range rows {
				doc := fmt.Appendf(nil, "%d,%d", i, 1000+i)
				id, _ := fields(doc)
				src.ids, src.docs = append(src.ids, id), append(src.docs, doc)
			}
			u := &Upsert{Rows: src, Table: table, Writer: table, Action: keepExcluded{}}
			var w Write
			to := Target{Txn: stillTxn{}, Writer: table}
			ctx := context.Background()
			if _, err := w.Run(ctx, u, to); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := w.Run(ctx, u, to); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkUpdateDelete(b *testing.B) {
	const n = 1000
	table, keys := targetTable(n, 32)
	ctx := context.Background()

	b.Run("update_1000", func(b *testing.B) {
		var u Update
		var w Write
		var keep keepUpdater
		to := Target{Txn: &discard{}, Writer: &discard{}, Rules: &u}
		run := func() {
			u.Select(Rows{Reader: table, Keys: keys, Gone: errGone})
			u.Table = &keep
			if _, err := w.Run(ctx, &u, to); err != nil {
				b.Fatal(err)
			}
			u.End()
		}
		run()
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			run()
		}
	})

	b.Run("delete_1000", func(b *testing.B) {
		var d Delete
		var w Write
		to := Target{Txn: &discard{}, Writer: &discard{}}
		run := func() {
			d.Select(Rows{Reader: table, Keys: keys, Gone: errGone})
			if _, err := w.Run(ctx, &d, to); err != nil {
				b.Fatal(err)
			}
			d.End()
		}
		run()
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			run()
		}
	})
}

type keepUpdater struct{}

func (*keepUpdater) UpdateRow(_ context.Context, _ int, key, old []byte) ([]byte, []byte, error) {
	return key, old, nil
}
func (*keepUpdater) Reset() {}

func typeHasPointer(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.Slice, reflect.String, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface:
		return true
	case reflect.Array:
		return typeHasPointer(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if typeHasPointer(t.Field(i).Type) {
				return true
			}
		}
	}
	return false
}

func TestForeignKeysPointerFreeTypes(t *testing.T) {
	for _, v := range []any{rowSpan{}, cascadeRow{}, childRow{}, cascadeRun{}, byteEntry{}} {
		typ := reflect.TypeOf(v)
		if typeHasPointer(typ) {
			t.Fatalf("%s contains Go pointers", typ.Name())
		}
	}
}

func TestByteTableSemantics(t *testing.T) {
	var bt byteTable
	if _, ok := bt.get([]byte("x")); ok {
		t.Fatal("empty get hit")
	}
	bt.add([]byte{})
	if _, ok := bt.get([]byte{}); !ok {
		t.Fatal("empty key missing after add")
	}
	bt.add([]byte{})
	if bt.len() != 1 {
		t.Fatalf("duplicate add grew len to %d", bt.len())
	}
	for i := range 200 {
		k := fmt.Appendf(nil, "k%04d", i)
		bt.set(k, int32(i))
	}
	for i := range 200 {
		k := fmt.Appendf(nil, "k%04d", i)
		bt.set(k, int32(i*3))
	}
	if bt.len() != 201 {
		t.Fatalf("len=%d, want 201", bt.len())
	}
	for i := range 200 {
		k := fmt.Appendf(nil, "k%04d", i)
		if v, ok := bt.get(k); !ok || v != int32(i*3) {
			t.Fatalf("get(%s) = (%d, %v), want (%d, true)", k, v, ok, i*3)
		}
	}
	if _, ok := bt.get([]byte("missing")); ok {
		t.Fatal("missing key hit")
	}
	bt.reset()
	if bt.len() != 0 {
		t.Fatalf("len after reset=%d", bt.len())
	}
	if _, ok := bt.get([]byte("k0000")); ok {
		t.Fatal("key hit after reset")
	}
	bt.release()
	if bt.len() != 0 {
		t.Fatalf("len after release=%d", bt.len())
	}
}

func TestStmtZeroAllocs(t *testing.T) {
	ctx := context.Background()

	check := func(name string, run func()) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			run()
			if n := testing.AllocsPerRun(50, run); n != 0 {
				t.Fatalf("%s allocated %.2f times per run, want 0", name, n)
			}
		})
	}

	for _, rows := range []int{10, 100, 1000} {
		e := makeBenchFKEngine(ast.ReferentialNoAction, ast.ReferentialNoAction, 0)
		c := makeParentChanges(rows, false)
		f := new(ForeignKeys)
		check(fmt.Sprintf("fk_noaction_fresh_%d", rows), func() {
			f.Engine, f.Table = e, "p"
			if err := f.Changed(ctx, &c); err != nil {
				t.Fatal(err)
			}
			if err := f.Done(ctx); err != nil {
				t.Fatal(err)
			}
			f.Close()
		})
	}

	for _, rows := range []int{10, 100} {
		e := makeBenchFKEngine(ast.ReferentialCascade, ast.ReferentialNoAction, rows)
		c := makeParentChanges(rows, true)
		f := new(ForeignKeys)
		check(fmt.Sprintf("fk_cascade_delete_%d", rows), func() {
			f.Engine, f.Table = e, "p"
			if err := f.Changed(ctx, &c); err != nil {
				t.Fatal(err)
			}
			if err := f.Done(ctx); err != nil {
				t.Fatal(err)
			}
			f.Close()
		})
	}

	{
		c := makeChildChanges(100)
		log := &Log{Readers: []After{noopAfter{}}}
		check("log_replay_100", func() {
			if err := log.Changed(ctx, &c); err != nil {
				t.Fatal(err)
			}
			if err := log.Done(ctx); err != nil {
				t.Fatal(err)
			}
			_ = log.Close()
		})
	}

	{
		e := makeBenchFKEngine(ast.ReferentialNoAction, ast.ReferentialNoAction, 0)
		c := makeChildChanges(10)
		f := new(ForeignKeys)
		check("fk_check_parents_10", func() {
			f.Engine, f.Table = e, "k"
			if err := f.Changed(ctx, &c); err != nil {
				t.Fatal(err)
			}
			f.Close()
		})
	}

	{
		table, keys := targetTable(100, 32)
		var u Update
		var w Write
		var keep keepUpdater
		to := Target{Txn: &discard{}, Writer: &discard{}, Rules: &u}
		check("update_100", func() {
			u.Select(Rows{Reader: table, Keys: keys, Gone: errGone})
			u.Table = &keep
			if _, err := w.Run(ctx, &u, to); err != nil {
				t.Fatal(err)
			}
			u.End()
		})
	}

	{
		table, keys := targetTable(100, 32)
		var d Delete
		var w Write
		to := Target{Txn: &discard{}, Writer: &discard{}}
		check("delete_100", func() {
			d.Select(Rows{Reader: table, Keys: keys, Gone: errGone})
			if _, err := w.Run(ctx, &d, to); err != nil {
				t.Fatal(err)
			}
			d.End()
		})
	}
}
