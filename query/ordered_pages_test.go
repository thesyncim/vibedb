package query

import (
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/store"
)

func TestOrderedPages(t *testing.T) {
	for _, tc := range []struct {
		name, tail   string
		spill, early bool
	}{
		{"window", "LIMIT ? OFFSET ?", false, false},
		{"runs", "", true, false},
		{"topKRuns", "LIMIT ? OFFSET ?", true, false},
		{"abandon", "", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			var e Exec
			defer e.Release()
			if tc.spill {
				e.Options.IntermediateBytes = 2048
				if tc.name == "topKRuns" {
					// With compact pointer-free rows, LIMIT 13 OFFSET 9 fits
					// inside 2 KiB; use 512 B so the spilled top-K merge runs.
					e.Options.IntermediateBytes = 512
				}
			}
			e.Options.SpillDirectory = dir
			var pages OrderedPages
			defer pages.Close()
			st, err := PrepareStatement("SELECT id FROM msgs WHERE id >= 1 ORDER BY k DESC NULLS LAST, b ASC " + tc.tail)
			if err != nil {
				t.Fatal(err)
			}
			var args []any
			if tc.tail != "" {
				args = []any{int64(13), int64(9)}
			}
			var all, seg store.Segment
			for i := range 501 {
				k := fmt.Sprint(i % 9)
				if i%4 == 0 {
					k = "null"
				}
				doc := []byte(fmt.Sprintf(`{"id":%d,"k":%s,"b":"a%d"}`, i, k, i%5))
				if _, err := seg.Append(doc); err != nil {
					t.Fatal(err)
				}
				if _, err := all.Append(doc); err != nil {
					t.Fatal(err)
				}
				if seg.Len() == 7 || i == 500 {
					if err := pages.Add(st, &e, &seg, args); err != nil {
						t.Fatal(err)
					}
					seg.Reset()
				}
			}
			if tc.spill != (len(pages.runs) > 0) {
				t.Fatalf("runs=%d", len(pages.runs))
			}
			var got, want []string
			for {
				c, ok, err := pages.Next(&e, 4)
				if err != nil {
					t.Fatal(err)
				}
				if !ok {
					break
				}
				for c.Next() {
					got = append(got, string(c.Cell(0).JSON()))
				}
				if tc.early {
					break
				}
			}
			if err := pages.Close(); err != nil {
				t.Fatal(err)
			}
			if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
				t.Fatalf("temporary files %v, %v", files, err)
			}
			if tc.early {
				return
			}
			_, c, err := st.Run(FromSegment(&all), args)
			if err != nil {
				t.Fatal(err)
			}
			for c.Next() {
				want = append(want, string(c.Cell(0).JSON()))
			}
			if !slices.Equal(got, want) || len(want) == 0 {
				t.Fatalf("got %v, want %v", got, want)
			}
		})
	}
}

func TestOrderedPagesFailures(t *testing.T) {
	var seg store.Segment
	for i := range 10 {
		if _, err := seg.Append([]byte(fmt.Sprintf(`{"id":%d}`, i))); err != nil {
			t.Fatal(err)
		}
	}
	st, err := PrepareStatement("SELECT id FROM msgs ORDER BY id DESC")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		want error
	}{{"quota", ErrSpillBudget}, {"result", ErrResultBudget}, {"cancel", ErrCanceled}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			var flag CancelFlag
			e := Exec{Options: ExecOptions{SpillDirectory: dir, IntermediateBytes: 64, ResultRows: 5, Cancel: &flag}}
			defer e.Release()
			if tc.want == ErrSpillBudget {
				e.Options.SpillBytes = 1
			}
			var pages OrderedPages
			err := pages.Add(st, &e, &seg, nil)
			if err == nil {
				_, ok, firstErr := pages.Next(&e, 4)
				if firstErr != nil || !ok {
					t.Fatalf("first page %t %v", ok, firstErr)
				}
				if tc.want == ErrCanceled {
					flag.Cancel()
				}
				_, _, err = pages.Next(&e, 4)
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			if err := pages.Close(); err != nil {
				t.Fatal(err)
			}
			if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
				t.Fatalf("temporary files %v, %v", files, err)
			}
		})
	}
}

func newOrderReuseFixture(t testing.TB) func() {
	t.Helper()
	st, err := PrepareStatement("SELECT id FROM msgs ORDER BY id DESC LIMIT 10")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Release)
	var e Exec
	t.Cleanup(e.Release)
	var pages OrderedPages
	var seg store.Segment
	for i := range 32 {
		if _, err := seg.Append([]byte(fmt.Sprintf(`{"id":%d}`, i))); err != nil {
			t.Fatal(err)
		}
	}
	return func() {
		for range 8 {
			if err := pages.Add(st, &e, &seg, nil); err != nil {
				t.Fatal(err)
			}
		}
		c, ok, err := pages.Next(&e, 32)
		if !ok || err != nil {
			t.Fatal(err)
		}
		n := 0
		for c.Next() {
			x, ok := c.Cell(0).Float64()
			if !ok || x != float64(31-n/8) {
				t.Fatalf("invalid result %d: %v", n, x)
			}
			n++
		}
		if n != 10 {
			t.Fatal(n)
		}
		if err := pages.ResetForReuse(64 << 10); err != nil {
			t.Fatal(err)
		}
	}
}

func TestOrderedPagesReuse(t *testing.T) {
	run := newOrderReuseFixture(t)
	for range 4 {
		run()
	}
	if n := alloctest.PerRun(100, run); n != 0 {
		t.Fatalf("warm sort allocations %v", n)
	}
}

func BenchmarkOrderedPagesReuse(b *testing.B) {
	run := newOrderReuseFixture(b)
	for range 4 {
		run()
	}
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
}

func TestOrderedPagesReuseCapacity(t *testing.T) {
	// Even a zero-length slice may retain old page pointers beyond its end.
	v := scalar{raw: []byte("payload")}
	heads := []scalar{v, v}
	rows := []fileRow{{values: heads}}
	pages := OrderedPages{
		desc: []orderedRowDesc{{off: 1, lenAndKey: 2, ordinal: 3}},
		data: make([]byte, 0, 128), spareData: make([]byte, 0, 128),
		buf: []scalar{v}, rows: rows[:0],
		arena: fileArena{heads: heads[:0], bytes: make([]byte, 0, 128)},
		spare: fileArena{heads: []scalar{v}, bytes: make([]byte, 0, 128)},
	}
	if err := pages.ResetForReuse(4096); err != nil {
		t.Fatal(err)
	}
	if rows[0].values != nil || heads[1].raw != nil || pages.spare.heads[:1][0].raw != nil || pages.buf[:1][0].raw != nil {
		t.Fatal("retained pointers from previous sort")
	}
	if len(pages.desc) != 0 || cap(pages.data) < 128 || cap(pages.spareData) < 128 {
		t.Fatal("lost reusable slab capacity")
	}
	if err := pages.ResetForReuse(255); err != nil {
		t.Fatal(err)
	}
	if pages.desc != nil || pages.data != nil || pages.spareData != nil || pages.buf != nil || pages.rows != nil || pages.arena.bytes != nil || pages.spare.bytes != nil || pages.arena.heads != nil || pages.spare.heads != nil {
		t.Fatal("retained oversized buffers")
	}
}

func TestOrderedPagesSharedScratch(t *testing.T) {
	old := sharedSort.Swap(nil)
	defer sharedSort.Store(old)
	v := scalar{raw: []byte("sensitive")}
	bytes := make([]byte, 128<<10)
	bytes[len(bytes)-1] = 1
	slabBytes := make([]byte, 64<<10)
	slabBytes[len(slabBytes)-1] = 7
	pages := OrderedPages{
		desc: []orderedRowDesc{{off: 5, lenAndKey: 9, ordinal: 11}}, data: slabBytes,
		rows: []fileRow{{values: []scalar{v}}}, arena: fileArena{heads: []scalar{v}, bytes: bytes}, statement: &Statement{},
	}
	if err := pages.ResetForReuse(64 << 10); err != nil {
		t.Fatal(err)
	}
	if pages.arena.bytes != nil || pages.rows != nil || pages.data != nil || pages.desc != nil || !pages.shared {
		t.Fatal("oversized sort retained by plan")
	}
	pages.borrowScratch()
	if pages.carrier == nil || pages.arena.bytes[:cap(bytes)][len(bytes)-1] != 0 || pages.data[:cap(slabBytes)][len(slabBytes)-1] != 0 || pages.desc[:1][0].ordinal != 0 || pages.arena.heads[:1][0].raw != nil || pages.rows[:1][0].values != nil {
		t.Fatal("scratch did not clear payload and pointers")
	}
	var other OrderedPages
	other.borrowScratch()
	if other.carrier != nil {
		t.Fatal("scratch borrowed twice")
	}
	pages.arena.bytes = make([]byte, sharedSortBytes+1)
	if err := pages.ResetForReuse(64 << 10); err != nil {
		t.Fatal(err)
	}
	if sharedSort.Load() != nil || pages.carrier != nil || pages.shared {
		t.Fatal("scratch over global bound")
	}
}

func makeOrderedPagesDataset(t testing.TB, rows, batch int) []*store.Segment {
	t.Helper()
	var segs []*store.Segment
	seg := &store.Segment{}
	for i := range rows {
		score := int((uint64(i) * 2654435761) & 0xfffff)
		k := fmt.Sprintf(`%d`, score)
		if i%17 == 0 {
			k = "null"
		}
		doc := fmt.Sprintf(`{"id":%d,"name":"row_%06d","grp":"g%02d","score":%s,"note":"payload-%d"}`,
			i, (i*97)%rows, i%32, k, i%1000)
		if _, err := seg.Append([]byte(doc)); err != nil {
			t.Fatal(err)
		}
		if seg.Len() == batch || i == rows-1 {
			segs = append(segs, seg)
			seg = &store.Segment{}
		}
	}
	return segs
}

func TestOrderedPagesGCPause(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping GC pause measurement in short mode")
	}
	const numRows = 65536
	st, err := PrepareStatement("SELECT id, name, grp, score, note FROM msgs ORDER BY score DESC NULLS LAST, name ASC")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Release()
	var e Exec
	e.Options.IntermediateBytes = 256 << 20
	defer e.Release()
	segs := makeOrderedPagesDataset(t, numRows, 256)
	var pages OrderedPages
	defer pages.Close()
	for i := range segs {
		if err := pages.Add(st, &e, segs[i], nil); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			// Keep all rows resident in memory so the GC pause probe measures
			// the in-memory sort buffer rather than spilled runs.
			pages.target = 256 << 20
		}
	}
	if len(pages.runs) != 0 {
		t.Fatalf("unexpected spill: %d runs", len(pages.runs))
	}
	// Measure resident heap overhead and GC mark pause with all rows live.
	runtime.GC()
	var after runtime.MemStats
	var pauses [5]time.Duration
	for i := range pauses {
		start := time.Now()
		runtime.GC()
		pauses[i] = time.Since(start)
	}
	runtime.ReadMemStats(&after)
	slices.Sort(pauses[:])
	median := pauses[len(pauses)/2]
	t.Logf("resident=%d rows runs=%d alloc=%dB heapObjects=%d bytesPerRow=%d slabData=%dB slabDesc=%dB rowsLen=%d arenaHeadsLen=%d medianGC=%v minGC=%v maxGC=%v",
		numRows, len(pages.runs), after.HeapAlloc, after.HeapObjects, pages.bytes/numRows, len(pages.data), len(pages.desc)*orderedRowDescBytes, len(pages.rows), len(pages.arena.heads), median, pauses[0], pauses[len(pauses)-1])
	runtime.KeepAlive(&pages)
	runtime.KeepAlive(segs)
	c, ok, err := pages.Next(&e, 16)
	if err != nil || !ok {
		t.Fatalf("next failed: ok=%v err=%v", ok, err)
	}
	n := 0
	for c.Next() {
		n++
	}
	if n != 16 {
		t.Fatalf("got %d rows, want 16", n)
	}
}

func benchmarkOrderedPages(b *testing.B, query string, numRows int) {
	st, err := PrepareStatement(query)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(st.Release)
	var e Exec
	e.Options.IntermediateBytes = 64 << 20
	b.Cleanup(e.Release)
	segs := makeOrderedPagesDataset(b, numRows, 256)
	var pages OrderedPages
	b.Cleanup(func() { _ = pages.Close() })
	run := func() {
		for i := range segs {
			if err := pages.Add(st, &e, segs[i], nil); err != nil {
				b.Fatal(err)
			}
			if i == 0 {
				pages.target = 64 << 20
			}
		}
		for {
			c, ok, err := pages.Next(&e, 256)
			if err != nil {
				b.Fatal(err)
			}
			if !ok {
				break
			}
			for c.Next() {
			}
		}
		if err := pages.ResetForReuse(64 << 20); err != nil {
			b.Fatal(err)
		}
	}
	for range 3 {
		run()
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		run()
	}
}

func BenchmarkOrderedPagesSort(b *testing.B) {
	benchmarkOrderedPages(b, "SELECT id, name, grp, score, note FROM msgs ORDER BY score DESC NULLS LAST, name ASC", 16384)
}

func BenchmarkOrderedPagesTopN(b *testing.B) {
	benchmarkOrderedPages(b, "SELECT id, name, grp, score, note FROM msgs ORDER BY score DESC NULLS LAST, name ASC LIMIT 100", 16384)
}

func TestOrderedPagesSlabKindsAndSpill(t *testing.T) {
	docs := []string{
		`{"id":1,"k":null,"s":"a","c":[1,2]}`,
		`{"id":2,"s":"b"}`,
		`{"id":3,"k":false,"s":"c\"d\ne","c":{"x":1}}`,
		`{"id":4,"k":true,"s":"éclair","c":[1,3]}`,
		`{"id":5,"k":0,"s":"","c":[]}`,
		`{"id":6,"k":-0,"s":"z","c":{}}`,
		`{"id":7,"k":1,"s":"1","c":[0]}`,
		`{"id":8,"k":1.0,"s":"a","c":[1,2]}`,
		`{"id":9,"k":1e0,"s":"a","c":[1,2]}`,
		fmt.Sprintf(`{"id":10,"k":%d,"s":"max","c":null}`, int64(math.MaxInt64)),
		fmt.Sprintf(`{"id":11,"k":%d,"s":"min","c":null}`, int64(math.MinInt64)),
		`{"id":12,"k":1.25,"s":"dec","c":[1]}`,
		`{"id":13,"k":9007199254740992,"s":"p53a"}`,
		`{"id":14,"k":9007199254740993,"s":"p53b"}`,
		`{"id":15,"k":1e30,"s":"big"}`,
		`{"id":16,"k":-1e30,"s":"negbig"}`,
	}
	var all store.Segment
	var segs []*store.Segment
	seg := &store.Segment{}
	for i := range 80 {
		doc := docs[i%len(docs)]
		if _, err := all.Append([]byte(doc)); err != nil {
			t.Fatal(err)
		}
		if _, err := seg.Append([]byte(doc)); err != nil {
			t.Fatal(err)
		}
		if seg.Len() == 5 || i == 79 {
			segs = append(segs, seg)
			seg = &store.Segment{}
		}
	}
	for _, tc := range []struct {
		name  string
		sql   string
		spill bool
	}{
		{"asc_nulls_last", "SELECT id, k, s, c FROM msgs ORDER BY k ASC NULLS LAST, s ASC, id ASC", false},
		{"desc_nulls_first", "SELECT id, k, s, c FROM msgs ORDER BY k DESC NULLS FIRST, s DESC, id ASC", false},
		{"desc_nulls_last_limit", "SELECT id, k, s, c FROM msgs ORDER BY k DESC NULLS LAST, s ASC LIMIT 23 OFFSET 7", false},
		{"spill_all", "SELECT id, k, s, c FROM msgs ORDER BY k ASC NULLS FIRST, s DESC, c ASC", true},
		{"spill_limit", "SELECT id, k, s, c FROM msgs ORDER BY k DESC NULLS LAST, s ASC LIMIT 19 OFFSET 5", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Release()
			var e Exec
			defer e.Release()
			if tc.spill {
				e.Options.IntermediateBytes = 512
				e.Options.SpillDirectory = t.TempDir()
			}
			var pages OrderedPages
			defer pages.Close()
			for i := range segs {
				if err := pages.Add(st, &e, segs[i], nil); err != nil {
					t.Fatal(err)
				}
			}
			if tc.spill != (len(pages.runs) > 0) {
				t.Fatalf("runs=%d, want spill=%v", len(pages.runs), tc.spill)
			}
			var got []string
			for {
				c, ok, err := pages.Next(&e, 7)
				if err != nil {
					t.Fatal(err)
				}
				if !ok {
					break
				}
				for c.Next() {
					row := fmt.Sprintf("%s|%s|%s|%s",
						string(c.Cell(0).JSON()),
						string(c.Cell(1).JSON()),
						string(c.Cell(2).JSON()),
						string(c.Cell(3).JSON()))
					got = append(got, row)
				}
			}
			_, wantCur, err := st.Run(FromSegment(&all), nil)
			if err != nil {
				t.Fatal(err)
			}
			var want []string
			for wantCur.Next() {
				row := fmt.Sprintf("%s|%s|%s|%s",
					string(wantCur.Cell(0).JSON()),
					string(wantCur.Cell(1).JSON()),
					string(wantCur.Cell(2).JSON()),
					string(wantCur.Cell(3).JSON()))
				want = append(want, row)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("mismatch:\ngot  (%d): %v\nwant (%d): %v", len(got), got, len(want), want)
			}
		})
	}
}

func hasPointer(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Slice, reflect.String:
		return true
	case reflect.Array:
		return hasPointer(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if hasPointer(t.Field(i).Type) {
				return true
			}
		}
	}
	return false
}

func TestPointerFreeSlabsZeroAllocs(t *testing.T) {
	if hasPointer(reflect.TypeFor[orderedRowDesc]()) {
		t.Fatal("orderedRowDesc must contain zero Go pointers")
	}
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"full_sort", "SELECT id, name, grp, score, note FROM msgs ORDER BY score DESC NULLS LAST, name ASC"},
		{"top_n", "SELECT id, name, grp, score, note FROM msgs ORDER BY score DESC NULLS LAST, name ASC LIMIT 32"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Release()
			var e Exec
			e.Options.IntermediateBytes = 16 << 20
			defer e.Release()
			segs := makeOrderedPagesDataset(t, 1024, 128)
			var pages OrderedPages
			defer pages.Close()
			run := func() {
				for i := range segs {
					if err := pages.Add(st, &e, segs[i], nil); err != nil {
						t.Fatal(err)
					}
				}
				for {
					c, ok, err := pages.Next(&e, 128)
					if err != nil {
						t.Fatal(err)
					}
					if !ok {
						break
					}
					for c.Next() {
					}
				}
				if err := pages.ResetForReuse(16 << 20); err != nil {
					t.Fatal(err)
				}
			}
			for range 4 {
				run()
			}
			if n := alloctest.PerRun(20, run); n != 0 {
				t.Fatalf("warm %s allocations %v, want 0", tc.name, n)
			}
		})
	}
}
