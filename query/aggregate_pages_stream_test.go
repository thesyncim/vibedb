package query

import (
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/internal/benchalloc"
	"github.com/thesyncim/vibedb/store"
)

func TestAggregatePagesStream(t *testing.T) {
	for _, n := range []int64{0, 8 << 10, 4 << 10, 32 << 10} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			s, err := PrepareStatement("SELECT g,COUNT(*),SUM(n),AVG(n),MIN(n),MAX(n) FROM docs GROUP BY g HAVING COUNT(*)>1")
			if err != nil {
				t.Fatal(err)
			}
			defer s.Release()
			var e, ref Exec
			defer e.Release()
			defer ref.Release()
			e.Options.IntermediateBytes = n
			dir := t.TempDir()
			if n == 8<<10 {
				e.Options.SpillDirectory = dir
			} else {
				for _, key := range []string{"TMPDIR", "TMP", "TEMP"} {
					t.Setenv(key, dir)
				}
			}
			var input, seg store.Segment
			var a AggregatePages
			a.EnableGroupSpill()
			defer a.Close()
			for i := range 340 {
				doc := []byte(fmt.Sprintf(`{"g":"key%d","n":%d.1234567890123456789}`, (i*31)%201, i))
				if _, err = input.Append(doc); err != nil {
					t.Fatal(err)
				}
				if _, err = seg.Append(doc); err != nil {
					t.Fatal(err)
				}
				if seg.Len() == 17 {
					if err = a.Add(s, &e, &seg, nil); err != nil {
						t.Fatal(err)
					}
					seg.Reset()
				}
			}
			want, err := s.RunInto(&ref, FromSegment(&input), nil)
			if err != nil {
				t.Fatal(err)
			}
			seen := 0
			for {
				got, ok, err := a.Next(s, &e, &seg, nil, 9)
				if err != nil {
					t.Fatal(err)
				}
				if !ok {
					break
				}
				if e.Result.RowCount > 9 {
					t.Fatal("oversized page")
				}
				for got.Next() {
					if !want.Next() {
						t.Fatal("extra group")
					}
					for i := range s.Columns() {
						if v, w := string(got.Cell(i).JSON()), string(want.Cell(i).JSON()); v != w {
							t.Fatalf("row %d col %d got %q want %q", seen, i, v, w)
						}
					}
					seen++
				}
			}
			if want.Next() || seen != 139 {
				t.Fatalf("groups %d", seen)
			}
			if (e.Stats.SpillRuns != 0) != (n > 0) {
				t.Fatal(e.Stats)
			}
			if err = a.Close(); err != nil {
				t.Fatal(err)
			}
			if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
				t.Fatal(files, err)
			}
		})
	}
}

func TestAggregatePagesStreamBudget(t *testing.T) {
	s, err := PrepareStatement("SELECT g,COUNT(*) FROM docs GROUP BY g")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Release()
	var e Exec
	defer e.Release()
	var a AggregatePages
	defer a.Close()
	e.Options.ResultRows = 2
	a.EnableGroupSpill()
	seg := mustSegment(t, `{"g":1}`, `{"g":2}`, `{"g":3}`)
	if err = a.Add(s, &e, seg, nil); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := a.Next(s, &e, seg, nil, 2); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if _, _, err := a.Next(s, &e, seg, nil, 2); !errors.Is(err, ErrResultBudget) {
		t.Fatal(err)
	}
}

func BenchmarkAggregatePagesStream(b *testing.B)     { benchmarkAggregatePagesStream(b, false) }
func BenchmarkAggregatePagesStreamWarm(b *testing.B) { benchmarkAggregatePagesStream(b, true) }
func benchmarkAggregatePagesStream(b *testing.B, warm bool) {
	for _, n := range []int{8, 1024, 4096} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			s, err := PrepareStatement("SELECT g,COUNT(*),SUM(n) FROM docs GROUP BY g")
			if err != nil {
				b.Fatal(err)
			}
			defer s.Release()
			var e Exec
			defer e.Release()
			var a AggregatePages
			if n == 4096 {
				e.Options.IntermediateBytes = 16 << 10
			}
			pages := make([]store.Segment, max(1024, n)/64)
			for i := range max(1024, n) {
				doc := []byte(fmt.Sprintf(`{"g":%d,"n":%d}`, i%n, i))
				if _, err := pages[i/64].Append(doc); err != nil {
					b.Fatal(err)
				}
			}
			benchalloc.Run(b, warm, func() {
				a.EnableGroupSpill()
				for i := range pages {
					if err := a.Add(s, &e, &pages[i], nil); err != nil {
						b.Fatal(err)
					}
				}
				count := 0
				for {
					c, ok, err := a.Next(s, &e, &pages[0], nil, 64)
					if err != nil {
						b.Fatal(err)
					}
					if !ok {
						break
					}
					for c.Next() {
						count++
					}
				}
				if n == 4096 && e.Stats.SpillRuns <= 64 {
					b.Fatal("expected multiple merge levels", e.Stats)
				}
				if count != n {
					b.Fatal(count)
				}
				if err := a.Close(); err != nil {
					b.Fatal(err)
				}
			})
		})
	}
}

func TestSpillManagerNamedRunOwnership(t *testing.T) {
	dir := t.TempDir()
	m := newSpillManager(dir, nil, nil, 0, nil, maxSpillFanIn+1, nil)

	defer m.cleanup()
	var runs []spillRun
	for i := 0; i <= maxSpillFanIn+1; i++ {
		f, err := m.create("group-*")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte{byte(i)}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		run, err := m.finish(f)
		if i == maxSpillFanIn+1 {
			if !errors.Is(err, ErrSpillBudget) {
				t.Fatal(err)
			}
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		runs = append(runs, run)
	}
	if m.files == nil || m.files.Len() == 0 || m.live != maxSpillFanIn+1 {
		t.Fatal(m.files, m.live)
	}
	if err := m.remove(runs[0]); err != nil || m.live != maxSpillFanIn {
		t.Fatal(err, m.live)
	}
	if _, err := m.cleanup(); err != nil {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatal(err, entries)
	}
}

func TestAggregatePagesStreamPackedQuota(t *testing.T) {
	s, err := PrepareStatement("SELECT g,COUNT(*) FROM docs GROUP BY g")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Release()
	var e Exec
	defer e.Release()
	var a AggregatePages
	defer a.Close()
	e.Options.IntermediateBytes = 2048
	e.Options.SpillBytes = 1
	a.EnableGroupSpill()
	var seg store.Segment
	for i := range 32 {
		if _, err := seg.Append([]byte(fmt.Sprintf(`{"g":%d}`, i))); err != nil {
			t.Fatal(err)
		}
	}
	if err = a.Add(s, &e, &seg, nil); !errors.Is(err, ErrSpillBudget) {
		t.Fatal(err)
	}
	if a.reader == nil || a.reader.manager.batch[0] == nil {
		t.Fatal("expected packed group runs")
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestAggregatePagesStreamOverlap(t *testing.T) {
	// Leave multiple group heaps live and advance them independently.
	// Every query has different keys even when the ordinal sort is identical.
	for id := range 4 {
		t.Run(fmt.Sprint(id), func(t *testing.T) {
			t.Parallel()
			s, err := PrepareStatement("SELECT g,COUNT(*) FROM docs GROUP BY g")
			if err != nil {
				t.Fatal(err)
			}
			defer s.Release()
			var e Exec
			defer e.Release()
			e.Options.IntermediateBytes = 8192
			var a AggregatePages
			defer a.Close()
			var seg store.Segment
			for i := range 97 {
				if _, err := seg.Append([]byte(fmt.Sprintf(`{"g":%d}`, id*100+i))); err != nil {
					t.Fatal(err)
				}
			}
			for range 3 {
				a.EnableGroupSpill()
				for range 2 {
					if err = a.Add(s, &e, &seg, nil); err != nil {
						t.Fatal(err)
					}
				}
				n := 0
				for {
					c, ok, err := a.Next(s, &e, &seg, nil, 5)
					if err != nil {
						t.Fatal(err)
					}
					if !ok {
						break
					}
					for c.Next() {
						key, _ := c.Cell(0).Int64()
						count, _ := c.Cell(1).Int64()
						if key != int64(id*100+n) || count != 2 {
							t.Fatal(n, key, count)
						}
						n++
					}
				}
				if n != 97 || e.Stats.SpillRuns == 0 {
					t.Fatal(n, e.Stats)
				}
				if err := a.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// Exercise multiple complete frontiers, a partial tail and duplicate keys
// across merge levels in both the group and ordinal sorts.
func TestAggregatePagesStreamDeepMerge(t *testing.T) {
	const n = 2061
	stmt, err := PrepareStatement("SELECT g,COUNT(*),SUM(n) FROM docs GROUP BY g")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	var e Exec
	defer e.Release()
	var a AggregatePages
	defer a.Close()
	e.Options.IntermediateBytes = 2048
	var pages [33]store.Segment
	for i := range n {
		if _, err := pages[i/64].Append([]byte(fmt.Sprintf(`{"g":%d,"n":%d}`, i, i))); err != nil {
			t.Fatal(err)
		}
	}
	for _, mode := range []string{"quota", "early", "drain"} {
		a.EnableGroupSpill()
		e.Options.SpillBytes = 0
		if mode == "quota" {
			e.Options.SpillBytes = 4000
		}
		for pass := 0; pass < 2 && err == nil; pass++ {
			for i := range pages {
				if err = a.Add(stmt, &e, &pages[i], nil); err != nil {
					break
				}
			}
		}
		if mode == "quota" {
			if !errors.Is(err, ErrSpillBudget) || a.reader.manager.batch[0].next == nil {
				t.Fatal("expected quota failure after promotion", err)
			}
			if err = a.Close(); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		count := 0
		for {
			c, ok, err := a.Next(stmt, &e, &pages[0], nil, 32)
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				break
			}
			for c.Next() {
				g, _ := c.Cell(0).Int64()
				total, _ := c.Cell(1).Int64()
				sum, _ := c.Cell(2).Int64()
				if g != int64(count) || total != 2 || sum != 2*g {
					t.Fatal(count, g, total, sum)
				}
				count++
			}
			if mode == "early" {
				break
			}
		}
		if mode == "drain" && count != n {
			t.Fatal(count)
		}
		for _, batch := range a.reader.manager.batch {
			if batch == nil || batch.next == nil || batch.next.next == nil {
				t.Fatal("expected at least three merge levels")
			}
		}
		if err = a.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPagedDistinctKeyOnly(t *testing.T) {
	s, err := PrepareStatement("SELECT DISTINCT g, n FROM docs")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Release()
	for _, budget := range []int64{0, 8 << 10} {
		t.Run(fmt.Sprint(budget), func(t *testing.T) {
			var e Exec
			defer e.Release()
			e.Options.IntermediateBytes = budget
			e.Options.SpillDirectory = t.TempDir()
			var a AggregatePages
			a.EnableGroupSpill()
			defer a.Close()
			var seg store.Segment
			for pass := 0; pass < 2; pass++ {
				for i := range 512 {
					if _, err := seg.Append([]byte(fmt.Sprintf(`{"g":"key%d","n":%d}`, i/2, i%2))); err != nil {
						t.Fatal(err)
					}
					if seg.Len() == 32 {
						if err := a.Add(s, &e, &seg, nil); err != nil {
							t.Fatal(err)
						}
						if len(a.grouped.arena.accs) != 0 || len(a.reader.manager.columns) != 0 {
							t.Fatal("key-only plan retained accumulators")
						}
						seg.Reset()
					}
				}
			}
			seen := 0
			for {
				c, ok, err := a.Next(s, &e, &seg, nil, 13)
				if err != nil {
					t.Fatal(err)
				}
				if !ok {
					break
				}
				for c.Next() {
					if string(c.Cell(0).JSON()) != fmt.Sprintf(`"key%d"`, seen/2) || string(c.Cell(1).JSON()) != fmt.Sprint(seen%2) {
						t.Fatalf("incorrect tuple at %d", seen)
					}
					seen++
				}
			}
			if seen != 512 || (e.Stats.SpillRuns > 0) != (budget != 0) {
				t.Fatalf("got %d tuples and %d runs", seen, e.Stats.SpillRuns)
			}
		})
	}
}

func TestOrderedDistinctPages(t *testing.T) {
	s, err := PrepareStatement("SELECT DISTINCT g, n FROM docs ORDER BY n DESC, g ASC")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Release()
	for _, budget := range []int64{0, 1024} {
		var e Exec
		e.Options.IntermediateBytes = budget
		e.Options.SpillDirectory = t.TempDir()
		var a AggregatePages
		a.EnableGroupSpill()
		var seg store.Segment
		for i := range 512 {
			if _, err := seg.Append([]byte(fmt.Sprintf(`{"g":%d,"n":%d}`, i/2%128, i%2))); err != nil {
				t.Fatal(err)
			}
			if seg.Len() == 32 {
				if err := a.Add(s, &e, &seg, nil); err != nil {
					t.Fatal(err)
				}
				seg.Reset()
			}
		}
		seen := 0
		for {
			c, ok, err := a.Next(s, &e, &seg, nil, 13)
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				break
			}
			for c.Next() {
				if string(c.Cell(0).JSON()) != fmt.Sprint(seen%128) || string(c.Cell(1).JSON()) != fmt.Sprint(1-seen/128) {
					t.Fatalf("budget %d row %d got %s %s", budget, seen, c.Cell(0).JSON(), c.Cell(1).JSON())
				}
				seen++
			}
		}
		if seen != 256 || (e.Stats.SpillRuns > 0) != (budget != 0) {
			t.Fatal(seen, e.Stats)
		}
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
		e.Release()
	}
}

func TestOrderedDistinctTieReuse(t *testing.T) {
	s, err := PrepareStatement("SELECT DISTINCT g, n FROM docs ORDER BY n DESC")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Release()
	var e Exec
	defer e.Release()
	var a AggregatePages
	defer a.Close()
	e.Options.SpillDirectory = t.TempDir()
	const size = 1152
	for _, mode := range []string{"quota", "finish", "spill"} {
		var seg store.Segment
		if mode != "finish" {
			a.EnableGroupSpill()
			e.Options.IntermediateBytes = 512
		} else {
			e.Options.IntermediateBytes = 0
		}
		e.Options.SpillBytes = 0
		if mode == "quota" {
			e.Options.SpillBytes = 4096
		}
		for i := range size * 2 {
			if _, err := seg.Append([]byte(fmt.Sprintf(`{"g":%d,"n":%d}`, size-1-i%size, i%2))); err != nil {
				t.Fatal(err)
			}
			if seg.Len() == 32 {
				err = a.Add(s, &e, &seg, nil)
				seg.Reset()
				if err != nil {
					break
				}
			}
		}
		if mode == "quota" {
			if !errors.Is(err, ErrSpillBudget) {
				t.Fatal(err)
			}
		} else {
			if err != nil {
				t.Fatal(err)
			}
			seen := 0
			check := func(c Cursor) {
				for c.Next() {
					g, _ := c.Cell(0).Int64()
					n, _ := c.Cell(1).Int64()
					if g != int64(size-2-2*(seen%(size/2))+seen/(size/2)) || n != int64(1-seen/(size/2)) {
						t.Fatalf("%s at %d got %d,%d", mode, seen, g, n)
					}
					seen++
				}
			}
			if mode == "finish" {
				c, err := a.Finish(s, &e, &seg, nil)
				if err != nil {
					t.Fatal(err)
				}
				check(c)
			} else {
				for {
					c, ok, err := a.Next(s, &e, &seg, nil, 19)
					if err != nil {
						t.Fatal(err)
					}
					if !ok {
						break
					}
					check(c)
				}
				for _, batch := range a.reader.manager.batch {
					if batch == nil || batch.next == nil {
						t.Fatal("missing merge levels")
					}
				}
			}
			if seen != size {
				t.Fatal(seen)
			}
		}
		if err = a.Close(); err != nil {
			t.Fatal(err)
		}
		if a.grouped != nil && a.grouped.stream.order != nil {
			t.Fatal("retained order after close")
		}
	}
}
