package query

import (
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func TestAggregatePagesStream(t *testing.T) {
	for _, n := range []int64{0, 8 << 10} {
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
			e.Options.SpillDirectory = t.TempDir()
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
			if files, err := os.ReadDir(e.Options.SpillDirectory); err != nil || len(files) != 0 {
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

func BenchmarkAggregatePagesStream(b *testing.B) {
	for _, n := range []int{8, 1024} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			s, err := PrepareStatement("SELECT g,COUNT(*),SUM(n) FROM docs GROUP BY g")
			if err != nil {
				b.Fatal(err)
			}
			defer s.Release()
			var e Exec
			defer e.Release()
			var a AggregatePages
			var pages [16]store.Segment
			for i := range 1024 {
				doc := []byte(fmt.Sprintf(`{"g":%d,"n":%d}`, i%n, i))
				if _, err := pages[i/64].Append(doc); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			for b.Loop() {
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
				if count != n {
					b.Fatal(count)
				}
				if err := a.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestAggregatePagesStreamRunOwnership(t *testing.T) {
	dir := t.TempDir()
	m := newSpillManager(dir, nil, nil, 0, nil, maxSpillFanIn+1, nil)
	m.streamGroups = true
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
	if len(m.anonymous) > maxSpillFanIn || len(m.files) == 0 || m.live != maxSpillFanIn+1 {
		t.Fatal(len(m.anonymous), len(m.files), m.live)
	}
	if err := m.remove(runs[0]); err != nil || m.live != maxSpillFanIn {
		t.Fatal(err, m.live)
	}
	if _, err := m.cleanup(); err != nil {
		t.Fatal(err)
	}
	for _, run := range runs {
		if run.open != nil {
			if _, err := run.open.Stat(); !errors.Is(err, os.ErrClosed) {
				t.Fatal(err)
			}
		}
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatal(err, entries)
	}
}
