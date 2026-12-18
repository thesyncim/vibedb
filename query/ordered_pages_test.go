package query

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"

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
	if n := testing.AllocsPerRun(100, run); n != 0 {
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
	if err := pages.ResetForReuse(255); err != nil {
		t.Fatal(err)
	}
	if pages.buf != nil || pages.rows != nil || pages.arena.bytes != nil || pages.spare.bytes != nil || pages.arena.heads != nil || pages.spare.heads != nil {
		t.Fatal("retained oversized buffers")
	}
}

func TestOrderedPagesSharedScratch(t *testing.T) {
	old := sharedSort.Swap(nil)
	defer sharedSort.Store(old)
	v := scalar{raw: []byte("sensitive")}
	bytes := make([]byte, 128<<10)
	bytes[len(bytes)-1] = 1
	pages := OrderedPages{rows: []fileRow{{values: []scalar{v}}}, arena: fileArena{heads: []scalar{v}, bytes: bytes}, statement: &Statement{}}
	if err := pages.ResetForReuse(64 << 10); err != nil {
		t.Fatal(err)
	}
	if pages.arena.bytes != nil || pages.rows != nil || !pages.shared {
		t.Fatal("oversized sort retained by plan")
	}
	pages.borrowScratch()
	if pages.carrier == nil || pages.arena.bytes[:cap(bytes)][len(bytes)-1] != 0 || pages.arena.heads[:1][0].raw != nil || pages.rows[:1][0].values != nil {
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
