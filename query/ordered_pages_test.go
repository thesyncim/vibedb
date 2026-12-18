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
