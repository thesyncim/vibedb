package query

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/benchalloc"
)

func wideSnapshotRow(width, payload int) []Cell {
	row := make([]Cell, width)
	for i := range row {
		_, c := AppendInt64Cell(nil, -1<<63+int64(i))
		if i%3 == 1 {
			c.raw = nil
		}
		row[i] = c
	}
	if payload > 0 {
		row[width-1] = Cell{kind: TypeString, text: strings.Repeat("x", payload)}
	}
	return row
}

func BenchmarkPortalSpoolWideWarm(b *testing.B) {
	for _, tc := range []struct{ width, payload, owners int }{{16, 0, 1}, {128, 0, 1}, {32, 300, 1}, {64, 20 << 10, 1}, {32, 300, 4}} {
		b.Run(fmt.Sprintf("%dx%d/%d", tc.width, tc.payload, tc.owners), func(b *testing.B) {
			row := wideSnapshotRow(tc.width, tc.payload)
			var spools [4]PortalSpool
			benchalloc.Run(b, true, func() {
				for j := range tc.owners {
					s := &spools[j]
					if err := s.Init(tc.width); err != nil {
						b.Fatal(err)
					}
					for i := range 32 {
						if i == 4 {
							if err := s.Spill(); err != nil {
								b.Fatal(err)
							}
						}
						if err := s.Append(row); err != nil {
							b.Fatal(err)
						}
					}
					if err := s.Seal(); err != nil {
						b.Fatal(err)
					}
				}
				for j := range tc.owners {
					s := &spools[j]
					for i := range 32 {
						if got, err := s.Row(i * 7 % 32); err != nil || len(got) != tc.width {
							b.Fatal(err)
						}
					}
					if err := s.Close(); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

func TestPortalSpoolWide(t *testing.T) {
	var s PortalSpool
	defer s.Close()
	for _, spill := range []bool{false, true} {
		for _, w := range []int{7, 64, 65, 257, 1025} {
			want := wideSnapshotRow(w, 0)
			if err := s.Init(w); err != nil {
				t.Fatal(err)
			}
			for range 37 {
				if err := s.Append(want); err != nil {
					t.Fatal(err)
				}
			}
			if s.fixed != 37 {
				t.Fatal("missing compact prefix", w)
			}
			if spill {
				if err := s.Spill(); err != nil {
					t.Fatal(err)
				}
			}
			tail := wideSnapshotRow(w, 0)
			tail[w-1].raw = nil
			tail[w-2].raw = nil
			if err := s.Append(tail); err != nil {
				t.Fatal(err)
			}
			if s.fixed != 37 {
				t.Fatal("missed mask change")
			}
			wide := wideSnapshotRow(w, 24<<10)
			if err := s.Append(wide); err != nil {
				t.Fatal(err)
			}
			if err := s.Seal(); err != nil {
				t.Fatal(err)
			}
			for _, i := range []int{38, 0, 37, 36, 38, 10} {
				expected := want
				if i == 37 {
					expected = tail
				}
				if i == 38 {
					expected = wide
				}
				if got, err := s.Row(i); err != nil || !reflect.DeepEqual(got, expected) {
					t.Fatal(i, w, spill, err)
				}
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestPortalSpoolWideOverlap(t *testing.T) {
	for owner := range 4 {
		t.Run(fmt.Sprint(owner), func(t *testing.T) {
			t.Parallel()
			want := wideSnapshotRow(24+owner, 300+owner)
			var s PortalSpool
			defer s.Close()
			for range 4 {
				if err := s.Init(len(want)); err != nil {
					t.Fatal(err)
				}
				for i := range 80 {
					if i == 40 {
						if err := s.Spill(); err != nil {
							t.Fatal(err)
						}
					}
					if err := s.Append(want); err != nil {
						t.Fatal(err)
					}
				}
				if err := s.Seal(); err != nil {
					t.Fatal(err)
				}
				for i := range 80 {
					if got, err := s.Row(i * 7 % 80); err != nil || !reflect.DeepEqual(got, want) {
						t.Fatal(i, err)
					}
				}
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkPortalSpoolOversizedWarm(b *testing.B) {
	for _, tc := range []struct{ width, payload, rows int }{
		{1025, 0, 8}, {1, 128 << 10, 1}, {1025, 96 << 10, 8}, {1, 96 << 10, 16},
	} {
		for _, spill := range []bool{false, true} {
			b.Run(fmt.Sprintf("%dx%d/rows=%d/spill=%v", tc.width, tc.payload, tc.rows, spill), func(b *testing.B) {
				row := wideSnapshotRow(tc.width, tc.payload)
				var s PortalSpool
				benchalloc.Run(b, true, func() {
					if err := s.Init(tc.width); err != nil {
						b.Fatal(err)
					}
					for range tc.rows {
						if err := s.Append(row); err != nil {
							b.Fatal(err)
						}
					}
					if spill {
						if err := s.Spill(); err != nil {
							b.Fatal(err)
						}
					}
					if err := s.Seal(); err != nil {
						b.Fatal(err)
					}
					for i := tc.rows - 1; i >= 0; i-- {
						got, err := s.Row(i)
						if err != nil || len(got) != tc.width || got[tc.width-1].text != row[tc.width-1].text {
							b.Fatal(i, err)
						}
					}
					if err := s.Close(); err != nil {
						b.Fatal(err)
					}
				})
			})
		}
	}
}

func TestPortalSpoolOversizedDirectory(t *testing.T) {
	// Force the data directory past its inline capacity, then past the
	// reusable directory. Distinct rows catch stale block aliases on reuse.
	var s PortalSpool
	defer s.Close()
	for _, n := range []int{18, 68, 17} {
		for _, spill := range []bool{false, true} {
			if err := s.Init(1); err != nil {
				t.Fatal(err)
			}
			for i := range n {
				text := strings.Repeat(string(byte('!'+i)), 64<<10)
				if err := s.Append([]Cell{{kind: TypeString, text: text}}); err != nil {
					t.Fatal(err)
				}
			}
			if spill {
				if err := s.Spill(); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.Seal(); err != nil {
				t.Fatal(err)
			}
			for i := n - 1; i >= 0; i-- {
				got, err := s.Row(i)
				if err != nil || len(got) != 1 || len(got[0].text) != 64<<10 || got[0].text[0] != byte('!'+i) {
					t.Fatal(n, i, spill, err)
				}
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestPortalSpoolScratchRelease(t *testing.T) {
	var s PortalSpool
	defer s.Close()
	row := wideSnapshotRow(1025, 96<<10)
	for range 2 {
		if err := s.Init(len(row)); err != nil {
			t.Fatal(err)
		}
		for i, c := range s.cells {
			if c.raw != nil || c.text != "" {
				t.Fatalf("borrowed cell %d retained data", i)
			}
		}
		if err := s.Append(row); err != nil {
			t.Fatal(err)
		}
		if err := s.Seal(); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Row(0); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Init(3); err != nil {
		t.Fatal(err)
	}
	s.row = make([]byte, 0, portalRowBudget+1)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if got := idlePortalBytes.Load(); got < 0 || got > portalRowBudget {
		t.Fatalf("idle row bytes %d", got)
	}
}
