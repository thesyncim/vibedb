package distributedagg

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	queryengine "github.com/thesyncim/vibedb/query"
)

func makeGroupRows(n, card int, strings bool) *colwire.Rows {
	rows := colwire.NewRows(2, n)
	cells := make([]queryengine.Cell, card)
	for i := range card {
		if strings {
			c, err := queryengine.ParseJSONCell([]byte(fmt.Sprintf(`"grp_%06d"`, i)))
			if err != nil {
				panic(err)
			}
			cells[i] = c
		} else {
			cells[i] = queryengine.Int64Cell(int64(i))
		}
	}
	var row [2]queryengine.Cell
	for i := range n {
		row[0] = cells[i%card]
		row[1] = queryengine.Int64Cell(int64(i))
		rows.AppendRow(row[:]...)
	}
	return &rows
}

func BenchmarkGroupTable(b *testing.B) {
	for _, tc := range []struct {
		name string
		n    int
		card int
		strs bool
	}{
		{"int_4k_card16", 4096, 16, false},
		{"int_4k_card1024", 4096, 1024, false},
		{"int_16k_card8192", 16384, 8192, false},
		{"str_4k_card1024", 4096, 1024, true},
	} {
		rows := makeGroupRows(tc.n, tc.card, tc.strs)
		cols := []uint16{0}
		b.Run(tc.name, func(b *testing.B) {
			gt := newGroupTable(1)
			gt.reserve(tc.card)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				gt.resetTable()
				if _, ok := gt.Hashes(rows, cols, 0, tc.n); !ok {
					b.Fatal("hash failed")
				}
				if _, err := gt.find(tc.n, func(int) error { return nil }); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestGroupTableSwissZeroAllocsAndMemory(t *testing.T) {
	for _, strs := range []bool{false, true} {
		rows := makeGroupRows(4096, 1024, strs)
		cols := []uint16{0}
		gt := newGroupTable(1)
		gt.reserve(1024)
		// Warm up.
		if _, ok := gt.Hashes(rows, cols, 0, 4096); !ok {
			t.Fatal("hash failed")
		}
		if _, err := gt.find(4096, func(int) error { return nil }); err != nil {
			t.Fatal(err)
		}
		if gt.n != 1024 {
			t.Fatalf("strs=%v: got %d groups, want 1024", strs, gt.n)
		}
		tableBytes := len(gt.ctrl)*8 + len(gt.entries)*4
		oldBytes := 2048 * 8 // []uint64 at max 75% load for 1024 groups
		if tableBytes >= oldBytes {
			t.Fatalf("SwissTable bytes %d not smaller than old %d", tableBytes, oldBytes)
		}
		allocs := testing.AllocsPerRun(50, func() {
			gt.resetTable()
			if _, ok := gt.Hashes(rows, cols, 0, 4096); !ok {
				t.Fatal("hash failed")
			}
			if _, err := gt.find(4096, func(int) error { return nil }); err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("strs=%v: allocated %.2f allocs/run warm", strs, allocs)
		}
	}
	// Verify dynamic growth across multiple resizes (1 -> 14,000 groups fits in 16,384 slots = 80 KiB vs 256 KiB).
	const card = 14000
	rows := makeGroupRows(card, card, false)
	gt := newGroupTable(1)
	if _, ok := gt.Hashes(rows, []uint16{0}, 0, card); !ok {
		t.Fatal("hash failed")
	}
	if _, err := gt.find(card, func(int) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if gt.n != card {
		t.Fatalf("got %d groups, want %d", gt.n, card)
	}
	if got := len(gt.ctrl)*8 + len(gt.entries)*4; got != 16384*5 {
		t.Fatalf("14k groups table bytes = %d, want %d", got, 16384*5)
	}
}
