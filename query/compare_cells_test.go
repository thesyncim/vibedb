package query

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestCompareCells(t *testing.T) {
	// Ascending; equal neighbours share a rank.
	spellings := []struct {
		rank int
		json string
	}{
		{0, `null`}, {1, `false`}, {2, `true`},
		{3, `-1e400`}, {4, `-9007199254740993`}, {5, `-9007199254740992.5`}, {6, `-1.5`}, {6, `-1.50`},
		{7, `0`}, {7, `-0.0`}, {8, `0.1`}, {9, `0.10000000000000000001`}, {10, `1`}, {10, `1.0`}, {10, `1e0`},
		{11, `9007199254740992`}, {12, `9007199254740992.5`}, {13, `9007199254740993`},
		{14, `18446744073709551616`}, {15, `1e400`},
		{16, `""`}, {17, `"a"`}, {17, `"\u0061"`}, {18, `"b"`}, {19, `[1]`}, {20, `{"a":1}`},
	}
	cells := make([]Cell, len(spellings))
	for i, s := range spellings {
		cell, err := ParseJSONCell([]byte(s.json))
		if err != nil {
			t.Fatal(s.json, err)
		}
		cells[i] = cell
	}
	for i := range cells {
		for j := range cells {
			want := 0
			if spellings[i].rank < spellings[j].rank {
				want = -1
			} else if spellings[i].rank > spellings[j].rank {
				want = 1
			}
			if got := CompareCells(&cells[i], &cells[j]); got != want {
				t.Errorf("CompareCells(%s, %s) = %d, want %d", spellings[i].json, spellings[j].json, got, want)
			}
		}
	}
	if n := alloctest.PerRun(10, func() {
		for i := range cells {
			for j := range cells {
				CompareCells(&cells[i], &cells[j])
			}
		}
	}); n != 0 {
		t.Errorf("CompareCells allocates %.0f times", n)
	}
}
