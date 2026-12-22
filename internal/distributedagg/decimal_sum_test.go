package distributedagg

import (
	"fmt"
	"math/big"
	"math/rand"
	"strings"
	"testing"

	queryengine "github.com/thesyncim/vibedb/query"
)

// TestSumDecimals compares sums that stay inline, and sums that leave it at
// any point, with exact rationals printed at the largest scale.
func TestSumDecimals(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for round := range 3000 {
		digits, inline := 1+rng.Intn(20), true
		var cells []queryengine.Cell
		var spelled []string
		want, scale := new(big.Rat), 0
		for range 1 + rng.Intn(12) {
			var s strings.Builder
			if rng.Intn(3) == 0 {
				s.WriteByte('-')
			}
			whole := rng.Intn(digits + 1)
			for i := range whole {
				s.WriteByte("123456789"[rng.Intn(9)])
				if i == 0 && rng.Intn(4) == 0 {
					s.WriteString(strings.Repeat("0", whole/2))
				}
			}
			if whole == 0 {
				s.WriteByte('0')
			}
			if n := digits - whole; n > 0 {
				s.WriteByte('.')
				for range n {
					s.WriteByte("0123456789"[rng.Intn(10)])
				}
				scale = max(scale, n)
			}
			if rng.Intn(40) == 0 {
				s.WriteString("e1")
				inline = false
			}
			cell, err := queryengine.ParseJSONCell([]byte(s.String()))
			if err != nil {
				t.Fatal(err)
			}
			term, _ := new(big.Rat).SetString(s.String())
			want.Add(want, term)
			cells, spelled = append(cells, cell), append(spelled, s.String())
		}
		got, err := MergeCells(Sum, cells, 1<<20)
		if err != nil {
			t.Fatal(spelled, err)
		}
		text := string(got.AppendJSON(nil))
		if value, ok := new(big.Rat).SetString(text); !ok || value.Cmp(want) != 0 {
			t.Fatalf("round %d: SUM%v = %s, want %s", round, spelled, text, want.FloatString(scale))
		}
		if inline && text != want.FloatString(scale) && !(want.Sign() == 0 && text == "-"+want.FloatString(scale)) {
			t.Fatalf("round %d: SUM%v prints %s, want %s", round, spelled, text, want.FloatString(scale))
		}
	}
}

// TestSumDecimalsOutputCap refuses a sum longer than the cap, inline or not.
func TestSumDecimalsOutputCap(t *testing.T) {
	for _, text := range []string{"99.99", "99999999999999999999.9"} {
		cell, _ := queryengine.ParseJSONCell([]byte(text))
		sum := []queryengine.Cell{cell, cell}
		if _, err := MergeCells(Sum, sum, uint64(len(text))); err == nil {
			t.Errorf("twice %s fits %d bytes", text, len(text))
		}
		if _, err := MergeCells(Sum, sum, uint64(len(text)+1)); err != nil {
			t.Errorf("twice %s: %v", text, err)
		}
	}
	var zero exactSum
	if n := testing.AllocsPerRun(10, func() {
		zero = exactSum{}
		zero.addSmall(1250, 2)
		zero.addSmall(-7, 0)
	}); n != 0 || fmt.Sprint(zero.small, zero.scale) != "550 2" {
		t.Errorf("%v allocations, %d at scale %d", n, zero.small, zero.scale)
	}
}
