package colwire

import (
	"bytes"
	"math"
	"math/rand/v2"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

// TestBuilderNumberFidelity round-trips spellings that must not be stored as
// native numbers alongside ones that must.
func TestBuilderNumberFidelity(t *testing.T) {
	spell := []string{"1.50", "1e2", "-0", "0.1", "0", "1.5", "100", "9223372036854775807",
		"-9223372036854775808", "9223372036854775808", "123456789012345678901234567890",
		"0.30000000000000004", "1e+21", "1E5", "2.5e-07", "1234567.8", "1.2345678e+06",
		"-1234.5678901234567", `"plain"`, `"esc\"aped"`, `"\u00e9"`, `"é"`, `"tab\t"`, `"a\/b"`,
		`""`, "true", "null", `{"a":1}`, "[1,2]", "17", "-17", "4.35"}
	r := rand.New(rand.NewPCG(1, 1))
	for i := 0; i < 2000; i++ {
		spell = append(spell, strconv.FormatFloat(r.NormFloat64()*1000, 'g', -1, 64),
			strconv.FormatFloat(r.NormFloat64()*1000, 'g', 17, 64),
			strconv.FormatInt(r.Int64()>>uint(r.IntN(63)), 10))
	}
	var cells []query.Cell
	for _, s := range spell {
		c, err := query.ParseJSONCell([]byte(s))
		if err != nil {
			t.Fatalf("%q: %v", s, err)
		}
		cells = append(cells, c)
	}
	// Native cells too.
	cells = append(cells, query.Int64Cell(-5), query.Float64Cell(0.1), query.Float64Cell(math.Copysign(0, -1)),
		query.StringCell("x\"y"), query.StringCell("plain"))
	// Mixed column, and every value in its own single-kind column.
	check := func(col []query.Cell) {
		var b Builder
		b.Reset(1)
		for _, c := range col {
			if err := b.Append(0, c); err != nil {
				t.Fatal(err)
			}
		}
		buf, err := b.AppendBatch(nil, Options{})
		if err != nil {
			t.Fatal(err)
		}
		var ws Workspace
		bt, err := ParseBatch(buf, &ws)
		if err != nil {
			t.Fatal(err)
		}
		for i, c := range col {
			got := bt.Cell(i, 0)
			if got.Kind() != c.Kind() || !bytes.Equal(got.AppendJSON(nil), c.AppendJSON(nil)) ||
				!bytes.Equal(bt.AppendJSON(i, 0, nil), c.AppendJSON(nil)) {
				t.Fatalf("row %d: got %s (%v), want %s (%v)", i, got.AppendJSON(nil), got.Kind(), c.AppendJSON(nil), c.Kind())
			}
		}
	}
	check(cells)
	for _, c := range cells {
		check([]query.Cell{c, c, c})
	}
}
