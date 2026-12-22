package colwire

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"

	cw "github.com/thesyncim/vibedb/internal/colwire/colwiretest"
	"github.com/thesyncim/vibedb/query"
)

// TestMatchTemplate changes every byte of a pattern to every other value.
func TestMatchTemplate(t *testing.T) {
	for _, tmpl := range []string{"a1", "2024-03", "2024-03-", "k-000001-x9", "2024-03-01T09:00:00Z", strings.Repeat("a1", 40)} {
		w := len(tmpl)
		data := []byte(strings.Repeat(tmpl+"\"", 3))
		for p := range w {
			for v := range 256 {
				at := w + 1 + p
				keep := data[at]
				data[at] = byte(v)
				digit := tmpl[p] >= '0' && tmpl[p] <= '9'
				want := byte(v) == tmpl[p] || digit && v >= '0' && v <= '9'
				if got := matchTemplate(data, []byte(tmpl), w+1, 3); got != want {
					t.Fatalf("%q with byte %d = %d: match = %t", tmpl, p, v, got)
				}
				data[at] = keep
			}
		}
	}
}

// TestAppendColumnMatchesCells encodes the same cells by column, in random
// runs over consecutive batches, and compares every decoded cell.
func TestAppendColumnMatchesCells(t *testing.T) {
	rng := rand.New(rand.NewSource(9))
	computed := cw.Shape{Name: "computed", Cols: 1, Gen: func(rng *rand.Rand, row int) []string { return []string{"1"} }}
	for _, shape := range append(append([]cw.Shape(nil), cw.Shapes...), hostile, computed) {
		t.Run(shape.Name, func(t *testing.T) {
			rows := cw.Rows(shape, 5000, 3)
			if shape.Name == computed.Name {
				for i := range rows {
					rows[i][0] = query.Int64Cell(int64(i) * -7)
				}
			}
			columns := make([][]query.Cell, shape.Cols)
			for _, row := range rows {
				for c, cell := range row {
					columns[c] = append(columns[c], cell)
				}
			}
			enc := NewEncoder(shape.Cols, Options{})
			var dec Decoder
			for at := 0; at < len(rows); {
				first := at
				for range 1 + rng.Intn(4) {
					n := min(rng.Intn(600), len(rows)-at)
					for c := range columns {
						enc.AppendColumn(c, columns[c][at:at+n])
					}
					enc.EndRows(n)
					at += n
				}
				bound := enc.Bound()
				wire := enc.AppendBatch(nil)
				if len(wire) > bound {
					t.Fatalf("batch of %d bytes over its bound %d", len(wire), bound)
				}
				if _, err := dec.Decode(wire); err != nil {
					t.Fatal(err)
				}
				if dec.Rows() != at-first {
					t.Fatalf("rows = %d, want %d", dec.Rows(), at-first)
				}
				for c := range columns {
					cells, err := dec.Column(c)
					if err != nil {
						t.Fatal(err)
					}
					for r, cell := range cells {
						sameCell(t, fmt.Sprintf("row %d column %d", first+r, c), cell, want(t, columns[c][first+r]))
					}
				}
			}
		})
	}
}
