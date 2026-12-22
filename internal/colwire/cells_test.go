package colwire

import (
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"testing"

	cw "github.com/thesyncim/vibedb/internal/colwire/colwiretest"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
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

// TestHeldStringCells reads back string columns whose first cells promise a
// pattern or repeats that later cells do or do not keep.
func TestHeldStringCells(t *testing.T) {
	rng := rand.New(rand.NewSource(4))
	stamp := func(i int) string {
		return fmt.Sprintf("20%02d-%02d-%02dT%02d:%02d:%02d.%03dZ", i%100, 1+i%12, 1+i%28, i%24, i%60, i*7%60, rng.Intn(1000))
	}
	numbered := func(format string) func(int) string {
		return func(i int) string { return fmt.Sprintf(format, i*7919%100_000) }
	}
	kinds := map[string]func(int) string{
		"stamp": stamp, "day": func(i int) string { return stamp(i)[:10] },
		"code": numbered("ab-%05d"), "long code": numbered("order %05d of the last quarter "), "digits": numbered("1234567890123%05d"),
		"too many digits": numbered("12345678901234%05d"), "short": func(i int) string { return fmt.Sprintf("%02d", i%100) },
		"repeat":      func(i int) string { return strings.Repeat("xy", i%13) + "z" },
		"long repeat": func(i int) string { return "a string longer than sixteen bytes " + strconv.Itoa(i%5) },
		"text":        func(i int) string { return strconv.FormatUint(rng.Uint64(), 36) },
	}
	breaks := []string{"", "2024-01-02T03:04:05,678Z", "2024-01-02T03:04:0a.678Z", "ab-0000:", "ab-0000/", "ab-00001x", `é\n`, "\x7f\x7f-\x7f\x7f\x7f\x7f\x7f", strings.Repeat("long", 80)}
	for name, value := range kinds {
		for _, at := range []int{-1, 3, 64, 700} {
			for _, odd := range breaks {
				var segment store.Segment
				var want []string
				for i := range 1000 {
					spelled := `"` + value(i) + `"`
					if i == at {
						spelled = `"` + odd + `"`
					} else if i%97 == 5 {
						spelled = "null"
					}
					want = append(want, spelled)
					if _, err := segment.Append([]byte(`{"c0":` + spelled + `}`)); err != nil {
						t.Fatal(err)
					}
				}
				statement, err := query.PrepareStatement("SELECT c0 FROM docs")
				if err != nil {
					t.Fatal(err)
				}
				var exec query.Exec
				cursor, err := statement.RunInto(&exec, query.FromSegment(&segment), nil)
				if err != nil {
					t.Fatal(err)
				}
				again := cursor
				w := NewStreamWriter(1, StreamOptions{BatchRows: 900})
				if err := w.AppendCursor(&cursor, nil); err != nil {
					t.Fatal(err)
				}
				if rows := checkWire(t, name, w.Finish(), again, 1); rows != len(want) {
					t.Fatal(name, rows)
				}
				exec.Release()
				if at < 0 {
					break
				}
			}
		}
	}
}
