package colwire

import (
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

// FuzzParseBatch feeds arbitrary bytes to ParseBatch. A batch that parses
// must decode every access path without panicking, and allocation is bounded
// by the small limits below regardless of what the header claims.
func FuzzParseBatch(f *testing.F) {
	gens := generators(f)
	r := rand.New(rand.NewPCG(1, 1))
	names := make([]string, 0, len(gens))
	for n := range gens {
		names = append(names, n)
	}
	for i := 0; i < 64; i++ {
		cols := 1 + r.IntN(4)
		rows := 1 + r.IntN(200)
		var b Builder
		b.Reset(cols)
		row := make([]query.Cell, cols)
		gs := make([]gen, cols)
		for c := range gs {
			gs[c] = withNulls(gens[names[r.IntN(len(names))]], r.Float64()/2)
		}
		for i := 0; i < rows; i++ {
			for c := range row {
				row[c] = gs[c](r, i)
			}
			b.AppendRow(row)
		}
		opts := Options{}
		if i%3 == 0 {
			opts.CompressThreshold, opts.MinCompressSavingPct = 1, 1
		}
		if i%5 == 0 {
			opts.forceBytesEnc = encOff32
		} else if i%7 == 0 {
			opts.forceBytesEnc = encShaped
		}
		buf, err := b.AppendBatch(nil, opts)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(buf)
	}
	ws := &Workspace{Limits: DecodeLimits{MaxRows: 4096, MaxCols: 64, MaxCells: 1 << 14, MaxBodyBytes: 1 << 20}}
	var dst []query.Cell
	var arena, js []byte
	var path JSONPath
	f.Fuzz(func(t *testing.T, data []byte) {
		ws.Validate = len(data)&1 == 0
		ws.LazyJSON = len(data)%3 == 0
		bt, err := ParseBatch(data, ws)
		if err != nil {
			return
		}
		for c := 0; c < bt.Cols(); c++ {
			bt.CompileJSONPath(c, fuzzPath, &path)
			for r := 0; r < bt.Rows(); r++ {
				js = bt.AppendJSON(r, c, js[:0])
				js, _ = path.Append(r, js[:0])
			}
		}
		dst = bt.DecodeRowMajor(dst)
		for c := 0; c < bt.Cols(); c++ {
			dst = bt.DecodeColumn(c, dst)
			for r := 0; r < bt.Rows(); r++ {
				cell := bt.Cell(r, c)
				if cell.IsNull() != bt.IsNull(r, c) {
					t.Fatal("IsNull mismatch")
				}
				js = bt.AppendJSON(r, c, js[:0])
				_, arena = bt.CellOwned(r, c, arena[:0])
			}
		}
	})
}

var fuzzPath = []string{"a"}
