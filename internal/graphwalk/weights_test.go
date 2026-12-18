package graphwalk

import (
	"encoding/binary"
	"math"
	"testing"
)

func TestWeightedTails(t *testing.T) {
	for _, width := range []int{12, 20} {
		for align := 0; align < 16; align++ {
			var data [16 + 20*65]byte
			for n := 1; n <= 65; n++ {
				b := data[align : align+width*n]
				for i := 0; i < n; i++ {
					binary.LittleEndian.PutUint64(b[i/8*8*width+i%8*8:], math.MaxInt64)
				}
				for i := 0; i < n; i++ {
					for _, weight := range []uint64{0, 7, 8, 1 << 63, math.MaxUint64} {
						binary.LittleEndian.PutUint64(b[i/8*8*width+i%8*8:], weight)
						got, want := skipWeights(b, 7, 8*width), skipWeightsScalar(b, 7, 8*width)
						if got != want {
							t.Fatal(align, n, i, weight, got, want)
						}
					}
					binary.LittleEndian.PutUint64(b[i/8*8*width+i%8*8:], math.MaxInt64)
				}
			}
		}
	}
}

func BenchmarkWeightPruning(b *testing.B) {
	page := make([]byte, 1024*12+1)[1:]
	for i := range 1024 {
		binary.LittleEndian.PutUint64(page[i/8*96+i%8*8:], 17)
	}
	for _, tc := range []struct {
		name string
		fn   func([]byte, int64, int) int
	}{{"scalar", skipWeightsScalar}, {"dispatch", skipWeights}} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if tc.fn(page, 10, 96) != len(page) {
					b.Fatal("incomplete")
				}
			}
		})
	}
}

func TestWeightedRelaxPage(t *testing.T) {
	for _, edges := range []bool{false, true} {
		w := Frontier{Limit: 1 << 20}
		w.routes.last = Route{Dst: 1, Edges: edges}
		if err := w.Relax(0, 0); err != nil {
			t.Fatal(err)
		}
		if err := w.RelaxEdge(1, 10, 90); err != nil {
			t.Fatal(err)
		}
		width := 12
		if edges {
			width += 8
		}
		data := make([]byte, 0, 17*width)
		for _, n := range []int{8, 8, 1} {
			for range n {
				cost := uint64(11)
				if n == 1 {
					cost = 10
				}
				data = binary.LittleEndian.AppendUint64(data, cost)
			}
			for range n {
				data = binary.LittleEndian.AppendUint32(data, 1)
				if edges {
					data = binary.LittleEndian.AppendUint64(data, 55)
				}
			}
		}
		if _, err := w.RelaxPage(data, true); err != nil {
			t.Fatal(err)
		}
		r := &w.routes
		if r.labels[r.target-1].cost != 10 || edges && r.edges[r.target-1] != 55 {
			t.Fatal("lost equal cost tail")
		}
		binary.LittleEndian.PutUint64(data[8*width+56:], 1<<63)
		if _, err := w.RelaxPage(data, true); err != ErrPage {
			t.Fatal("skipped invalid weight", err)
		}
	}
}
