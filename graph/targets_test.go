package graph

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/vgraph"
)

func targetFixture(n int) *TraversalShard {
	s := &TraversalShard{owned: TraversalRange{Generation: 7, End: 1}, offsets: []uint64{0, uint64(n), uint64(n)}, edges: make([]vgraph.CSREdge, n)}
	for i := range s.edges {
		s.edges[i] = vgraph.CSREdge{Target: uint32(i) * 2654435761, Span: ^uint32(0), FromDay: -7, Conf: 255, Cond: 65535}
	}
	return s
}

func TestExpansionTails(t *testing.T) {
	for n := 0; n <= expansionPage; n++ {
		s := targetFixture(n)
		q := Expansion{Range: s.Range(), Sources: []NodeID{0}}
		buf := make([]NodeID, n+4)
		buf[0], buf[n+2] = 8, 9
		p := ExpansionPage{IDs: buf[1 : 1 : n+2]}
		if err := s.Expand(&q, &p); err != nil || len(p.IDs) != n+1 || p.IDs[n] != InvalidNodeID || buf[0] != 8 || buf[n+2] != 9 {
			t.Fatalf("n=%d err=%v", n, err)
		}
		for i, e := range s.edges {
			if p.IDs[i] != NodeID(e.Target) {
				t.Fatalf("n=%d target %d got %d", n, i, p.IDs[i])
			}
		}
	}
}

func BenchmarkShardExpand(b *testing.B) {
	for _, n := range []int{7, 16, 31, 32, 64, 256, 1024} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			s := targetFixture(n)
			q := Expansion{Range: s.Range(), Sources: []NodeID{0}}
			p := ExpansionPage{IDs: make([]NodeID, 0, n+1)}
			b.ReportAllocs()
			for b.Loop() {
				if err := s.Expand(&q, &p); err != nil {
					b.Fatal(err)
				}
			}
			if len(p.IDs) != n+1 {
				b.Fatal("short row")
			}
		})
	}
}
