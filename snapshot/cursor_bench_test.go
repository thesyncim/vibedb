package snapshot

import "testing"

func TestCursorPositionZeroAllocs(t *testing.T) {
	var c Cursor
	c.log.pos = Position{Base: "base", End: 4096}
	c.publish(false)
	if allocs := testing.AllocsPerRun(100, func() {
		if p := c.Position(); p.End != 4096 {
			panic("unexpected position")
		}
	}); allocs != 0 {
		t.Fatalf("Cursor.Position allocs = %.2f, want 0", allocs)
	}
}

func BenchmarkCursorPosition(b *testing.B) {
	var c Cursor
	c.log.pos = Position{Base: "base", End: 4096}
	c.publish(false)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if c.Position().End != 4096 {
				b.Fatal("unexpected position")
			}
		}
	})
}
