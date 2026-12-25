package query

import (
	"fmt"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func projectionFixture(n int) (*plan, []string) {
	p := new(plan)
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("field_%04d", i)
	}
	for i := range names {
		path := compiledPath{name: names[n-1-i], topLevel: true}
		p.valuePaths = append(p.valuePaths, path)
		if i%2 == 0 {
			p.numPaths = append(p.numPaths, path)
		}
	}
	return p, names
}

func TestColumnarProjectionBinding(t *testing.T) {
	var sc fileColumnarScratch
	for _, n := range []int{0, 4, 32, 129, 512, 32, 2} {
		p, names := projectionFixture(n)
		if n >= 32 {
			names[3] = names[5]
		}
		got := p.buildColumnarProjection(names, &sc)
		if got == nil {
			t.Fatal("nil projection")
		}
		var want []int
		check := func(paths []compiledPath, slots []int) {
			for i, path := range paths {
				phys := slices.Index(names, path.name)
				slot := slices.Index(want, phys)
				if phys >= 0 && slot < 0 {
					slot = len(want)
					want = append(want, phys)
				}
				if slots[i] != slot {
					t.Fatalf("width %d path %s slot %d want %d", n, path.name, slots[i], slot)
				}
			}
		}
		check(p.valuePaths, sc.valToBatch)
		check(p.numPaths, sc.numToBatch)
		if !slices.Equal(got, want) {
			t.Fatalf("projection %v want %v", got, want)
		}
		if a := alloctest.PerRun(30, func() { p.buildColumnarProjection(names, &sc) }); a != 0 {
			t.Fatal(a)
		}
	}
}

func BenchmarkColumnarProjectionBinding(b *testing.B) {
	for _, n := range []int{4, 32, 128, 512} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			p, names := projectionFixture(n)
			var sc fileColumnarScratch
			p.buildColumnarProjection(names, &sc)
			b.ReportAllocs()
			for b.Loop() {
				p.buildColumnarProjection(names, &sc)
			}
		})
	}
}
