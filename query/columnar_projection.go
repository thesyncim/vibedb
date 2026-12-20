package query

import (
	"math"
	"math/bits"
	"slices"
)

// Both ordinals are one-based so zero means vacant or not yet projected.
// The workspace keeps no references to names from the previous snapshot.
type projectionSlot struct{ physical, projected uint16 }

type projectionIndex []projectionSlot

func (idx projectionIndex) lookup(names []string, name string) *projectionSlot {
	mask := len(idx) - 1
	for i := int(stringGroupHash(name)) & mask; ; i = (i + 1) & mask {
		slot := &idx[i]
		if slot.physical == 0 || names[slot.physical-1] == name {
			return slot
		}
	}
}

// buildColumnarProjection assigns one batch slot per distinct physical column,
// in first-use order across scalar and numeric paths.
func (p *plan) buildColumnarProjection(names []string, sc *fileColumnarScratch) []int {
	sc.projCols = sc.projCols[:0]
	if sc.projCols == nil {
		// A nil selection asks the decoder for every column. COUNT(*) needs none.
		sc.projCols = []int{}
	}
	sc.valToBatch = slices.Grow(sc.valToBatch[:0], len(p.valuePaths))[:len(p.valuePaths)]
	sc.numToBatch = slices.Grow(sc.numToBatch[:0], len(p.numPaths))[:len(p.numPaths)]

	// Keep narrow projections independent of schema size. For wider queries,
	// index once at <= 50% occupancy. Larger ordinals use the general path.
	if len(names) >= 16 && len(names) <= math.MaxUint16 && len(p.valuePaths)+len(p.numPaths) >= 16 {
		n := 1 << (bits.Len(uint(len(names)-1)) + 1)
		sc.projectionIndex = slices.Grow(sc.projectionIndex[:0], n)[:n]
		clear(sc.projectionIndex)
		idx := projectionIndex(sc.projectionIndex)
		for i, name := range names {
			slot := idx.lookup(names, name)
			if slot.physical == 0 {
				slot.physical = uint16(i + 1)
			}
		}
		bind := func(paths []compiledPath, dst []int) {
			for i := range paths {
				slot := idx.lookup(names, paths[i].name)
				if slot.physical != 0 && slot.projected == 0 {
					sc.projCols = append(sc.projCols, int(slot.physical)-1)
					slot.projected = uint16(len(sc.projCols))
				}
				dst[i] = int(slot.projected) - 1
			}
		}
		bind(p.valuePaths, sc.valToBatch)
		bind(p.numPaths, sc.numToBatch)
	} else {
		bind := func(paths []compiledPath, dst []int) {
			for i := range paths {
				phys := slices.Index(names, paths[i].name)
				slot := slices.Index(sc.projCols, phys)
				if phys >= 0 && slot < 0 {
					slot = len(sc.projCols)
					sc.projCols = append(sc.projCols, phys)
				}
				dst[i] = slot
			}
		}
		bind(p.valuePaths, sc.valToBatch)
		bind(p.numPaths, sc.numToBatch)
	}
	return sc.projCols
}
