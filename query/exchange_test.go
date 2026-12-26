package query

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func intCells(vals ...int64) []Cell {
	out := make([]Cell, len(vals))
	for i, v := range vals {
		out[i] = Int64Cell(v)
	}
	return out
}

func TestExchangeMergerOrderWindowAndZeroAllocsWarm(t *testing.T) {
	r0 := [][]Cell{intCells(1, 5, 9), intCells(10, 50, 90)}
	r1 := [][]Cell{intCells(2, 5, 8), intCells(20, 51, 80)}
	r2 := [][]Cell{{NullCell(), Int64Cell(3)}, {Int64Cell(0), Int64Cell(30)}}
	order := []ExchangeOrderKey{{Column: 0, Nulls: sqlast.WindowNullsFirst}}

	var m ExchangeMerger
	m.Reset(order, 3)
	m.AddRun(0, r0, 3)
	m.AddRun(1, r1, 3)
	m.AddRun(2, r2, 2)
	picks := m.MergePicks(1, 6)
	gotKeys := m.MaterializeColumn(nil, 0, picks)
	gotVals := m.MaterializeColumn(nil, 1, picks)
	wantKeys := []int64{1, 2, 3, 5, 5}
	wantVals := []int64{10, 20, 30, 50, 51}
	for i := range wantKeys {
		k, ok := gotKeys[i].Int64()
		if !ok || k != wantKeys[i] {
			t.Fatalf("row %d key = %v, want %d", i, gotKeys[i], wantKeys[i])
		}
		v, ok := gotVals[i].Int64()
		if !ok || v != wantVals[i] {
			t.Fatalf("row %d val = %v, want %d", i, gotVals[i], wantVals[i])
		}
	}

	// Verify ReplaceTop streaming refill and exhaustion.
	m.Reset(order[:1], 2)
	m.AddRun(0, r0, 1)
	m.AddRun(1, r1, 1)
	m.BuildHeap()
	id, pos, ok := m.Peek()
	if !ok || id != 0 || pos != 0 {
		t.Fatalf("initial Peek = (%d,%d,%v), want (0,0,true)", id, pos, ok)
	}
	r0Page2 := [][]Cell{intCells(10), intCells(100)}
	m.ReplaceTop(r0Page2, 1)
	id, pos, ok = m.Peek()
	if !ok || id != 1 || pos != 0 {
		t.Fatalf("after ReplaceTop Peek = (%d,%d,%v), want (1,0,true)", id, pos, ok)
	}
	m.ReplaceTop(nil, 0)
	if m.Len() != 1 {
		t.Fatalf("Len after pop = %d, want 1", m.Len())
	}

	// Warm zero-alloc gate: k-way merge + materialize + top-K sort.
	kDst := make([]Cell, 0, 8)
	vDst := make([]Cell, 0, 8)
	mergeAllocs := alloctest.PerRun(200, func() {
		m.Reset(order, 3)
		m.AddRun(0, r0, 3)
		m.AddRun(1, r1, 3)
		m.AddRun(2, r2, 2)
		p := m.MergePicks(0, 8)
		kDst = m.MaterializeColumn(kDst, 0, p)
		vDst = m.MaterializeColumn(vDst, 1, p)
	})
	if mergeAllocs != 0 {
		t.Fatalf("warm ExchangeMerger allocs = %v, want 0", mergeAllocs)
	}

	var scratch ExchangeSortScratch
	sortCols := [][]Cell{intCells(9, 1, 5, 3, 7, 2, 8, 4)}
	sortOrder := []ExchangeOrderKey{{Column: 0}}
	posOut := ExchangeTopKPositions(sortCols, 8, 4, sortOrder, &scratch)
	if len(posOut) != 4 || posOut[0] != 1 || posOut[1] != 5 || posOut[2] != 3 || posOut[3] != 7 {
		t.Fatalf("ExchangeTopKPositions = %v, want [1 5 3 7]", posOut)
	}
	sortAllocs := alloctest.PerRun(200, func() {
		posOut = ExchangeTopKPositions(sortCols, 8, 4, sortOrder, &scratch)
		if len(posOut) != 4 {
			t.Fatal("unexpected len")
		}
	})
	if sortAllocs != 0 {
		t.Fatalf("warm ExchangeTopKPositions allocs = %v, want 0", sortAllocs)
	}
}

func TestExchangeBoundsAndEmptyOrder(t *testing.T) {
	if from, to := ExchangeWindow(-5, -1, -2, true); from != 0 || to != 0 {
		t.Fatalf("ExchangeWindow(-5,-1,-2,true) = (%d,%d), want (0,0)", from, to)
	}
	if from, to := ExchangeWindow(10, -3, 4, true); from != 0 || to != 4 {
		t.Fatalf("ExchangeWindow(10,-3,4,true) = (%d,%d), want (0,4)", from, to)
	}
	if from, to := ExchangeWindow(10, 2, -3, true); from != 2 || to != 2 {
		t.Fatalf("ExchangeWindow(10,2,-3,true) = (%d,%d), want (2,2)", from, to)
	}

	var scratch ExchangeSortScratch
	pos := ExchangeTopKPositions(nil, 5, 3, nil, &scratch)
	if len(pos) != 3 || pos[0] != 0 || pos[1] != 1 || pos[2] != 2 {
		t.Fatalf("ExchangeTopKPositions empty order = %v, want [0 1 2]", pos)
	}

	r0 := [][]Cell{intCells(1, 2)}
	var m ExchangeMerger
	m.Reset([]ExchangeOrderKey{{Column: 0}}, 1)
	m.AddRun(0, r0, 2)
	m.BuildHeap()
	m.ReplaceTop([][]Cell{}, 1)
	if m.keyCols[0] != nil {
		t.Fatalf("expected nil keyCol for out-of-range ReplaceTop column")
	}
	if got := m.MaterializeColumn(make([]Cell, 0, 2), 99, nil); len(got) != 0 {
		t.Fatalf("expected empty materialized slice for nil picks, got len=%d", len(got))
	}
}
