package query

import (
	"math"
	"testing"
)

func TestProjectedIntegerBlockAdmission(t *testing.T) {
	values := [64]int64{math.MinInt64, -10, 0, 9, 10, math.MaxInt64}
	var e Exec
	s := fileSmallScan{e: &e}
	r := &e.Result
	r.Columns = []ResultColumn{{Cells: make([]Cell, 0, 6)}}
	r.resultRowsLimit = 5
	r.resultBytesLimit = -1
	checkDecline := func() {
		t.Helper()
		if ok, err := s.projectIntegerBlock(values, 6); ok || err != nil || r.RowCount != 0 || len(r.Columns[0].Cells) != 0 || s.payload != 0 || r.resultBytesUsed != 0 {
			t.Fatalf("partial result on decline %v %v", ok, err)
		}
	}
	checkDecline()
	r.resultRowsLimit = 6
	const payload = 20 + 3 + 1 + 1 + 2 + 19
	r.resultBytesLimit = int64(resultColumnBytes+6*resultCellBytes+payload) - 1
	checkDecline()
	r.resultBytesLimit++
	var cancel CancelFlag
	s.work.cancel = &cancel
	cancel.Cancel()
	if ok, err := s.projectIntegerBlock(values, 6); ok || err != ErrCanceled || r.RowCount != 0 {
		t.Fatalf("cancel %v %v", ok, err)
	}
	s.work.cancel = nil
	if ok, err := s.projectIntegerBlock(values, 6); !ok || err != nil || r.RowCount != 6 || r.resultBytesUsed != r.resultBytesLimit || s.payload != payload {
		t.Fatalf("admit %v %v bytes %d payload %d", ok, err, r.resultBytesUsed, s.payload)
	}
	for i, c := range r.Columns[0].Cells {
		if c.kind != TypeNumber || c.flag != cellInteger || int64(c.word) != values[i] {
			t.Fatalf("cell %d: %v", i, c)
		}
	}
}
