package storeio

import (
	"errors"
	"testing"
)

func TestPackedProjectionResume(t *testing.T) {
	var scratch compactStreamScratch
	var values [139]int64
	for i := range values {
		values[i] = int64(i%13) - 6
	}
	e := scratch.encodeDeltaPack(0, values[:])
	v := compactStreamView{kind: e.kind, count: int32(e.count), data: e.data}
	var fields [1]UnifiedProjectionField
	for start := range values {
		c := PrimaryGraphCursor{row: start}
		p := UnifiedProjectionProgress{}
		next := start
		visit := func(i uint64, f []UnifiedProjectionField) error {
			if int(i) != next-start || f[0].Kind != UnifiedProjectionFieldInteger || f[0].Integer != values[next] {
				t.Fatalf("row %d ordinal %d field %v", next, i, f[0])
			}
			next++
			return nil
		}
		for _, limit := range []int{1, 32, 65, -1} {
			stopped, err := c.visitIntegerProjection(&v, len(values), limit, &p, fields[:], visit, nil)
			want := len(values)
			if limit > 0 {
				want = min(want, start+limit)
			}
			n := want - start
			if err != nil || next != want || c.row != want || stopped != (limit == n) || p != (UnifiedProjectionProgress{Scanned: n, Matched: n, NativeMatched: n}) {
				t.Fatalf("start %d limit %d row %d progress %+v stopped %v err %v", start, limit, c.row, p, stopped, err)
			}
			if !stopped {
				break
			}
		}
	}
}

func TestPackedProjectionStopsBeforeBadRow(t *testing.T) {
	var scratch compactStreamScratch
	var values [70]int64
	e := scratch.encodeDeltaPack(0, values[:])
	v := compactStreamView{kind: e.kind, count: int32(e.count), data: e.data[:len(e.data)-1]}
	var c PrimaryGraphCursor
	var p UnifiedProjectionProgress
	var fields [1]UnifiedProjectionField
	failure := errors.New("visitor stopped")
	visit := func(i uint64, _ []UnifiedProjectionField) error {
		if i == 17 {
			return failure
		}
		return nil
	}
	if _, err := c.visitIntegerProjection(&v, len(values), -1, &p, fields[:], visit, nil); err != failure || c.row != 17 {
		t.Fatalf("row %d err %v", c.row, err)
	}
	stopped, err := c.visitIntegerProjection(&v, len(values), -1, &p, fields[:], func(uint64, []UnifiedProjectionField) error { return nil }, nil)
	if stopped || err != nil || c.row != 64 || p.Scanned != 64 {
		t.Fatalf("truncated block row %d progress %+v err %v", c.row, p, err)
	}
}

func TestPackedProjectionBatchLimitAndDecline(t *testing.T) {
	var scratch compactStreamScratch
	var values [145]int64
	for i := range values {
		values[i] = int64(i%23) - 11
	}
	e := scratch.encodeDeltaPack(0, values[:])
	v := compactStreamView{kind: e.kind, count: int32(e.count), data: e.data}
	for _, decline := range []bool{false, true} {
		c := PrimaryGraphCursor{row: 50}
		var p UnifiedProjectionProgress
		var fields [1]UnifiedProjectionField
		next, calls := 50, 0
		batch := func(block [compactStreamRestart]int64, n int) (bool, error) {
			calls++
			if n != min(134-next, compactStreamRestart-next%compactStreamRestart) {
				t.Fatalf("row %d count %d", next, n)
			}
			if decline && calls == 2 {
				return false, nil
			}
			for _, x := range block[:n] {
				if x != values[next] {
					t.Fatalf("row %d got %d", next, x)
				}
				next++
			}
			return true, nil
		}
		visit := func(i uint64, f []UnifiedProjectionField) error {
			if !decline || i != uint64(next-50) || f[0].Integer != values[next] {
				t.Fatalf("unexpected scalar row %d ordinal %d", next, i)
			}
			next++
			return nil
		}
		stopped, err := c.visitIntegerProjection(&v, len(values), 84, &p, fields[:], visit, batch)
		if err != nil || !stopped || next != 134 || c.row != 134 || calls < 2 || p != (UnifiedProjectionProgress{Scanned: 84, Matched: 84, NativeMatched: 84}) {
			t.Fatalf("calls %d row %d progress %+v stopped %v err %v", calls, c.row, p, stopped, err)
		}
	}
}

func TestLinearProjectionBatch(t *testing.T) {
	var fields [1]UnifiedProjectionField
	var c PrimaryGraphCursor
	var p UnifiedProjectionProgress
	next := 7
	c.row = next
	batch := func(block [compactStreamRestart]int64, n int) (bool, error) {
		for _, x := range block[:n] {
			if x != int64(500-2*next) {
				t.Fatalf("row %d value %d", next, x)
			}
			next++
		}
		return true, nil
	}
	for _, v := range []compactStreamView{prefixIntegerDescriptor(t, 140, 500, -2, "x", "", 0), prefixIntegerDescriptor(t, 140, 500, -2, "", "", 4)} {
		stopped, err := c.visitIntegerProjection(&v, 140, 99, &p, fields[:], nil, batch)
		if stopped || err != nil || c.row != 7 || next != 7 {
			t.Fatalf("accepted noncanonical integer %v %v", stopped, err)
		}
	}
	v := barePrefixIntegerDescriptor(t, 140, 500, -2)
	stopped, err := c.visitIntegerProjection(&v, 140, 99, &p, fields[:], nil, batch)
	if !stopped || err != nil || c.row != 106 || next != 106 || p.NativeMatched != 99 {
		t.Fatalf("row %d progress %+v stopped %v error %v", c.row, p, stopped, err)
	}
}
