package query

import (
	"fmt"
	"math/rand/v2"
	"testing"
)

func buildWindowParallelInput(tb testing.TB, rows, partitions int) relationSpool {
	tb.Helper()
	rng := rand.New(rand.NewPCG(42, 1337))
	data := make([][]string, rows)
	for i := range rows {
		part := fmt.Sprintf(`"p%03d"`, rng.IntN(partitions))
		var ord string
		if i%17 == 0 {
			ord = "null"
		} else {
			ord = fmt.Sprintf("%d", rng.IntN(250)) // ties present for RANK/DENSE_RANK determinism
		}
		var val string
		if i%11 == 0 {
			val = "null"
		} else {
			val = fmt.Sprintf("%d", rng.IntN(1000)-200)
		}
		data[i] = []string{part, ord, val}
	}
	return buildSetTestSpool(tb, data)
}

func windowParallelPlan() windowPlan {
	runningFrame := windowRowsFrame{
		unit:  windowFrameRows,
		start: windowFrameBound{kind: windowUnboundedPreceding},
		end:   windowFrameBound{kind: windowCurrentRow},
	}
	slidingFrame := windowRowsFrame{
		unit:  windowFrameRows,
		start: windowFrameBound{kind: windowPreceding, offset: 4},
		end:   windowFrameBound{kind: windowFollowing, offset: 2},
	}
	return windowPlan{
		partition: []int{0},
		order: []windowOrderKey{
			{column: 1, descending: false, nulls: windowNullsLast},
		},
		functions: []windowFunctionSpec{
			{kind: windowRowNumber, column: -1},
			{kind: windowRank, column: -1},
			{kind: windowDenseRank, column: -1},
			{kind: windowSum, column: 2, frame: runningFrame},
			{kind: windowCount, column: 2, frame: runningFrame},
			{kind: windowAvg, column: 2, frame: slidingFrame},
			{kind: windowMin, column: 2, frame: slidingFrame},
			{kind: windowMax, column: 2, frame: slidingFrame},
			{kind: windowLag, column: 2, offset: 2},
			{kind: windowLead, column: 2, offset: 2},
		},
	}
}

func assertSpoolsEqual(t *testing.T, label string, got, want *relationSpool) {
	t.Helper()
	if got.rows != want.rows || len(got.columns) != len(want.columns) {
		t.Fatalf("%s shape mismatch: got (%d,%d) want (%d,%d)",
			label, got.rows, len(got.columns), want.rows, len(want.columns))
	}
	for c := range want.columns {
		for r := range want.rows {
			gs := got.scalarAt(c, r)
			ws := want.scalarAt(c, r)
			if gs.kind != ws.kind {
				t.Fatalf("%s col=%d row=%d kind mismatch: got %+v want %+v", label, c, r, gs, ws)
			}
			if gs.kind == kindNull {
				continue
			}
			if compareScalar(gs, ws) != 0 {
				t.Fatalf("%s col=%d row=%d value mismatch: got %+v want %+v", label, c, r, gs, ws)
			}
			if string(gs.raw) != string(ws.raw) {
				t.Fatalf("%s col=%d row=%d raw mismatch: got %q want %q", label, c, r, gs.raw, ws.raw)
			}
		}
	}
}

func TestWindowParallelParityAllWorkers(t *testing.T) {
	input := buildWindowParallelInput(t, 4096, 64)
	for _, tc := range []struct {
		name       string
		descending bool
		nulls      windowNullOrder
	}{
		{"asc_nulls_first", false, windowNullsFirst},
		{"asc_nulls_last", false, windowNullsLast},
		{"desc_nulls_first", true, windowNullsFirst},
		{"desc_nulls_last", true, windowNullsLast},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := windowParallelPlan()
			plan.order[0].descending = tc.descending
			plan.order[0].nulls = tc.nulls

			var refExec windowExecutor
			var refFrame statementFrame
			if err := refFrame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
				t.Fatal(err)
			}
			refCharge, err := refExec.execute(&input, &plan, &refFrame, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer refFrame.intermediate.release(refCharge)

			var arena windowParallelArena
			var parExec windowExecutor
			for _, w := range []int{1, 2, 4, 8, 16} {
				var parFrame statementFrame
				if err := parFrame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
					t.Fatal(err)
				}
				parCharge, err := parExec.executeParallel(&input, &plan, &parFrame, nil, w, &arena)
				if err != nil {
					t.Fatalf("w=%d: %v", w, err)
				}
				if parCharge != refCharge {
					t.Fatalf("w=%d charge mismatch: got %d want %d", w, parCharge, refCharge)
				}
				assertSpoolsEqual(t, fmt.Sprintf("%s/w=%d", tc.name, w), &parExec.result, &refExec.result)
				parFrame.intermediate.release(parCharge)
			}
		})
	}
}

func BenchmarkWindowParallel(b *testing.B) {
	input := buildWindowParallelInput(b, 16384, 64)
	plan := windowParallelPlan()
	for _, w := range []int{1, 2, 4, 8, 16} {
		b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
			var exec windowExecutor
			var arena windowParallelArena
			var frame statementFrame
			if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
				b.Fatal(err)
			}
			for range 2 {
				charge, err := exec.executeParallel(&input, &plan, &frame, nil, w, &arena)
				if err != nil {
					b.Fatal(err)
				}
				frame.intermediate.release(charge)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				charge, err := exec.executeParallel(&input, &plan, &frame, nil, w, &arena)
				if err != nil {
					b.Fatal(err)
				}
				windowSink += exec.result.rows
				frame.intermediate.release(charge)
			}
			b.ReportMetric(float64(input.rows)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
		})
	}
}
