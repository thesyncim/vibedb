package query

import (
	"fmt"
	"math"
	"math/rand"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func naiveWindowExtreme(vals []int64, valid []bool, frame windowRowsFrame, isMax bool) (out []int64, outOK []bool) {
	n := len(vals)
	out = make([]int64, n)
	outOK = make([]bool, n)
	for pos := range n {
		lo := resolveWindowBoundIndex(frame.start, pos, n, false)
		hi := resolveWindowBoundIndex(frame.end, pos, n, true)
		if hi < lo {
			hi = lo
		}
		have := false
		var best int64
		for i := lo; i < hi; i++ {
			if !valid[i] {
				continue
			}
			v := vals[i]
			if !have || (isMax && v >= best) || (!isMax && v <= best) {
				best = v
				have = true
			}
		}
		out[pos] = best
		outOK[pos] = have
	}
	return out, outOK
}

func TestWindowKernelMonotonicInt64Parity(t *testing.T) {
	rng := rand.New(rand.NewSource(0x5eed1234))
	const n = 256
	partVals := make([]int, n)
	ordVals := make([]int, n)
	vals := make([]int64, n)
	valid := make([]bool, n)
	rows := make([][]string, n)

	for i := range n {
		p := i / 64
		partVals[i] = p
		ordVals[i] = n - i // reverse order tests sort permutation
		switch i % 17 {
		case 0:
			valid[i] = false
		case 1:
			vals[i] = math.MinInt64
			valid[i] = true
		case 2:
			vals[i] = math.MaxInt64
			valid[i] = true
		case 3, 4:
			vals[i] = 42 // forced ties
			valid[i] = true
		default:
			if p == 3 {
				valid[i] = false // all-null partition
			} else {
				vals[i] = int64(rng.Intn(50) - 25)
				valid[i] = true
			}
		}
		valStr := "null"
		if valid[i] {
			valStr = strconv.FormatInt(vals[i], 10)
		}
		rows[i] = []string{
			strconv.Itoa(partVals[i]),
			strconv.Itoa(ordVals[i]),
			valStr,
		}
	}
	input := buildSetTestSpool(t, rows)

	frames := []struct {
		name  string
		frame windowRowsFrame
	}{
		{"k0_current_row", windowRowsFrame{
			start: windowFrameBound{kind: windowCurrentRow},
			end:   windowFrameBound{kind: windowCurrentRow},
		}},
		{"k1_preceding_current", windowRowsFrame{
			start: windowFrameBound{kind: windowPreceding, offset: 1},
			end:   windowFrameBound{kind: windowCurrentRow},
		}},
		{"k7_preceding_current", windowRowsFrame{
			start: windowFrameBound{kind: windowPreceding, offset: 7},
			end:   windowFrameBound{kind: windowCurrentRow},
		}},
		{"k1000_preceding_current", windowRowsFrame{
			start: windowFrameBound{kind: windowPreceding, offset: 1000},
			end:   windowFrameBound{kind: windowCurrentRow},
		}},
		{"unbounded_preceding_current", windowRowsFrame{
			start: windowFrameBound{kind: windowUnboundedPreceding},
			end:   windowFrameBound{kind: windowCurrentRow},
		}},
		{"current_to_m9_following", windowRowsFrame{
			start: windowFrameBound{kind: windowCurrentRow},
			end:   windowFrameBound{kind: windowFollowing, offset: 9},
		}},
		{"k5_preceding_to_m3_following", windowRowsFrame{
			start: windowFrameBound{kind: windowPreceding, offset: 5},
			end:   windowFrameBound{kind: windowFollowing, offset: 3},
		}},
		{"k5_preceding_to_k2_preceding", windowRowsFrame{
			start: windowFrameBound{kind: windowPreceding, offset: 5},
			end:   windowFrameBound{kind: windowPreceding, offset: 2},
		}},
		{"m2_following_to_m5_following", windowRowsFrame{
			start: windowFrameBound{kind: windowFollowing, offset: 2},
			end:   windowFrameBound{kind: windowFollowing, offset: 5},
		}},
		{"unbounded_both", windowRowsFrame{
			start: windowFrameBound{kind: windowUnboundedPreceding},
			end:   windowFrameBound{kind: windowUnboundedFollowing},
		}},
	}

	// Build expected per-partition slices ordered ascending by ordVals.
	type pSlice struct {
		origRows []int
		vals     []int64
		valid    []bool
	}
	parts := make([]pSlice, 4)
	for p := range 4 {
		lo := p * 64
		hi := (p + 1) * 64
		// ordVals is strictly decreasing, so reversing restores sorted order.
		for i := hi - 1; i >= lo; i-- {
			parts[p].origRows = append(parts[p].origRows, i)
			parts[p].vals = append(parts[p].vals, vals[i])
			parts[p].valid = append(parts[p].valid, valid[i])
		}
	}

	var exec windowExecutor
	var sf statementFrame
	if err := sf.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		t.Fatal(err)
	}

	for _, fc := range frames {
		for _, kind := range []windowFunctionKind{windowMin, windowMax} {
			isMax := kind == windowMax
			name := fmt.Sprintf("%s_max=%v", fc.name, isMax)
			t.Run(name, func(t *testing.T) {
				plan := windowPlan{
					partition: []int{0},
					order:     []windowOrderKey{{column: 1, nulls: windowNullsLast}},
					functions: []windowFunctionSpec{{kind: kind, column: 2, frame: fc.frame}},
				}
				charge, err := exec.execute(&input, &plan, &sf, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer sf.intermediate.release(charge)
				res := exec.relation()
				for p := range 4 {
					wantV, wantOK := naiveWindowExtreme(parts[p].vals, parts[p].valid, fc.frame, isMax)
					for pos, origRow := range parts[p].origRows {
						got := res.scalarAt(0, origRow)
						if !wantOK[pos] {
							if got.kind != kindNull {
								t.Fatalf("p=%d pos=%d orig=%d got=%+v, want NULL", p, pos, origRow, got)
							}
							continue
						}
						if got.kind != kindNumber || !got.isInt || got.ival != wantV[pos] {
							t.Fatalf("p=%d pos=%d orig=%d got=%+v, want int64(%d)", p, pos, origRow, got, wantV[pos])
						}
					}
				}
			})
		}
	}
}

func TestWindowKernelMonotonicInt64ZeroAllocsWarm(t *testing.T) {
	input := buildWindowRows(t, 2048)
	frames := []windowRowsFrame{
		{
			start: windowFrameBound{kind: windowPreceding, offset: 16},
			end:   windowFrameBound{kind: windowCurrentRow},
		},
		{
			start: windowFrameBound{kind: windowPreceding, offset: 16},
			end:   windowFrameBound{kind: windowFollowing, offset: 8},
		},
	}
	for _, fr := range frames {
		for _, kind := range []windowFunctionKind{windowMin, windowMax} {
			plan := windowPlan{
				partition: []int{0},
				order:     []windowOrderKey{{column: 1, descending: true, nulls: windowNullsLast}},
				functions: []windowFunctionSpec{{kind: kind, column: 2, frame: fr}},
			}
			var exec windowExecutor
			var sf statementFrame
			if err := sf.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
				t.Fatal(err)
			}
			charge, err := exec.execute(&input, &plan, &sf, nil)
			if err != nil {
				t.Fatal(err)
			}
			sf.intermediate.release(charge)
			allocs := alloctest.PerRun(50, func() {
				c, err := exec.execute(&input, &plan, &sf, nil)
				if err != nil {
					panic(err)
				}
				windowSink += exec.result.rows
				sf.intermediate.release(c)
			})
			if allocs != 0 {
				t.Fatalf("kind=%d allocs/run = %.2f, want 0", kind, allocs)
			}
		}
	}
}

func BenchmarkWindowKernelMonotonicInt64(b *testing.B) {
	input := buildWindowRows(b, 65536)
	cases := []struct {
		name  string
		kind  windowFunctionKind
		frame windowRowsFrame
	}{
		{"min_64k_k16", windowMin, windowRowsFrame{
			start: windowFrameBound{kind: windowPreceding, offset: 16},
			end:   windowFrameBound{kind: windowCurrentRow},
		}},
		{"max_64k_k1024", windowMax, windowRowsFrame{
			start: windowFrameBound{kind: windowPreceding, offset: 1024},
			end:   windowFrameBound{kind: windowCurrentRow},
		}},
		{"min_64k_p16_f8", windowMin, windowRowsFrame{
			start: windowFrameBound{kind: windowPreceding, offset: 16},
			end:   windowFrameBound{kind: windowFollowing, offset: 8},
		}},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			plan := windowPlan{
				partition: []int{0},
				order:     []windowOrderKey{{column: 1, descending: true, nulls: windowNullsLast}},
				functions: []windowFunctionSpec{{kind: tc.kind, column: 2, frame: tc.frame}},
			}
			benchmarkWindowPlan(b, &input, &plan)
		})
	}
}

func BenchmarkWindowKernelWalkExtremeDirect(b *testing.B) {
	const rows = 65536
	input := buildWindowRows(b, rows)
	frame := windowRowsFrame{
		start: windowFrameBound{kind: windowPreceding, offset: 16},
		end:   windowFrameBound{kind: windowCurrentRow},
	}
	spec := windowFunctionSpec{kind: windowMin, column: 2, frame: frame}
	plan := windowPlan{
		partition: []int{0},
		order:     []windowOrderKey{{column: 1, descending: true, nulls: windowNullsLast}},
		functions: []windowFunctionSpec{spec},
	}
	shape, err := input.measureWindowExecution(&plan, nil)
	if err != nil {
		b.Fatal(err)
	}
	var exec windowExecutor
	var sf statementFrame
	if err := sf.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		b.Fatal(err)
	}
	if err := exec.prepare(shape, nil); err != nil {
		b.Fatal(err)
	}
	for i := range rows {
		exec.order[i] = i
	}
	if err := exec.result.beginGrow(rows, 1); err != nil {
		b.Fatal(err)
	}
	baseCharge := relationSpoolRetainedBytes(rows, 1, 0)
	writer := windowOutputWriter{
		dst:        &exec.result,
		frame:      &sf,
		baseCharge: baseCharge,
		initialCap: windowInitialDataHint(rows, 1),
	}

	b.Run("monotonic_int64_ring_64k", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			sf.intermediate.release(writer.reservedPayload)
			writer.reservedPayload = 0
			writer.payload = 0
			exec.result.resetSlabs()
			handled, err := exec.tryWalkInt64Extreme(&input, spec, 0, 0, rows, &writer, nil)
			if err != nil || !handled {
				b.Fatalf("handled=%v err=%v", handled, err)
			}
		}
		sf.intermediate.release(writer.reservedPayload)
		writer.reservedPayload = 0
	})

	b.Run("generic_scalar_deque_64k", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			sf.intermediate.release(writer.reservedPayload)
			writer.reservedPayload = 0
			writer.payload = 0
			exec.result.resetSlabs()
			exec.deque = exec.deque[:0]
			head, lo, hi, group := 0, 0, 0, 0
			for position := 0; position < rows; position++ {
				sel, err := exec.resolveWindowFrameSelection(&input, plan.order, spec.frame, 0, position, rows, &group, nil)
				if err != nil {
					b.Fatal(err)
				}
				for hi < sel.hi {
					row := exec.order[hi]
					if val, inc := input.windowAggregateValue(spec, row); inc {
						for len(exec.deque) > head {
							last := input.scalarAt(spec.column, exec.order[exec.deque[len(exec.deque)-1]])
							if compareWindowExtreme(spec.order, last, val) < 0 {
								break
							}
							exec.deque = exec.deque[:len(exec.deque)-1]
						}
						exec.deque = append(exec.deque, hi)
					}
					hi++
				}
				for lo < sel.lo {
					if head < len(exec.deque) && exec.deque[head] == lo {
						head++
					}
					lo++
				}
				cell := nullCell()
				if head < len(exec.deque) {
					cell = cellFromScalar(input.scalarAt(spec.column, exec.order[exec.deque[head]]))
				}
				if err := writer.put(0, exec.order[position], cell); err != nil {
					b.Fatal(err)
				}
			}
		}
		sf.intermediate.release(writer.reservedPayload)
		writer.reservedPayload = 0
	})
}

func TestWindowKernelRadixSortParity(t *testing.T) {
	rng := rand.New(rand.NewSource(0x7a1d10))
	const n = 300
	intRows := make([][]string, n)
	decRows := make([][]string, n)
	partPool := []string{"null", "-100", "-1", "0", "1", "100", strconv.FormatInt(math.MinInt64, 10), strconv.FormatInt(math.MaxInt64, 10)}
	decPool := []string{"null", "-12.50", "-0.0", "0", "0.00", "1.5", "1.50", "2.25", "10", "100.000"}

	for i := range n {
		intRows[i] = []string{
			partPool[rng.Intn(len(partPool))],
			partPool[rng.Intn(len(partPool))],
		}
		decRows[i] = []string{
			decPool[rng.Intn(len(decPool))],
			decPool[rng.Intn(len(decPool))],
		}
	}
	datasets := []struct {
		name  string
		spool relationSpool
	}{
		{"int64_edges", buildSetTestSpool(t, intRows)},
		{"mixed_compact_decimals", buildSetTestSpool(t, decRows)},
	}

	plans := []struct {
		name string
		plan windowPlan
	}{
		{"part_only", windowPlan{partition: []int{0}}},
		{"ord_asc_nulls_first", windowPlan{order: []windowOrderKey{{column: 1, descending: false, nulls: windowNullsFirst}}}},
		{"ord_asc_nulls_last", windowPlan{order: []windowOrderKey{{column: 1, descending: false, nulls: windowNullsLast}}}},
		{"ord_desc_nulls_first", windowPlan{order: []windowOrderKey{{column: 1, descending: true, nulls: windowNullsFirst}}}},
		{"ord_desc_nulls_last", windowPlan{order: []windowOrderKey{{column: 1, descending: true, nulls: windowNullsLast}}}},
		{"part_ord_asc_nf", windowPlan{partition: []int{0}, order: []windowOrderKey{{column: 1, descending: false, nulls: windowNullsFirst}}}},
		{"part_ord_asc_nl", windowPlan{partition: []int{0}, order: []windowOrderKey{{column: 1, descending: false, nulls: windowNullsLast}}}},
		{"part_ord_desc_nf", windowPlan{partition: []int{0}, order: []windowOrderKey{{column: 1, descending: true, nulls: windowNullsFirst}}}},
		{"part_ord_desc_nl", windowPlan{partition: []int{0}, order: []windowOrderKey{{column: 1, descending: true, nulls: windowNullsLast}}}},
	}

	for _, ds := range datasets {
		for _, pc := range plans {
			t.Run(ds.name+"/"+pc.name, func(t *testing.T) {
				var exec windowExecutor
				exec.order = make([]int, n)
				exec.sortScratch = make([]int, n)
				exec.radixPartKeys = make([]uint64, n)
				exec.radixOrdKeys = make([]uint64, n)
				exec.radixPartNull = make([]byte, n)
				exec.radixOrdNull = make([]byte, n)
				for i := range n {
					exec.order[i] = i
				}
				handled, err := exec.tryRadixSortRows(&ds.spool, &pc.plan, nil)
				if err != nil {
					t.Fatalf("tryRadixSortRows err: %v", err)
				}
				if !handled {
					t.Fatalf("expected radix fast path to handle %s/%s", ds.name, pc.name)
				}
				got := append([]int(nil), exec.order...)

				// Compare against exact reference ordering (with rowIdx stability tie-break).
				for i := 1; i < n; i++ {
					cmp, err := ds.spool.compareWindowRows(&pc.plan, got[i-1], got[i], nil)
					if err != nil {
						t.Fatal(err)
					}
					if cmp > 0 {
						t.Fatalf("out of order at %d: row %d > row %d", i, got[i-1], got[i])
					}
					if cmp == 0 && got[i-1] > got[i] {
						t.Fatalf("stability violated at %d: row %d before row %d", i, got[i-1], got[i])
					}
				}
			})
		}
	}
}

func TestWindowKernelRadixSortZeroAllocsWarm(t *testing.T) {
	input := buildWindowRows(t, 2048)
	plan := windowPlan{
		partition: []int{0},
		order:     []windowOrderKey{{column: 1, descending: true, nulls: windowNullsLast}},
		functions: []windowFunctionSpec{{kind: windowMin, column: 2, frame: windowRowsFrame{
			start: windowFrameBound{kind: windowPreceding, offset: 16},
			end:   windowFrameBound{kind: windowCurrentRow},
		}}},
	}
	shape, err := input.measureWindowExecution(&plan, nil)
	if err != nil {
		t.Fatal(err)
	}
	var exec windowExecutor
	if err := exec.prepare(shape, nil); err != nil {
		t.Fatal(err)
	}
	allocs := alloctest.PerRun(50, func() {
		for i := range exec.order {
			exec.order[i] = i
		}
		handled, err := exec.tryRadixSortRows(&input, &plan, nil)
		if err != nil || !handled {
			t.Fatalf("handled=%v err=%v", handled, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("tryRadixSortRows allocs/run = %.2f, want 0", allocs)
	}
}

func BenchmarkWindowKernelSortRowsDirect(b *testing.B) {
	const rows = 65536
	input := buildWindowRows(b, rows)
	plan := windowPlan{
		partition: []int{0},
		order:     []windowOrderKey{{column: 1, descending: true, nulls: windowNullsLast}},
		functions: []windowFunctionSpec{{kind: windowMin, column: 2, frame: windowRowsFrame{
			start: windowFrameBound{kind: windowPreceding, offset: 16},
			end:   windowFrameBound{kind: windowCurrentRow},
		}}},
	}
	shape, err := input.measureWindowExecution(&plan, nil)
	if err != nil {
		b.Fatal(err)
	}
	var exec windowExecutor
	if err := exec.prepare(shape, nil); err != nil {
		b.Fatal(err)
	}

	b.Run("radix_lsd_64k", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			for i := range rows {
				exec.order[i] = i
			}
			handled, err := exec.tryRadixSortRows(&input, &plan, nil)
			if err != nil || !handled {
				b.Fatalf("handled=%v err=%v", handled, err)
			}
		}
	})

	b.Run("merge_generic_64k", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			for i := range rows {
				exec.order[i] = i
			}
			// Disable radix fast path locally by clearing radix buffers.
			saved := exec.radixPartKeys
			exec.radixPartKeys = nil
			if err := exec.sortRows(&input, &plan, nil); err != nil {
				b.Fatal(err)
			}
			exec.radixPartKeys = saved
		}
	})
}
