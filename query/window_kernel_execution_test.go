package query

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestWindowKernelSlidingRowsAggregates(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{`"p"`, `1`, `1`},
		{`"p"`, `2`, `2.00`},
		{`"p"`, `3`, `null`},
		{`"p"`, `4`, `4`},
		{`"p"`, `5`, `8`},
	})
	frame := windowRowsFrame{
		start: windowFrameBound{kind: windowPreceding, offset: 1},
		end:   windowFrameBound{kind: windowFollowing, offset: 1},
	}
	plan := windowPlan{
		partition: []int{0},
		order:     []windowOrderKey{{column: 1, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{
			{kind: windowCount, column: -1, frame: frame},
			{kind: windowCount, column: 2, frame: frame},
			{kind: windowSum, column: 2, frame: frame},
			{kind: windowAvg, column: 2, frame: frame},
			{kind: windowMin, column: 2, frame: frame},
			{kind: windowMax, column: 2, frame: frame},
		},
	}
	result := runWindowTest(t, &input, &plan)
	assertSetRows(t, result, [][]string{
		{`2`, `2`, `3.00`, `1.5000000000000000`, `1`, `2.00`},
		{`3`, `2`, `3.00`, `1.5000000000000000`, `1`, `2.00`},
		{`3`, `2`, `6.00`, `3.0000000000000000`, `2.00`, `4`},
		{`3`, `2`, `12`, `6.0000000000000000`, `4`, `8`},
		{`2`, `2`, `12`, `6.0000000000000000`, `4`, `8`},
	})
}

func TestWindowKernelUnboundedFramesExactDecimalsAndEmptyFrame(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{`1`, `9007199254740992`},
		{`2`, `2.0`},
	})
	full := windowRowsFrame{
		start: windowFrameBound{kind: windowUnboundedPreceding},
		end:   windowFrameBound{kind: windowUnboundedFollowing},
	}
	future := windowRowsFrame{
		start: windowFrameBound{kind: windowFollowing, offset: 1},
		end:   windowFrameBound{kind: windowUnboundedFollowing},
	}
	plan := windowPlan{
		order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{
			{kind: windowSum, column: 1, frame: full},
			{kind: windowAvg, column: 1, frame: full},
			{kind: windowMin, column: 1, frame: full},
			{kind: windowMax, column: 1, frame: full},
			{kind: windowSum, column: 1, frame: future},
			{kind: windowCount, column: -1, frame: future},
		},
	}
	result := runWindowTest(t, &input, &plan)
	assertSetRows(t, result, [][]string{
		{`9007199254740994.0`, `4503599627370497.0000`, `2.0`, `9007199254740992`, `2.0`, `1`},
		{`9007199254740994.0`, `4503599627370497.0000`, `2.0`, `9007199254740992`, `null`, `0`},
	})
}

func TestWindowKernelLagLeadPreserveMissingAndOwnDefault(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{`1`, setTestMissing},
		{`2`, `"value"`},
	})
	defaultValue := windowTestScalar(t, `"fallback"`)
	plan := windowPlan{
		order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{
			{kind: windowLag, column: 1, offset: 1, defaultVal: defaultValue, hasDefault: true},
			{kind: windowLead, column: 1, offset: 1, defaultVal: defaultValue, hasDefault: true},
		},
	}
	result := runWindowTest(t, &input, &plan)
	if result.scalarAt(0, 1).kind != kindNull || result.scalarAt(0, 1).raw != nil {
		t.Fatal("LAG did not preserve the engine's missing marker")
	}
	assertSetRows(t, result, [][]string{
		{`"fallback"`, `"value"`},
		{setTestMissing, `"fallback"`},
	})
}

func TestWindowKernelValidationAndFrames(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{{`1`}})
	validFrame := windowRowsFrame{
		start: windowFrameBound{kind: windowPreceding, offset: 1},
		end:   windowFrameBound{kind: windowCurrentRow},
	}
	tests := []windowPlan{
		{partition: []int{1}},
		{order: []windowOrderKey{{column: 0, nulls: windowNullOrder(9)}}},
		{functions: []windowFunctionSpec{{kind: windowFunctionKind(99), column: -1}}},
		{functions: []windowFunctionSpec{{kind: windowRowNumber, column: 0}}},
		{functions: []windowFunctionSpec{{kind: windowLag, column: 1}}},
		{functions: []windowFunctionSpec{{kind: windowSum, column: 0, frame: windowRowsFrame{
			start: windowFrameBound{kind: windowFollowing, offset: 2},
			end:   windowFrameBound{kind: windowFollowing, offset: 1},
		}}}},
		{functions: []windowFunctionSpec{{kind: windowCount, column: -1, offset: 1, frame: validFrame}}},
		{functions: []windowFunctionSpec{{kind: windowNTile, column: -1}}},
		{functions: []windowFunctionSpec{{kind: windowNthValue, column: 0, frame: validFrame}}},
		{functions: []windowFunctionSpec{{kind: windowFirstValue, column: 0, nth: 1, frame: validFrame}}},
		{functions: []windowFunctionSpec{{kind: windowRowNumber, column: -1,
			nullTreatment: windowIgnoreNulls}}},
		{functions: []windowFunctionSpec{{kind: windowLag, column: 0, fromLast: true}}},
		{functions: []windowFunctionSpec{{kind: windowFirstValue, column: 0, frame: validFrame,
			fromLast: true}}},
		{functions: []windowFunctionSpec{{kind: windowSum, column: 0, frame: validFrame,
			nullTreatment: windowIgnoreNulls}}},
		{functions: []windowFunctionSpec{{kind: windowLead, column: 0,
			nullTreatment: windowNullTreatment(9)}}},
		{functions: []windowFunctionSpec{{kind: windowRowNumber, column: -1,
			hasFilter: true}}},
		{functions: []windowFunctionSpec{{kind: windowCount, column: -1, frame: validFrame,
			distinct: true}}},
		{functions: []windowFunctionSpec{{kind: windowSum, column: 0, frame: validFrame,
			hasFilter: true, filterColumn: 1}}},
		{functions: []windowFunctionSpec{{kind: windowSum, column: 0, frame: validFrame,
			hasFilter: true, filterColumn: 0}}},
		{functions: []windowFunctionSpec{{kind: windowSum, column: 0, frame: validFrame,
			filterColumn: 1}}},
		{functions: []windowFunctionSpec{{kind: windowFirstValue, column: 0, frame: windowRowsFrame{
			unit: windowFrameUnit(9), start: validFrame.start, end: validFrame.end,
		}}}},
		{functions: []windowFunctionSpec{{kind: windowCount, column: -1, frame: windowRowsFrame{
			start: validFrame.start, end: validFrame.end,
			exclusion: windowFrameExclusion(9),
		}}}},
		{functions: []windowFunctionSpec{{kind: windowCount, column: -1, frame: windowRowsFrame{
			unit: windowFrameRange,
			start: windowFrameBound{
				kind: windowPreceding, rangeOffset: windowTestScalar(t, `1`),
			},
			end: windowFrameBound{kind: windowCurrentRow},
		}}}},
		{order: []windowOrderKey{{column: 0}, {column: 0}}, functions: []windowFunctionSpec{{
			kind: windowCount, column: -1, frame: windowRowsFrame{
				unit: windowFrameRange,
				start: windowFrameBound{
					kind: windowPreceding, rangeOffset: windowTestScalar(t, `1`),
				},
				end: windowFrameBound{kind: windowCurrentRow},
			},
		}}},
		{order: []windowOrderKey{{column: 0}}, functions: []windowFunctionSpec{{
			kind: windowCount, column: -1, frame: windowRowsFrame{
				unit: windowFrameRange,
				start: windowFrameBound{
					kind: windowPreceding, rangeOffset: windowTestScalar(t, `-1`),
				},
				end: windowFrameBound{kind: windowCurrentRow},
			},
		}}},
		{order: []windowOrderKey{{column: 0}}, functions: []windowFunctionSpec{{
			kind: windowCount, column: -1, frame: windowRowsFrame{
				unit: windowFrameRange,
				start: windowFrameBound{
					kind: windowPreceding, rangeOffset: windowTestScalar(t, `"x"`),
				},
				end: windowFrameBound{kind: windowCurrentRow},
			},
		}}},
		{functions: []windowFunctionSpec{{kind: windowCount, column: -1, frame: windowRowsFrame{
			start: windowFrameBound{
				kind: windowPreceding, offset: 1, rangeOffset: windowTestScalar(t, `1`),
			},
			end: windowFrameBound{kind: windowCurrentRow},
		}}}},
	}
	for at := range tests {
		var executor windowExecutor
		var frame statementFrame
		if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
			t.Fatal(err)
		}
		if _, err := executor.execute(&input, &tests[at], &frame, nil); !errors.Is(err, errWindowPlan) &&
			!errors.Is(err, errWindowFrame) {
			t.Fatalf("invalid plan %d error = %v", at, err)
		}
		if executor.result.rows != 0 || frame.intermediate.used != 0 {
			t.Fatalf("invalid plan %d published rows/bytes %d/%d",
				at, executor.result.rows, frame.intermediate.used)
		}
	}

	malformed := input
	malformed.columns[0] = spoolColumn{}
	plan := windowPlan{functions: []windowFunctionSpec{{kind: windowRowNumber, column: -1}}}
	var executor windowExecutor
	var frame statementFrame
	if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		t.Fatal(err)
	}
	if _, err := executor.execute(&malformed, &plan, &frame, nil); !errors.Is(err, errWindowInput) {
		t.Fatalf("malformed input error = %v", err)
	}

	mixed := buildSetTestSpool(t, [][]string{{`1`}, {`"x"`}})
	rangePlan := windowPlan{
		order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{{kind: windowCount, column: -1, frame: windowRowsFrame{
			unit: windowFrameRange,
			start: windowFrameBound{
				kind: windowPreceding, rangeOffset: windowTestScalar(t, `1`),
			},
			end: windowFrameBound{kind: windowCurrentRow},
		}}},
	}
	var mixedExecutor windowExecutor
	var mixedFrame statementFrame
	if err := mixedFrame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		t.Fatal(err)
	}
	if _, err := mixedExecutor.execute(&mixed, &rangePlan, &mixedFrame, nil); !errors.Is(err, errWindowPlan) {
		t.Fatalf("mixed RANGE ORDER BY error = %v", err)
	}
	if mixedExecutor.result.rows != 0 || mixedFrame.intermediate.used != 0 {
		t.Fatalf("mixed RANGE published rows/bytes %d/%d",
			mixedExecutor.result.rows, mixedFrame.intermediate.used)
	}
}

func TestWindowKernelAliasRejectionPreservesInput(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{{`2`}, {`1`}})
	plan := windowPlan{
		order:     []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{{kind: windowRowNumber, column: -1}},
	}
	var executor windowExecutor
	var frame statementFrame
	if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		t.Fatal(err)
	}
	charge, err := executor.execute(&input, &plan, &frame, nil)
	if err != nil {
		t.Fatal(err)
	}
	frame.intermediate.release(charge)
	want := executor.result.testRows()
	wantCaps := executor.testCapacities()
	if _, err := executor.execute(&executor.result, &plan, &frame, nil); !errors.Is(err, errWindowAlias) {
		t.Fatalf("alias error = %v", err)
	}
	if got := executor.result.testRows(); !equalSetTestRows(got, want) {
		t.Fatalf("alias rejection mutated input: got %v, want %v", got, want)
	}
	if got := executor.testCapacities(); got != wantCaps {
		t.Fatalf("alias rejection changed high-water: got %+v, want %+v", got, wantCaps)
	}
}

func TestWindowKernelBudgetAdmissionPrecedesGrowth(t *testing.T) {
	input := buildWindowRows(t, 128)
	frameSpec := windowRowsFrame{
		start: windowFrameBound{kind: windowPreceding, offset: 4},
		end:   windowFrameBound{kind: windowFollowing, offset: 3},
	}
	excludedFrame := frameSpec
	excludedFrame.exclusion = windowExcludeGroup
	rangeOffset := windowTestScalar(t, `2.5`)
	rangeFrame := windowRowsFrame{
		unit: windowFrameRange,
		start: windowFrameBound{
			kind: windowPreceding, rangeOffset: rangeOffset,
		},
		end: windowFrameBound{
			kind: windowFollowing, rangeOffset: rangeOffset,
		},
	}
	plan := windowPlan{
		partition: []int{0},
		order:     []windowOrderKey{{column: 1, nulls: windowNullsLast}},
		functions: []windowFunctionSpec{
			{kind: windowSum, column: 2, frame: frameSpec},
			{kind: windowSum, column: 2, frame: excludedFrame, distinct: true,
				hasFilter: true, filterColumn: 3},
			{kind: windowMin, column: 2, frame: excludedFrame},
			{kind: windowCount, column: -1, frame: rangeFrame},
		},
	}
	shape, err := input.measureWindowExecution(&plan, nil)
	if err != nil {
		t.Fatal(err)
	}
	var executor windowExecutor
	before := executor.testCapacities()
	var frame statementFrame
	if err := frame.begin(ExecOptions{IntermediateBytes: shape.workCharge - 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := executor.execute(&input, &plan, &frame, nil); !errors.Is(err, ErrIntermediateBudget) {
		t.Fatalf("workspace budget error = %v, want %v", err, ErrIntermediateBudget)
	}
	if got := executor.testCapacities(); got != before {
		t.Fatalf("failed workspace admission grew %+v to %+v", before, got)
	}
	if frame.intermediate.used != 0 || executor.result.rows != 0 {
		t.Fatalf("workspace failure retained rows/bytes %d/%d",
			executor.result.rows, frame.intermediate.used)
	}

	if err := frame.begin(ExecOptions{IntermediateBytes: shape.workCharge}); err != nil {
		t.Fatal(err)
	}
	if _, err := executor.execute(&input, &plan, &frame, nil); !errors.Is(err, ErrIntermediateBudget) {
		t.Fatalf("result budget error = %v, want %v", err, ErrIntermediateBudget)
	}
	if cap(executor.result.columns) != 0 || executor.result.dataCapacity() != 0 {
		t.Fatal("failed result admission grew result storage")
	}
	if frame.intermediate.used != 0 {
		t.Fatalf("result failure retained %d budget bytes", frame.intermediate.used)
	}
}

func TestWindowKernelSinglePassPayloadBudgetExact(t *testing.T) {
	input := buildWindowRows(t, 64)
	plan := windowPlan{
		partition: []int{0},
		order:     []windowOrderKey{{column: 1, nulls: windowNullsLast}},
		functions: []windowFunctionSpec{
			{kind: windowRowNumber, column: -1},
			{kind: windowSum, column: 2, frame: windowRowsFrame{
				start: windowFrameBound{kind: windowUnboundedPreceding},
				end:   windowFrameBound{kind: windowCurrentRow},
			}},
		},
	}
	shape, err := input.measureWindowExecution(&plan, nil)
	if err != nil {
		t.Fatal(err)
	}
	// First measure exact charge with an unbounded frame.
	var probe windowExecutor
	var unbounded statementFrame
	if err := unbounded.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		t.Fatal(err)
	}
	exactCharge, err := probe.execute(&input, &plan, &unbounded, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := relationSpoolRetainedBytes(shape.rows, shape.functions, int64(probe.result.dataBytes())); exactCharge != got {
		t.Fatalf("exact charge = %d, want %d", exactCharge, got)
	}
	unbounded.intermediate.release(exactCharge)

	// One byte below workCharge + exactCharge must fail mid-walk with
	// ErrIntermediateBudget and unwind both budget and newly grown storage.
	var failExec windowExecutor
	var tight statementFrame
	if err := tight.begin(ExecOptions{IntermediateBytes: shape.workCharge + exactCharge - 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := failExec.execute(&input, &plan, &tight, nil); !errors.Is(err, ErrIntermediateBudget) {
		t.Fatalf("exact-1 budget error = %v, want %v", err, ErrIntermediateBudget)
	}
	if tight.intermediate.used != 0 || failExec.result.rows != 0 ||
		cap(failExec.result.columns) != 0 || failExec.result.dataCapacity() != 0 {
		t.Fatalf("mid-walk budget failure retained state: used=%d rows=%d cap=%d/%d",
			tight.intermediate.used, failExec.result.rows,
			cap(failExec.result.columns), failExec.result.dataCapacity())
	}

	// Exact workCharge + exactCharge must succeed despite quantum reservation
	// clamping and leave only exactCharge retained after workspace release.
	var okExec windowExecutor
	if err := tight.begin(ExecOptions{IntermediateBytes: shape.workCharge + exactCharge}); err != nil {
		t.Fatal(err)
	}
	gotCharge, err := okExec.execute(&input, &plan, &tight, nil)
	if err != nil {
		t.Fatalf("exact budget execution failed: %v", err)
	}
	if gotCharge != exactCharge || tight.intermediate.used != exactCharge {
		t.Fatalf("charge/used = %d/%d, want %d", gotCharge, tight.intermediate.used, exactCharge)
	}
	tight.intermediate.release(gotCharge)
	if tight.intermediate.used != 0 {
		t.Fatalf("budget leaked %d bytes after release", tight.intermediate.used)
	}
}

func TestWindowKernelRangeWideExponentBudgetFailureIsAtomic(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{{`1`}, {`2`}})
	offset := windowTestScalar(t, `1e999999999999999999999999999999999999`)
	plan := windowPlan{
		order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{{kind: windowCount, column: -1, frame: windowRowsFrame{
			unit: windowFrameRange,
			start: windowFrameBound{
				kind: windowPreceding, rangeOffset: offset,
			},
			end: windowFrameBound{kind: windowCurrentRow},
		}}},
	}
	var executor windowExecutor
	var frame statementFrame
	if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		t.Fatal(err)
	}
	if _, err := executor.execute(&input, &plan, &frame, nil); !errors.Is(err, ErrAggregateBudget) {
		t.Fatalf("wide RANGE budget error = %v, want %v", err, ErrAggregateBudget)
	}
	if executor.result.rows != 0 || frame.intermediate.used != 0 {
		t.Fatalf("wide RANGE failure published rows/bytes %d/%d",
			executor.result.rows, frame.intermediate.used)
	}
}

func TestWindowKernelCancellationNoPartialAndReuse(t *testing.T) {
	input := buildWindowRows(t, 4096)
	plan := windowStressPlan()
	var executor windowExecutor
	var frame statementFrame
	if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		t.Fatal(err)
	}
	var cancel CancelFlag
	cancel.Cancel()
	before := executor.testCapacities()
	if _, err := executor.execute(&input, &plan, &frame, &cancel); !errors.Is(err, ErrCanceled) {
		t.Fatalf("pre-cancel error = %v", err)
	}
	if got := executor.testCapacities(); got != before {
		t.Fatalf("pre-cancel grew %+v to %+v", before, got)
	}
	cancel.Reset()
	charge, err := executor.execute(&input, &plan, &frame, &cancel)
	if err != nil {
		t.Fatalf("reuse after cancellation: %v", err)
	}
	frame.intermediate.release(charge)
}

func TestWindowKernelPreparedReuseZeroAllocAndRelease(t *testing.T) {
	input := buildWindowRows(t, 256)
	plan := windowStressPlan()
	var executor windowExecutor
	run := func() {
		var frame statementFrame
		if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
			panic(err)
		}
		charge, err := executor.execute(&input, &plan, &frame, nil)
		if err != nil {
			panic(err)
		}
		windowSink += executor.result.rows
		frame.intermediate.release(charge)
	}
	run()
	run()
	if allocations := alloctest.PerRun(300, run); allocations != 0 {
		t.Fatalf("warmed window execution allocated %.2f times, want 0", allocations)
	}
	if executor.testCapacities() == (windowTestCapacities{}) {
		t.Fatal("test did not establish high-water storage")
	}
	executor.release()
	executor.release()
	if got := executor.testCapacities(); got != (windowTestCapacities{}) {
		t.Fatalf("Release retained high-water: %+v", got)
	}
	run()
}

func TestWindowKernelWideDecimalAggregation(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{`1`, `123456789012345678901234567890.125`},
		{`2`, `-99999999999999999999999999999.875`},
	})
	frameSpec := windowRowsFrame{
		start: windowFrameBound{kind: windowUnboundedPreceding},
		end:   windowFrameBound{kind: windowUnboundedFollowing},
	}
	plan := windowPlan{
		order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{
			{kind: windowSum, column: 1, frame: frameSpec},
			{kind: windowAvg, column: 1, frame: frameSpec},
		},
	}
	result := runWindowTest(t, &input, &plan)
	assertSetRows(t, result, [][]string{
		{`23456789012345678901234567890.250`, `11728394506172839450617283945.125`},
		{`23456789012345678901234567890.250`, `11728394506172839450617283945.125`},
	})
}

func TestWindowKernelDecimalOutputNormalization(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{{`1`, `1.2`}, {`2`, `1.8`}})
	frameSpec := windowRowsFrame{
		start: windowFrameBound{kind: windowUnboundedPreceding},
		end:   windowFrameBound{kind: windowUnboundedFollowing},
	}
	plan := windowPlan{
		order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{
			{kind: windowSum, column: 1, frame: frameSpec},
			{kind: windowAvg, column: 1, frame: frameSpec},
		},
	}
	assertSetRows(t, runWindowTest(t, &input, &plan), [][]string{
		{`3.0`, `1.5000000000000000`}, {`3.0`, `1.5000000000000000`},
	})
}

// TestWindowKernelAverageMatchesPostgreSQLNumericDivision pins the window
// AVG against PostgreSQL 16's numeric_div output.
func TestWindowKernelAverageMatchesPostgreSQLNumericDivision(t *testing.T) {
	tests := []struct {
		coefficient int64
		scale       int64
		count       int64
		want        string
	}{
		{1, 0, 2, `0.50000000000000000000`},
		{1, 0, 3, `0.33333333333333333333`},
		{2, 0, 3, `0.66666666666666666667`},
		{-1, 0, 8, `-0.12500000000000000000`},
		{506612146037681, 9, 84, `6031096976639059523810`},
		{1, 0, 562949953421312, `0.00000000000000177635683940025046`},
		{3, 0, 281474976710656, `0.00000000000001065814103640150279`},
	}
	for iteration, test := range tests {
		var executor windowExecutor
		executor.numberOut = make([]byte, 0, 512)
		executor.aggregateBudget.begin(defaultAggregateBytes)
		executor.aggregate.n = int(test.count)
		executor.aggregate.sum = decimalSum{
			set: true, smallCoeff: test.coefficient, smallScale: test.scale,
			digits: intDigits64(test.coefficient),
		}
		if err := executor.scales.add(int32(max(-test.scale, 0))); err != nil {
			t.Fatal(err)
		}
		got, err := executor.windowExactCell(windowAvg, false)
		if err != nil {
			t.Fatalf("iteration %d average: %v", iteration, err)
		}
		if string(got.raw) != test.want {
			t.Fatalf("iteration %d (%d*10^%d)/%d = %s, want %s",
				iteration, test.coefficient, test.scale, test.count, got.raw, test.want)
		}
	}
}

func TestWindowKernelDifferentialRandomIntegerFrames(t *testing.T) {
	random := rand.New(rand.NewSource(0x71ad0))
	for iteration := range 300 {
		rows := 1 + random.Intn(24)
		data := make([][]string, rows)
		for row := range data {
			value := fmt.Sprintf("%d", random.Intn(21)-10)
			if random.Intn(5) == 0 {
				value = `null`
			}
			order := fmt.Sprintf("%d", random.Intn(7)-3)
			if random.Intn(9) == 0 {
				order = setTestMissing
			}
			filters := [...]string{`true`, `false`, `null`, setTestMissing}
			data[row] = []string{
				fmt.Sprintf("%d", random.Intn(3)), order, value,
				filters[random.Intn(len(filters))],
			}
		}
		input := buildSetTestSpool(t, data)
		preceding, following := random.Intn(4), random.Intn(4)
		frameSpec := windowRowsFrame{exclusion: windowFrameExclusion(random.Intn(4))}
		frameSpec.unit = windowFrameUnit(random.Intn(3))
		if frameSpec.unit == windowFrameRange {
			switch random.Intn(3) {
			case 0:
				frameSpec.start.kind = windowUnboundedPreceding
				frameSpec.end.kind = windowCurrentRow
			case 1:
				frameSpec.start.kind = windowCurrentRow
				frameSpec.end.kind = windowCurrentRow
			default:
				frameSpec.start = windowFrameBound{
					kind: windowPreceding, rangeOffset: windowTestScalar(t, fmt.Sprintf("%d", preceding)),
				}
				frameSpec.end = windowFrameBound{
					kind: windowFollowing, rangeOffset: windowTestScalar(t, fmt.Sprintf("%d", following)),
				}
			}
		} else {
			frameSpec.start = windowFrameBound{kind: windowPreceding, offset: preceding}
			frameSpec.end = windowFrameBound{kind: windowFollowing, offset: following}
		}
		plan := windowPlan{
			partition: []int{0},
			order: []windowOrderKey{{
				column: 1, descending: random.Intn(2) == 0,
				nulls: windowNullOrder(random.Intn(2)),
			}},
			functions: []windowFunctionSpec{
				{kind: windowRowNumber, column: -1},
				{kind: windowRank, column: -1},
				{kind: windowDenseRank, column: -1},
				{kind: windowNTile, column: -1, buckets: 1 + random.Intn(8)},
				{kind: windowPercentRank, column: -1},
				{kind: windowCumeDist, column: -1},
				{kind: windowLag, column: 2, offset: random.Intn(4),
					nullTreatment: windowNullTreatment(random.Intn(2))},
				{kind: windowLead, column: 2, offset: random.Intn(4),
					nullTreatment: windowNullTreatment(random.Intn(2))},
				{kind: windowCount, column: -1, frame: frameSpec},
				{kind: windowCount, column: 2, frame: frameSpec},
				{kind: windowCount, column: 2, frame: frameSpec,
					hasFilter: true, filterColumn: 3},
				{kind: windowCount, column: -1, frame: frameSpec,
					hasFilter: true, filterColumn: 3},
				{kind: windowSum, column: 2, frame: frameSpec},
				{kind: windowCount, column: 2, frame: frameSpec, distinct: true,
					hasFilter: true, filterColumn: 3},
				{kind: windowSum, column: 2, frame: frameSpec, distinct: true,
					hasFilter: true, filterColumn: 3},
				{kind: windowMin, column: 2, frame: frameSpec},
				{kind: windowMax, column: 2, frame: frameSpec},
				{kind: windowFirstValue, column: 2, frame: frameSpec,
					nullTreatment: windowNullTreatment(random.Intn(2))},
				{kind: windowLastValue, column: 2, frame: frameSpec,
					nullTreatment: windowNullTreatment(random.Intn(2))},
				{kind: windowNthValue, column: 2, nth: 2, frame: frameSpec,
					nullTreatment: windowNullTreatment(random.Intn(2)),
					fromLast:      random.Intn(2) != 0},
			},
		}
		result := runWindowTest(t, &input, &plan)
		want := referenceWindowIntegerRows(t, &input, &plan)
		if got := result.testRows(); !equalSetTestRows(got, want) {
			t.Fatalf("iteration %d\nframe=%+v\ndata=%v\ngot=%v\nwant=%v",
				iteration, frameSpec, data, got, want)
		}
	}
}

func TestWindowKernelRaceIndependentExecutorsAndConcurrentCancellation(t *testing.T) {
	input := buildWindowRows(t, 2048)
	plan := windowStressPlan()
	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			var executor windowExecutor
			for range 8 {
				var frame statementFrame
				if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
					t.Error(err)
					return
				}
				charge, err := executor.execute(&input, &plan, &frame, nil)
				if err != nil {
					t.Error(err)
					return
				}
				frame.intermediate.release(charge)
			}
		})
	}
	workers.Wait()

	var executor windowExecutor
	var frame statementFrame
	if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		t.Fatal(err)
	}
	var cancel CancelFlag
	done := make(chan error, 1)
	go func() {
		charge, err := executor.execute(&input, &plan, &frame, &cancel)
		if err == nil {
			frame.intermediate.release(charge)
		}
		done <- err
	}()
	cancel.Cancel()
	err := <-done
	if err != nil && !errors.Is(err, ErrCanceled) {
		t.Fatalf("concurrent cancellation error = %v", err)
	}
	if errors.Is(err, ErrCanceled) &&
		(executor.result.rows != 0 || frame.intermediate.used != 0) {
		t.Fatalf("canceled execution retained rows/bytes %d/%d",
			executor.result.rows, frame.intermediate.used)
	}
}

func TestWindowKernelOverflowGuards(t *testing.T) {
	if _, ok := windowExtremaEntries(math.MaxInt); ok {
		t.Fatal("extrema tree admitted MaxInt rows")
	}
	if _, ok := windowScaleDifference(math.MaxInt64, math.MinInt64); ok {
		t.Fatal("RANGE scale subtraction overflow was admitted")
	}
	if _, err := windowDistinctCapacity(math.MaxInt); !errors.Is(err, errWindowSize) {
		t.Fatalf("distinct capacity overflow = %v, want %v", err, errWindowSize)
	}
	input := relationSpool{rows: math.MaxInt}
	plan := windowPlan{functions: []windowFunctionSpec{{kind: windowRowNumber, column: -1}}}
	if _, err := input.measureWindowExecution(&plan, nil); !errors.Is(err, errWindowSize) {
		t.Fatalf("row workspace overflow = %v, want %v", err, errWindowSize)
	}
	groupsPlan := windowPlan{functions: []windowFunctionSpec{{
		kind: windowCount, column: -1,
		frame: windowRowsFrame{
			unit: windowFrameGroups,
			end:  windowFrameBound{kind: windowCurrentRow},
		},
	}}}
	if _, err := input.measureWindowExecution(&groupsPlan, nil); !errors.Is(err, errWindowSize) {
		t.Fatalf("group workspace overflow = %v, want %v", err, errWindowSize)
	}
	invalidFrames := []windowRowsFrame{
		{start: windowFrameBound{kind: windowUnboundedFollowing}, end: windowFrameBound{kind: windowUnboundedFollowing}},
		{start: windowFrameBound{kind: windowCurrentRow}, end: windowFrameBound{kind: windowUnboundedPreceding}},
		{start: windowFrameBound{kind: windowCurrentRow, offset: 1}, end: windowFrameBound{kind: windowUnboundedFollowing}},
	}
	for _, frame := range invalidFrames {
		if err := validateWindowFrame(frame); !errors.Is(err, errWindowFrame) {
			t.Fatalf("invalid frame %+v error = %v", frame, err)
		}
	}
}
