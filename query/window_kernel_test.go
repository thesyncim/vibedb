package query

import (
	"reflect"
	"runtime"
	"slices"
	"testing"
	"time"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestWindowKernelRankingOffsetsStableOrderAndPartitions(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{`"b"`, `2`, `"x"`, `20`},
		{`"a"`, `1`, `"z"`, `10`},
		{`"a"`, `1.0`, `"z"`, `15`},
		{`"a"`, `null`, `"n"`, `5`},
		{`"b"`, `1`, `"x"`, `null`},
		{`"a"`, `2`, `"a"`, `25`},
		{`"a"`, `2.00`, `"b"`, `30`},
	})
	defaultValue := windowTestScalar(t, `-1`)
	plan := windowPlan{
		partition: []int{0},
		order: []windowOrderKey{
			{column: 1, nulls: windowNullsLast},
			{column: 2, descending: true, nulls: windowNullsFirst},
		},
		functions: []windowFunctionSpec{
			{kind: windowRowNumber, column: -1},
			{kind: windowRank, column: -1},
			{kind: windowDenseRank, column: -1},
			{kind: windowLag, column: 3, offset: 1, defaultVal: defaultValue, hasDefault: true},
			{kind: windowLead, column: 3, offset: 1, defaultVal: defaultValue, hasDefault: true},
		},
	}
	result := runWindowTest(t, &input, &plan)
	assertSetRows(t, result, [][]string{
		{`2`, `2`, `2`, `null`, `-1`},
		{`1`, `1`, `1`, `-1`, `15`},
		{`2`, `1`, `1`, `10`, `30`},
		{`5`, `5`, `4`, `25`, `-1`},
		{`1`, `1`, `1`, `-1`, `20`},
		{`4`, `4`, `3`, `30`, `5`},
		{`3`, `3`, `2`, `15`, `25`},
	})
}

func TestWindowKernelExplicitNullOrderingAndStablePeers(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{setTestMissing, `10`},
		{`null`, `20`},
		{`1`, `30`},
	})
	plan := windowPlan{
		order: []windowOrderKey{{column: 0, descending: true, nulls: windowNullsLast}},
		functions: []windowFunctionSpec{
			{kind: windowRowNumber, column: -1},
			{kind: windowRank, column: -1},
			{kind: windowDenseRank, column: -1},
			{kind: windowLag, column: 1, offset: 1},
		},
	}
	result := runWindowTest(t, &input, &plan)
	assertSetRows(t, result, [][]string{
		{`2`, `2`, `2`, `30`},
		{`3`, `2`, `2`, `10`},
		{`1`, `1`, `1`, `null`},
	})
}

func TestWindowKernelDistributionFunctions(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{`1`}, {`1.0`}, {`2`}, {`3`}, {`3.00`}, {`3e0`}, {`4`},
	})
	plan := windowPlan{
		order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{
			{kind: windowNTile, column: -1, buckets: 3},
			{kind: windowPercentRank, column: -1},
			{kind: windowCumeDist, column: -1},
		},
	}
	result := runWindowTest(t, &input, &plan)
	assertSetRows(t, result, [][]string{
		{`1`, `0`, `0.2857142857142857142857142857142857`},
		{`1`, `0`, `0.2857142857142857142857142857142857`},
		{`1`, `0.3333333333333333333333333333333333`, `0.4285714285714285714285714285714286`},
		{`2`, `0.5`, `0.8571428571428571428571428571428571`},
		{`2`, `0.5`, `0.8571428571428571428571428571428571`},
		{`3`, `0.5`, `0.8571428571428571428571428571428571`},
		{`3`, `1`, `1`},
	})

	short := buildSetTestSpool(t, [][]string{{`1`}, {`2`}, {`3`}})
	shortPlan := windowPlan{
		order:     plan.order,
		functions: []windowFunctionSpec{{kind: windowNTile, column: -1, buckets: 8}},
	}
	assertSetRows(t, runWindowTest(t, &short, &shortPlan), [][]string{{`1`}, {`2`}, {`3`}})

	singletonPlan := windowPlan{functions: []windowFunctionSpec{
		{kind: windowPercentRank, column: -1},
		{kind: windowCumeDist, column: -1},
	}}
	assertSetRows(t, runWindowTest(t, &relationSpool{rows: 1}, &singletonPlan), [][]string{{`0`, `1`}})
}

func TestWindowKernelFrameValueFunctionsPreserveNullAndMissing(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{`1`, setTestMissing},
		{`2`, `"b"`},
		{`3`, `null`},
		{`4`, `"d"`},
	})
	frameSpec := windowRowsFrame{
		start: windowFrameBound{kind: windowPreceding, offset: 1},
		end:   windowFrameBound{kind: windowFollowing, offset: 1},
	}
	plan := windowPlan{
		order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{
			{kind: windowFirstValue, column: 1, frame: frameSpec},
			{kind: windowLastValue, column: 1, frame: frameSpec},
			{kind: windowNthValue, column: 1, nth: 2, frame: frameSpec},
			{kind: windowNthValue, column: 1, nth: 5, frame: frameSpec},
		},
	}
	result := runWindowTest(t, &input, &plan)
	assertSetRows(t, result, [][]string{
		{setTestMissing, `"b"`, `"b"`, `null`},
		{setTestMissing, `null`, `"b"`, `null`},
		{`"b"`, `"d"`, `null`, `null`},
		{`null`, `"d"`, `"d"`, `null`},
	})
	if result.scalarAt(0, 0).raw != nil || result.scalarAt(0, 1).raw != nil {
		t.Fatal("FIRST_VALUE did not preserve missing source ownership")
	}
}

func TestWindowKernelNullTreatmentOffsetsAndZeroOffset(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{`4`, `"d"`},
		{`1`, setTestMissing},
		{`3`, `null`},
		{`2`, `"b"`},
		{`5`, `"e"`},
	})
	fallback := windowTestScalar(t, `"fallback"`)
	plan := windowPlan{
		order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{
			{kind: windowLag, column: 1, offset: 1, defaultVal: fallback, hasDefault: true},
			{kind: windowLag, column: 1, offset: 1, defaultVal: fallback, hasDefault: true,
				nullTreatment: windowIgnoreNulls},
			{kind: windowLead, column: 1, offset: 1, defaultVal: fallback, hasDefault: true,
				nullTreatment: windowIgnoreNulls},
			{kind: windowLag, column: 1, offset: 2, defaultVal: fallback, hasDefault: true,
				nullTreatment: windowIgnoreNulls},
			{kind: windowLead, column: 1, offset: 0, nullTreatment: windowIgnoreNulls},
		},
	}
	result := runWindowTest(t, &input, &plan)
	assertSetRows(t, result, [][]string{
		{`null`, `"b"`, `"e"`, `"fallback"`, `"d"`},
		{`"fallback"`, `"fallback"`, `"b"`, `"fallback"`, setTestMissing},
		{`"b"`, `"b"`, `"d"`, `"fallback"`, `null`},
		{setTestMissing, `"fallback"`, `"d"`, `"fallback"`, `"b"`},
		{`"d"`, `"d"`, `"fallback"`, `"b"`, `"e"`},
	})
	if result.scalarAt(4, 1).kind != kindNull || result.scalarAt(4, 1).raw != nil {
		t.Fatal("IGNORE NULLS offset zero did not preserve selected missing value")
	}
}

func TestWindowKernelNullTreatmentFrameValuesFromFirstAndLast(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{`4`, `"d"`},
		{`1`, setTestMissing},
		{`3`, `null`},
		{`2`, `"b"`},
		{`5`, `"e"`},
	})
	full := windowRowsFrame{
		start: windowFrameBound{kind: windowUnboundedPreceding},
		end:   windowFrameBound{kind: windowUnboundedFollowing},
	}
	plan := windowPlan{
		order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{
			{kind: windowFirstValue, column: 1, frame: full},
			{kind: windowFirstValue, column: 1, frame: full, nullTreatment: windowIgnoreNulls},
			{kind: windowLastValue, column: 1, frame: full, nullTreatment: windowIgnoreNulls},
			{kind: windowNthValue, column: 1, nth: 2, frame: full},
			{kind: windowNthValue, column: 1, nth: 2, frame: full,
				nullTreatment: windowIgnoreNulls},
			{kind: windowNthValue, column: 1, nth: 3, frame: full, fromLast: true},
			{kind: windowNthValue, column: 1, nth: 3, frame: full,
				nullTreatment: windowIgnoreNulls, fromLast: true},
		},
	}
	result := runWindowTest(t, &input, &plan)
	for row, got := range result.testRows() {
		want := []string{setTestMissing, `"b"`, `"e"`, `"b"`, `"d"`, `null`, `"b"`}
		if !slices.Equal(got, want) {
			t.Fatalf("row %d = %v, want %v", row, got, want)
		}
	}
	if result.scalarAt(0, 0).kind != kindNull || result.scalarAt(0, 0).raw != nil {
		t.Fatal("RESPECT NULLS did not preserve selected missing value")
	}
}

func TestWindowKernelIgnoreNullsAllNullPartition(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{`1`, setTestMissing}, {`2`, `null`}, {`3`, setTestMissing},
	})
	fallback := windowTestScalar(t, `"fallback"`)
	full := windowRowsFrame{
		start: windowFrameBound{kind: windowUnboundedPreceding},
		end:   windowFrameBound{kind: windowUnboundedFollowing},
	}
	plan := windowPlan{
		order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{
			{kind: windowLag, column: 1, offset: 1, defaultVal: fallback, hasDefault: true,
				nullTreatment: windowIgnoreNulls},
			{kind: windowLead, column: 1, offset: 1, defaultVal: fallback, hasDefault: true,
				nullTreatment: windowIgnoreNulls},
			{kind: windowFirstValue, column: 1, frame: full, nullTreatment: windowIgnoreNulls},
			{kind: windowLastValue, column: 1, frame: full, nullTreatment: windowIgnoreNulls},
			{kind: windowNthValue, column: 1, nth: 1, frame: full,
				nullTreatment: windowIgnoreNulls, fromLast: true},
		},
	}
	assertSetRows(t, runWindowTest(t, &input, &plan), [][]string{
		{`"fallback"`, `"fallback"`, `null`, `null`, `null`},
		{`"fallback"`, `"fallback"`, `null`, `null`, `null`},
		{`"fallback"`, `"fallback"`, `null`, `null`, `null`},
	})
}

func TestWindowKernelIgnoreNullsComposesWithExclusionAndSortedPositions(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{`2`, `null`}, {`1`, `"a"`}, {`2.0`, `"b"`},
		{`3`, setTestMissing}, {`2.00`, `"c"`}, {`4`, `"d"`},
	})
	frame := windowRowsFrame{
		unit:      windowFrameGroups,
		start:     windowFrameBound{kind: windowUnboundedPreceding},
		end:       windowFrameBound{kind: windowUnboundedFollowing},
		exclusion: windowExcludeTies,
	}
	plan := windowPlan{
		order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{
			{kind: windowFirstValue, column: 1, frame: frame, nullTreatment: windowIgnoreNulls},
			{kind: windowLastValue, column: 1, frame: frame, nullTreatment: windowIgnoreNulls},
			{kind: windowNthValue, column: 1, nth: 2, frame: frame,
				nullTreatment: windowIgnoreNulls, fromLast: true},
		},
	}
	got := runWindowTest(t, &input, &plan).testRows()
	want := referenceWindowIntegerRows(t, &input, &plan)
	if !equalSetTestRows(got, want) {
		t.Fatalf("got=%v\nwant=%v", got, want)
	}
}

func TestWindowKernelAggregateFilterAndDistinctExactSemantics(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{`1`, `1`, `true`},
		{`2`, `1.0`, `true`},
		{`3`, `2`, `false`},
		{`4`, `2.00`, `true`},
		{`5`, `null`, `true`},
		{`6`, `3`, setTestMissing},
		{`7`, `3.0`, `true`},
		{`8`, `3e0`, `true`},
	})
	full := windowRowsFrame{
		start: windowFrameBound{kind: windowUnboundedPreceding},
		end:   windowFrameBound{kind: windowUnboundedFollowing},
	}
	plan := windowPlan{
		order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{
			{kind: windowCount, column: -1, frame: full, hasFilter: true, filterColumn: 2},
			{kind: windowCount, column: 1, frame: full, hasFilter: true, filterColumn: 2},
			{kind: windowCount, column: 1, frame: full, hasFilter: true, filterColumn: 2,
				distinct: true},
			{kind: windowSum, column: 1, frame: full, hasFilter: true, filterColumn: 2},
			{kind: windowSum, column: 1, frame: full, hasFilter: true, filterColumn: 2,
				distinct: true},
			{kind: windowAvg, column: 1, frame: full, hasFilter: true, filterColumn: 2,
				distinct: true},
			{kind: windowMin, column: 1, frame: full, hasFilter: true, filterColumn: 2,
				distinct: true},
			{kind: windowMax, column: 1, frame: full, hasFilter: true, filterColumn: 2,
				distinct: true},
		},
	}
	result := runWindowTest(t, &input, &plan)
	for row, got := range result.testRows() {
		want := []string{`6`, `5`, `3`, `10.00`, `6.00`, `2.0000000000000000`, `1`, `3.0`}
		if !slices.Equal(got, want) {
			t.Fatalf("row %d = %v, want %v", row, got, want)
		}
	}

	containers := buildSetTestSpool(t, [][]string{
		{`1`, `{"a":1}`}, {`2`, `{"a":1}`}, {`3`, `[1,2]`},
		{`4`, `null`}, {`5`, setTestMissing},
	})
	containerPlan := windowPlan{functions: []windowFunctionSpec{{
		kind: windowCount, column: 1, frame: full, distinct: true,
	}}}
	assertSetRows(t, runWindowTest(t, &containers, &containerPlan), [][]string{
		{`2`}, {`2`}, {`2`}, {`2`}, {`2`},
	})
}

func TestWindowKernelDistinctFilterSlidingExclusionDifferential(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{`2`, `1`, `true`}, {`1`, `1`, `true`}, {`2.0`, `2`, `false`},
		{`3`, `2`, `true`}, {`2.00`, `3`, `true`}, {`4`, `3`, `null`},
		{`5`, `4`, `true`},
	})
	frame := windowRowsFrame{
		unit:      windowFrameGroups,
		start:     windowFrameBound{kind: windowPreceding, offset: 1},
		end:       windowFrameBound{kind: windowFollowing, offset: 1},
		exclusion: windowExcludeTies,
	}
	plan := windowPlan{
		order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{
			{kind: windowCount, column: 1, frame: frame, hasFilter: true, filterColumn: 2,
				distinct: true},
			{kind: windowSum, column: 1, frame: frame, hasFilter: true, filterColumn: 2,
				distinct: true},
			{kind: windowMin, column: 1, frame: frame, hasFilter: true, filterColumn: 2,
				distinct: true},
			{kind: windowMax, column: 1, frame: frame, hasFilter: true, filterColumn: 2,
				distinct: true},
		},
	}
	got := runWindowTest(t, &input, &plan).testRows()
	want := referenceWindowIntegerRows(t, &input, &plan)
	if !equalSetTestRows(got, want) {
		t.Fatalf("got=%v\nwant=%v", got, want)
	}
}

func TestWindowKernelDistinctEmptyFrame(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{{`1`, `1`, `true`}, {`2`, `1.0`, `true`}})
	future := windowRowsFrame{
		start: windowFrameBound{kind: windowFollowing, offset: 1},
		end:   windowFrameBound{kind: windowFollowing, offset: 1},
	}
	plan := windowPlan{
		order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{
			{kind: windowCount, column: 1, frame: future, distinct: true},
			{kind: windowSum, column: 1, frame: future, distinct: true},
			{kind: windowAvg, column: 1, frame: future, distinct: true},
		},
	}
	assertSetRows(t, runWindowTest(t, &input, &plan), [][]string{
		{`1`, `1`, `1.00000000000000000000`}, {`0`, `null`, `null`},
	})
}

func TestWindowKernelGroupsFrames(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{`1`, `1`}, {`1.0`, `2`}, {`2`, `10`},
		{`3`, `100`}, {`3.0`, `200`}, {`3e0`, `300`}, {`4`, `1000`},
	})
	groupsFrame := windowRowsFrame{
		unit:  windowFrameGroups,
		start: windowFrameBound{kind: windowPreceding, offset: 1},
		end:   windowFrameBound{kind: windowCurrentRow},
	}
	plan := windowPlan{
		order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{
			{kind: windowCount, column: -1, frame: groupsFrame},
			{kind: windowSum, column: 1, frame: groupsFrame},
			{kind: windowFirstValue, column: 1, frame: groupsFrame},
			{kind: windowLastValue, column: 1, frame: groupsFrame},
			{kind: windowNthValue, column: 1, nth: 2, frame: groupsFrame},
		},
	}
	result := runWindowTest(t, &input, &plan)
	assertSetRows(t, result, [][]string{
		{`2`, `3`, `1`, `2`, `2`},
		{`2`, `3`, `1`, `2`, `2`},
		{`3`, `13`, `1`, `10`, `2`},
		{`4`, `610`, `10`, `300`, `100`},
		{`4`, `610`, `10`, `300`, `100`},
		{`4`, `610`, `10`, `300`, `100`},
		{`4`, `1600`, `100`, `1000`, `200`},
	})
}

func TestWindowKernelGroupsFrameBounds(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{`1`}, {`1.0`}, {`2`}, {`3`}, {`3.0`}, {`3e0`}, {`4`},
	})
	tests := []struct {
		name  string
		frame windowRowsFrame
		want  []string
	}{
		{
			name: "unbounded preceding to current group",
			frame: windowRowsFrame{unit: windowFrameGroups,
				start: windowFrameBound{kind: windowUnboundedPreceding},
				end:   windowFrameBound{kind: windowCurrentRow}},
			want: []string{`2`, `2`, `3`, `6`, `6`, `6`, `7`},
		},
		{
			name: "current group to unbounded following",
			frame: windowRowsFrame{unit: windowFrameGroups,
				start: windowFrameBound{kind: windowCurrentRow},
				end:   windowFrameBound{kind: windowUnboundedFollowing}},
			want: []string{`7`, `7`, `5`, `4`, `4`, `4`, `1`},
		},
		{
			name: "one preceding to one following",
			frame: windowRowsFrame{unit: windowFrameGroups,
				start: windowFrameBound{kind: windowPreceding, offset: 1},
				end:   windowFrameBound{kind: windowFollowing, offset: 1}},
			want: []string{`3`, `3`, `6`, `5`, `5`, `5`, `4`},
		},
		{
			name: "two following to unbounded following",
			frame: windowRowsFrame{unit: windowFrameGroups,
				start: windowFrameBound{kind: windowFollowing, offset: 2},
				end:   windowFrameBound{kind: windowUnboundedFollowing}},
			want: []string{`4`, `4`, `1`, `0`, `0`, `0`, `0`},
		},
		{
			name: "unbounded preceding to two preceding",
			frame: windowRowsFrame{unit: windowFrameGroups,
				start: windowFrameBound{kind: windowUnboundedPreceding},
				end:   windowFrameBound{kind: windowPreceding, offset: 2}},
			want: []string{`0`, `0`, `0`, `2`, `2`, `2`, `3`},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			plan := windowPlan{
				order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
				functions: []windowFunctionSpec{{
					kind: windowCount, column: -1, frame: test.frame,
				}},
			}
			want := make([][]string, len(test.want))
			for row := range test.want {
				want[row] = []string{test.want[row]}
			}
			assertSetRows(t, runWindowTest(t, &input, &plan), want)
		})
	}
}

func TestWindowKernelFrameExclusions(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{setTestMissing, `10`}, {`null`, `20`}, {`1`, `1`}, {`1.0`, `2`}, {`2`, `4`},
	})
	full := func(exclusion windowFrameExclusion) windowRowsFrame {
		return windowRowsFrame{
			start:     windowFrameBound{kind: windowUnboundedPreceding},
			end:       windowFrameBound{kind: windowUnboundedFollowing},
			exclusion: exclusion,
		}
	}
	tests := []struct {
		name      string
		exclusion windowFrameExclusion
		want      [][]string
	}{
		{
			name: "no others", exclusion: windowExcludeNoOthers,
			want: [][]string{
				{`5`, `37`, `1`, `20`, `10`, `4`, `20`},
				{`5`, `37`, `1`, `20`, `10`, `4`, `20`},
				{`5`, `37`, `1`, `20`, `10`, `4`, `20`},
				{`5`, `37`, `1`, `20`, `10`, `4`, `20`},
				{`5`, `37`, `1`, `20`, `10`, `4`, `20`},
			},
		},
		{
			name: "current row", exclusion: windowExcludeCurrentRow,
			want: [][]string{
				{`4`, `27`, `1`, `20`, `20`, `4`, `1`},
				{`4`, `17`, `1`, `10`, `10`, `4`, `1`},
				{`4`, `36`, `2`, `20`, `10`, `4`, `20`},
				{`4`, `35`, `1`, `20`, `10`, `4`, `20`},
				{`4`, `33`, `1`, `20`, `10`, `2`, `20`},
			},
		},
		{
			name: "group", exclusion: windowExcludeGroup,
			want: [][]string{
				{`3`, `7`, `1`, `4`, `1`, `4`, `2`},
				{`3`, `7`, `1`, `4`, `1`, `4`, `2`},
				{`3`, `34`, `4`, `20`, `10`, `4`, `20`},
				{`3`, `34`, `4`, `20`, `10`, `4`, `20`},
				{`4`, `33`, `1`, `20`, `10`, `2`, `20`},
			},
		},
		{
			name: "ties", exclusion: windowExcludeTies,
			want: [][]string{
				{`4`, `17`, `1`, `10`, `10`, `4`, `1`},
				{`4`, `27`, `1`, `20`, `20`, `4`, `1`},
				{`4`, `35`, `1`, `20`, `10`, `4`, `20`},
				{`4`, `36`, `2`, `20`, `10`, `4`, `20`},
				{`5`, `37`, `1`, `20`, `10`, `4`, `20`},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			frame := full(test.exclusion)
			plan := windowPlan{
				order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
				functions: []windowFunctionSpec{
					{kind: windowCount, column: -1, frame: frame},
					{kind: windowSum, column: 1, frame: frame},
					{kind: windowMin, column: 1, frame: frame},
					{kind: windowMax, column: 1, frame: frame},
					{kind: windowFirstValue, column: 1, frame: frame},
					{kind: windowLastValue, column: 1, frame: frame},
					{kind: windowNthValue, column: 1, nth: 2, frame: frame},
				},
			}
			assertSetRows(t, runWindowTest(t, &input, &plan), test.want)
		})
	}
}

func TestWindowKernelFrameExclusionsUseSortedPositionsWithUnsortedInput(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{`2`, `4`}, {`null`, `20`}, {`1.0`, `2`}, {setTestMissing, `10`}, {`1`, `1`},
	})
	full := func(exclusion windowFrameExclusion) windowRowsFrame {
		return windowRowsFrame{
			start:     windowFrameBound{kind: windowUnboundedPreceding},
			end:       windowFrameBound{kind: windowUnboundedFollowing},
			exclusion: exclusion,
		}
	}
	plan := windowPlan{
		order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{
			{kind: windowSum, column: 1, frame: full(windowExcludeCurrentRow)},
			{kind: windowMax, column: 1, frame: full(windowExcludeCurrentRow)},
			{kind: windowSum, column: 1, frame: full(windowExcludeTies)},
			{kind: windowMax, column: 1, frame: full(windowExcludeTies)},
		},
	}
	assertSetRows(t, runWindowTest(t, &input, &plan), [][]string{
		{`33`, `20`, `37`, `20`},
		{`17`, `10`, `27`, `20`},
		{`35`, `20`, `36`, `20`},
		{`27`, `20`, `17`, `10`},
		{`36`, `20`, `35`, `20`},
	})
}

func TestWindowKernelFrameExclusionAverageAndEmptyFrame(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{{`1`, `2`}, {`1.0`, `4`}, {`2`, `6`}})
	full := func(exclusion windowFrameExclusion) windowRowsFrame {
		return windowRowsFrame{
			start:     windowFrameBound{kind: windowUnboundedPreceding},
			end:       windowFrameBound{kind: windowUnboundedFollowing},
			exclusion: exclusion,
		}
	}
	plan := windowPlan{
		order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{
			{kind: windowAvg, column: 1, frame: full(windowExcludeCurrentRow)},
			{kind: windowAvg, column: 1, frame: full(windowExcludeGroup)},
			{kind: windowAvg, column: 1, frame: full(windowExcludeTies)},
		},
	}
	assertSetRows(t, runWindowTest(t, &input, &plan), [][]string{
		{`5.0000000000000000`, `6.0000000000000000`, `4.0000000000000000`},
		{`4.0000000000000000`, `6.0000000000000000`, `5.0000000000000000`},
		{`3.0000000000000000`, `3.0000000000000000`, `4.0000000000000000`},
	})

	empty := windowRowsFrame{
		unit:      windowFrameRange,
		start:     windowFrameBound{kind: windowCurrentRow},
		end:       windowFrameBound{kind: windowCurrentRow},
		exclusion: windowExcludeGroup,
	}
	emptyPlan := windowPlan{functions: []windowFunctionSpec{
		{kind: windowCount, column: -1, frame: empty},
		{kind: windowSum, column: 1, frame: empty},
		{kind: windowAvg, column: 1, frame: empty},
		{kind: windowMin, column: 1, frame: empty},
		{kind: windowMax, column: 1, frame: empty},
		{kind: windowFirstValue, column: 1, frame: empty},
		{kind: windowLastValue, column: 1, frame: empty},
		{kind: windowNthValue, column: 1, nth: 1, frame: empty},
	}}
	assertSetRows(t, runWindowTest(t, &input, &emptyPlan), [][]string{
		{`0`, `null`, `null`, `null`, `null`, `null`, `null`, `null`},
		{`0`, `null`, `null`, `null`, `null`, `null`, `null`, `null`},
		{`0`, `null`, `null`, `null`, `null`, `null`, `null`, `null`},
	})
}

func TestWindowKernelRangePeerFrames(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{`1`, `1`, `10`}, {`1.0`, `1.00`, `20`}, {`1`, `2`, `30`}, {`2`, `1`, `40`},
	})
	running := windowRowsFrame{
		unit:  windowFrameRange,
		start: windowFrameBound{kind: windowUnboundedPreceding},
		end:   windowFrameBound{kind: windowCurrentRow},
	}
	peers := windowRowsFrame{
		unit:  windowFrameRange,
		start: windowFrameBound{kind: windowCurrentRow},
		end:   windowFrameBound{kind: windowCurrentRow},
	}
	plan := windowPlan{
		order: []windowOrderKey{
			{column: 0, nulls: windowNullsFirst}, {column: 1, nulls: windowNullsFirst},
		},
		functions: []windowFunctionSpec{
			{kind: windowCount, column: -1, frame: running},
			{kind: windowSum, column: 2, frame: running},
			{kind: windowCount, column: -1, frame: peers},
		},
	}
	assertSetRows(t, runWindowTest(t, &input, &plan), [][]string{
		{`2`, `30`, `2`}, {`2`, `30`, `2`}, {`3`, `60`, `1`}, {`4`, `100`, `1`},
	})

	withoutOrder := windowPlan{functions: []windowFunctionSpec{
		{kind: windowCount, column: -1, frame: peers},
	}}
	assertSetRows(t, runWindowTest(t, &input, &withoutOrder), [][]string{{`4`}, {`4`}, {`4`}, {`4`}})
}

func TestWindowKernelRangeNumericOffsetsExactAscendingDescendingAndNulls(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{setTestMissing, `100`}, {`null`, `200`}, {`-1`, `1`}, {`0`, `2`},
		{`1.0`, `4`}, {`1.5`, `8`}, {`2`, `16`}, {`4`, `32`},
	})
	frame := windowRowsFrame{
		unit: windowFrameRange,
		start: windowFrameBound{
			kind: windowPreceding, rangeOffset: windowTestScalar(t, `0.5`),
		},
		end: windowFrameBound{
			kind: windowFollowing, rangeOffset: windowTestScalar(t, `1`),
		},
	}
	tests := []struct {
		name string
		key  windowOrderKey
		want [][]string
	}{
		{
			name: "ascending nulls first",
			key:  windowOrderKey{column: 0, nulls: windowNullsFirst},
			want: [][]string{
				{`2`, `300`}, {`2`, `300`}, {`2`, `3`}, {`2`, `6`},
				{`3`, `28`}, {`3`, `28`}, {`2`, `24`}, {`1`, `32`},
			},
		},
		{
			name: "descending nulls last",
			key: windowOrderKey{
				column: 0, descending: true, nulls: windowNullsLast,
			},
			want: [][]string{
				{`2`, `300`}, {`2`, `300`}, {`1`, `1`}, {`2`, `3`},
				{`3`, `14`}, {`3`, `28`}, {`3`, `28`}, {`1`, `32`},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			plan := windowPlan{
				order: []windowOrderKey{test.key},
				functions: []windowFunctionSpec{
					{kind: windowCount, column: -1, frame: frame},
					{kind: windowSum, column: 1, frame: frame},
				},
			}
			assertSetRows(t, runWindowTest(t, &input, &plan), test.want)
		})
	}

	exact := buildSetTestSpool(t, [][]string{
		{`0.1`}, {`0.1000000000000000000000000000000001`}, {`0.2`},
	})
	exactFrame := windowRowsFrame{
		unit: windowFrameRange,
		start: windowFrameBound{
			kind: windowPreceding, rangeOffset: windowTestScalar(t, `1e-34`),
		},
		end: windowFrameBound{kind: windowCurrentRow},
	}
	exactPlan := windowPlan{
		order:     []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{{kind: windowCount, column: -1, frame: exactFrame}},
	}
	assertSetRows(t, runWindowTest(t, &exact, &exactPlan), [][]string{{`1`}, {`2`}, {`1`}})
}

func TestWindowKernelRangeWidePreparedReuseZeroAlloc(t *testing.T) {
	input := buildSetTestSpool(t, [][]string{
		{`10000000000000000000000000000000000`},
		{`10000000000000000000000000000000001`},
		{`10000000000000000000000000000000002`},
		{`10000000000000000000000000000000010`},
	})
	offset := windowTestScalar(t, `1.5`)
	plan := windowPlan{
		order: []windowOrderKey{{column: 0, nulls: windowNullsFirst}},
		functions: []windowFunctionSpec{{kind: windowCount, column: -1, frame: windowRowsFrame{
			unit: windowFrameRange,
			start: windowFrameBound{
				kind: windowPreceding, rangeOffset: offset,
			},
			end: windowFrameBound{
				kind: windowFollowing, rangeOffset: offset,
			},
		}}},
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
	assertSetRows(t, &executor.result, [][]string{{`2`}, {`3`}, {`2`}, {`1`}})
	if got := alloctest.PerRun(20, func() {
		charge, err = executor.execute(&input, &plan, &frame, nil)
		if err != nil {
			t.Fatal(err)
		}
		frame.intermediate.release(charge)
	}); got != 0 {
		t.Fatalf("warmed wide RANGE allocated %.2f times, want 0", got)
	}
}

var windowSink int

type windowTestCapacities struct {
	order, scratch, deque int
	groups, extrema       int
	nonNull               int
	distinctCtrl          int
	distinctSlots         int
	distinctEntries       int
	number, negative      int
	columns, data         int
}

func (e *windowExecutor) testCapacities() windowTestCapacities {
	return windowTestCapacities{
		order: cap(e.order), scratch: cap(e.sortScratch), deque: cap(e.deque),
		groups: cap(e.groups), extrema: cap(e.extrema),
		nonNull:      cap(e.nonNull),
		distinctCtrl: cap(e.distinctCtrl), distinctSlots: cap(e.distinctSlots), distinctEntries: cap(e.distinctEntries),
		number: cap(e.numberOut), negative: cap(e.negative),
		columns: cap(e.result.columns), data: e.result.dataCapacity(),
	}
}

func windowTypeContainsPointer(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.Slice, reflect.Map,
		reflect.Chan, reflect.Func, reflect.Interface, reflect.String:
		return true
	case reflect.Array:
		return windowTypeContainsPointer(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if windowTypeContainsPointer(t.Field(i).Type) {
				return true
			}
		}
	}
	return false
}

func TestWindowSlabsZeroPointers(t *testing.T) {
	for _, typ := range []reflect.Type{
		reflect.TypeFor[windowDistinctEntry](),
		reflect.TypeFor[windowFrameSelection](),
	} {
		if windowTypeContainsPointer(typ) {
			t.Fatalf("%s contains Go pointers; must be 100%% pointer-free (noscan)", typ.Name())
		}
	}
	if got := unsafe.Sizeof(windowDistinctEntry{}); got != 32 {
		t.Fatalf("sizeof(windowDistinctEntry) = %d, want 32", got)
	}
}

func TestWindowDistinctScaleAndGC(t *testing.T) {
	const n = 200_000
	slots, err := windowDistinctCapacity(n)
	if err != nil {
		t.Fatal(err)
	}
	ctrl := make([]byte, slots+swissGroupWidth)
	table := make([]uint32, slots)
	entries := make([]windowDistinctEntry, n)
	for i := range ctrl {
		ctrl[i] = swissCtrlEmpty
	}
	total := uint64(len(ctrl)) + uint64(len(table))*4 + uint64(len(entries))*uint64(unsafe.Sizeof(windowDistinctEntry{}))
	bpe := float64(total) / float64(n)
	var ms runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms)
	pauses := make([]time.Duration, 5)
	for i := range pauses {
		start := time.Now()
		runtime.GC()
		pauses[i] = time.Since(start)
	}
	slices.Sort(pauses)
	runtime.KeepAlive(ctrl)
	runtime.KeepAlive(table)
	runtime.KeepAlive(entries)
	t.Logf("window distinct n=%d slots=%d retained=%d B (%.2f B/entry) median_gc=%v max_gc=%v",
		n, slots, total, bpe, pauses[len(pauses)/2], pauses[len(pauses)-1])
}

func TestWindowSlabsZeroAllocs(t *testing.T) {
	input := buildWindowRows(t, 256)
	frameSpec := windowRowsFrame{
		start: windowFrameBound{kind: windowPreceding, offset: 8},
		end:   windowFrameBound{kind: windowFollowing, offset: 4},
	}
	for _, tc := range []struct {
		name string
		spec windowFunctionSpec
	}{
		{"count_distinct_filter", windowFunctionSpec{kind: windowCount, column: 2, frame: frameSpec, hasFilter: true, filterColumn: 3, distinct: true}},
		{"sum_distinct_filter", windowFunctionSpec{kind: windowSum, column: 2, frame: frameSpec, hasFilter: true, filterColumn: 3, distinct: true}},
		{"sum", windowFunctionSpec{kind: windowSum, column: 2, frame: frameSpec}},
		{"row_number", windowFunctionSpec{kind: windowRowNumber, column: -1}},
		{"lag", windowFunctionSpec{kind: windowLag, column: 2, offset: 3}},
		{"lead", windowFunctionSpec{kind: windowLead, column: 2, offset: 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := windowPlan{
				partition: []int{0},
				order:     []windowOrderKey{{column: 1, descending: true, nulls: windowNullsLast}},
				functions: []windowFunctionSpec{tc.spec},
			}
			var exec windowExecutor
			var frame statementFrame
			if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
				t.Fatal(err)
			}
			run := func() {
				charge, err := exec.execute(&input, &plan, &frame, nil)
				if err != nil {
					panic(err)
				}
				windowSink += exec.result.rows
				frame.intermediate.release(charge)
			}
			run()
			run()
			if allocs := alloctest.PerRun(50, run); allocs != 0 {
				t.Fatalf("%s warm exec allocated %.2f allocs/run, want 0", tc.name, allocs)
			}
		})
	}
}
