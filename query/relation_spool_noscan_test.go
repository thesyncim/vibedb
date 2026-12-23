package query

import (
	"fmt"
	"math"
	"reflect"
	"runtime"
	"slices"
	"testing"
	"time"
	"unsafe"
)

func TestSpoolCellIsPointerFree(t *testing.T) {
	checkNoPtrs := func(name string, typ reflect.Type) {
		for i := range typ.NumField() {
			f := typ.Field(i)
			switch f.Type.Kind() {
			case reflect.Ptr, reflect.UnsafePointer, reflect.Slice, reflect.String,
				reflect.Map, reflect.Chan, reflect.Func, reflect.Interface:
				t.Fatalf("%s field %s (%s) contains a Go pointer", name, f.Name, f.Type)
			}
		}
	}
	checkNoPtrs("spoolCell", reflect.TypeOf(spoolCell{}))
	checkNoPtrs("spoolSpan", reflect.TypeOf(spoolSpan{}))
	if got := unsafe.Sizeof(spoolCell{}); got > 24 {
		t.Fatalf("sizeof(spoolCell) = %d, want <= 24 (vs scalar %d)", got, unsafe.Sizeof(scalar{}))
	}
	t.Logf("sizeof(spoolCell)=%d B (0 ptrs) vs sizeof(scalar)=%d B (3 ptrs), savings=%.1f%%",
		unsafe.Sizeof(spoolCell{}), unsafe.Sizeof(scalar{}),
		float64(unsafe.Sizeof(scalar{})-unsafe.Sizeof(spoolCell{}))/float64(unsafe.Sizeof(scalar{}))*100)
}

func TestRelationSpoolNoscanGCPause(t *testing.T) {
	if testing.Short() {
		t.Skip("200k x 4 GC pause test skipped in -short")
	}
	const rowCount = 200_000
	result := Result{
		Columns:  make([]ResultColumn, 4),
		RowCount: rowCount,
	}
	for c := range result.Columns {
		result.Columns[c].Cells = make([]Cell, rowCount)
	}
	for i := range rowCount {
		rawID := []byte(fmt.Sprintf("%d", i))
		rawLabel := []byte(fmt.Sprintf(`"item-%06d"`, i))
		result.Columns[0].Cells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(i), raw: rawID}
		result.Columns[1].Cells[i] = Cell{kind: TypeString, text: fmt.Sprintf("item-%06d", i), raw: rawLabel}
		result.Columns[2].Cells[i] = Cell{kind: TypeString, text: fmt.Sprintf("computed\tline-%d", i)}
		result.Columns[3].Cells[i] = Cell{kind: TypeNumber, word: math.Float64bits(float64(i) * 1.25)}
	}
	stmt := Statement{outputs: 4}
	var frame statementFrame
	if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	var spool relationSpool
	charge, err := spool.materialize(stmt.cursor(&result), 4, &frame, nil, "gc spool")
	if err != nil {
		t.Fatal(err)
	}
	if len(spool.extScalars) != 0 {
		t.Fatalf("materialized spool used %d extScalars, want 0", len(spool.extScalars))
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	const samples = 5
	pauses := make([]time.Duration, samples)
	for i := range samples {
		var m1, m2 runtime.MemStats
		runtime.ReadMemStats(&m1)
		runtime.GC()
		runtime.ReadMemStats(&m2)
		idx := (m2.NumGC + 255) % 256
		pauses[i] = time.Duration(m2.PauseNs[idx])
		_ = m1
	}
	slices.Sort(pauses)
	heapDelta := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	objDelta := int64(after.HeapObjects) - int64(before.HeapObjects)
	t.Logf("200k x 4 spool: data=%d B cellBytes=%d B heapDelta=%d B objDelta=%d extScalars=%d medianGC=%v maxGC=%v",
		spool.dataBytes(), int64(rowCount)*4*int64(unsafe.Sizeof(spoolCell{})),
		heapDelta, objDelta, len(spool.extScalars), pauses[samples/2], pauses[samples-1])
	runtime.KeepAlive(&spool)
	runtime.KeepAlive(&result)
	frame.intermediate.release(charge)
	spool.release()
}

func TestPackCompactDecimalParity(t *testing.T) {
	if got := unsafe.Sizeof(spoolCell{}); got != 24 {
		t.Fatalf("sizeof(spoolCell) = %d, want 24", got)
	}
	vals := []string{
		"-1234567890.123", "-12.50", "-12.49", "-1.0", "-0.000", "0", "0.0", "0.00",
		"0.001", "1", "1.0", "1.00", "12.49", "12.50", "1234567890.123",
		"10000000000000000.5", "-10000000000000000.5", "1e20", "-1e-10",
	}
	rows := make([][]string, len(vals))
	for i, v := range vals {
		rows[i] = []string{v}
	}
	spool := buildRelationSpoolForTest(t, rows)
	defer spool.release()
	for i := range vals {
		for j := range vals {
			got := compareSpoolCells(&spool, spool.columns[0].cells[i], &spool, spool.columns[0].cells[j])
			want := compareScalar(spool.scalarAt(0, i), spool.scalarAt(0, j))
			if got != want {
				t.Fatalf("compare(%s, %s) = %d, want %d", vals[i], vals[j], got, want)
			}
		}
	}
	// Verify raw spelling preservation (-0.000 and 1.00 stay exact).
	if got := string(spool.rawAt(0, 4)); got != "-0.000" {
		t.Fatalf("raw(-0.000) = %q", got)
	}
	if got := string(spool.rawAt(0, 11)); got != "1.00" {
		t.Fatalf("raw(1.00) = %q", got)
	}
}
