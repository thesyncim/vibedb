package query

import (
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibejson"
)

func TestRelationSpoolSinglePassHintBounds(t *testing.T) {
	// A buffer that another test left in the pool would replace the hinted size.
	for relationSpoolPool.Get() != nil {
	}
	t.Run("limit scales dataHint proportionally", func(t *testing.T) {
		const rowCount = 10000
		cells := make([]Cell, rowCount)
		for i := range cells {
			cells[i] = Cell{kind: TypeString, text: "abc", raw: []byte(`"abc"`)}
		}
		res := Result{
			Columns:         []ResultColumn{{Cells: cells}},
			RowCount:        rowCount,
			resultBytesUsed: 2_000_000,
		}
		stmt := Statement{outputs: 1}
		cur := stmt.cursor(&res)
		cur.left = 1 // LIMIT 1

		var frame statementFrame
		if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
			t.Fatal(err)
		}
		var spool relationSpool
		charge, err := spool.materialize(cur, 1, &frame, nil, "limit hint spool")
		if err != nil {
			t.Fatalf("materialize: %v", err)
		}
		frame.intermediate.release(charge)
		if spool.rows != 1 {
			t.Fatalf("rows = %d, want 1", spool.rows)
		}
		if spool.dataCapacity() > 4096 {
			t.Fatalf("LIMIT 1 over-allocated data cap=%d (resultBytesUsed=%d)", spool.dataCapacity(), res.resultBytesUsed)
		}
		if cap(spool.columns[0].cells) > 4 {
			t.Fatalf("LIMIT 1 over-allocated column cap=%d", cap(spool.columns[0].cells))
		}
	})

	t.Run("having active avoids pre-allocating rejected rows", func(t *testing.T) {
		const rowCount = 5000
		idCells := make([]Cell, rowCount)
		cntCells := make([]Cell, rowCount)
		for i := range idCells {
			idCells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(i), raw: []byte("1")}
			cntCells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: 1, raw: []byte("1")}
		}
		res := Result{
			Columns:         []ResultColumn{{Cells: idCells}, {Cells: cntCells}},
			RowCount:        rowCount,
			resultBytesUsed: 1_000_000,
		}
		stmt, err := PrepareStatement(`SELECT id FROM docs GROUP BY id HAVING COUNT(*) < 0`)
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()
		if !stmt.having.active {
			t.Fatal("expected stmt.having.active to be true")
		}
		cur := stmt.cursor(&res)

		var frame statementFrame
		if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
			t.Fatal(err)
		}
		// With storage of its own the spool takes none from the pool, so its
		// capacity shows only what this statement reserved.
		spool := relationSpool{columns: make([]spoolColumn, 0, 1)}
		charge, err := spool.materialize(cur, 1, &frame, nil, "having hint spool")
		if err != nil {
			t.Fatalf("materialize: %v", err)
		}
		frame.intermediate.release(charge)
		if spool.rows != 0 {
			t.Fatalf("rows = %d, want 0", spool.rows)
		}
		if cap(spool.columns[0].cells) != 0 || spool.dataCapacity() != 0 {
			t.Fatalf("0-row HAVING pre-allocated columns=%d data=%d, want 0/0",
				cap(spool.columns[0].cells), spool.dataCapacity())
		}
	})

	t.Run("tight budget clamps dataHint after rowHintBytes", func(t *testing.T) {
		const rowCount = 100
		cells := make([]Cell, rowCount)
		for i := range cells {
			cells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(i), raw: []byte("1")}
		}
		res := Result{
			Columns:         []ResultColumn{{Cells: cells}},
			RowCount:        rowCount,
			resultBytesUsed: 100_000,
		}
		stmt := Statement{outputs: 1}
		cur := stmt.cursor(&res)
		cur.left = 2

		// Budget fits column headers + 2 rows + 16 bytes payload.
		limit := relationSpoolRetainedBytes(2, 1, 16)
		var frame statementFrame
		if err := frame.begin(ExecOptions{IntermediateBytes: limit}); err != nil {
			t.Fatal(err)
		}
		var spool relationSpool
		charge, err := spool.materialize(cur, 1, &frame, nil, "tight data hint")
		if err != nil {
			t.Fatalf("materialize: %v", err)
		}
		frame.intermediate.release(charge)
		if spool.dataCapacity() > 16 {
			t.Fatalf("data cap=%d exceeded remaining payload budget 16", spool.dataCapacity())
		}
	})

	t.Run("zero columns allocates no data", func(t *testing.T) {
		res := Result{
			RowCount:        100,
			resultBytesUsed: 100_000,
		}
		stmt := Statement{outputs: 0}
		var frame statementFrame
		if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
			t.Fatal(err)
		}
		var spool relationSpool
		charge, err := spool.materialize(stmt.cursor(&res), 0, &frame, nil, "zero col")
		if err != nil {
			t.Fatalf("materialize: %v", err)
		}
		frame.intermediate.release(charge)
		if spool.dataCapacity() != 0 {
			t.Fatalf("zero-column spool allocated data cap=%d, want 0", spool.dataCapacity())
		}
	})
}

func buildRelationSpoolForTest(t testing.TB, rows [][]string) relationSpool {
	t.Helper()
	columns := 0
	if len(rows) != 0 {
		columns = len(rows[0])
	}
	cells := make([][]Cell, len(rows))
	payload := int64(0)
	for row := range rows {
		if len(rows[row]) != columns {
			t.Fatalf("row %d has %d columns, want %d", row, len(rows[row]), columns)
		}
		cells[row] = make([]Cell, columns)
		for column, src := range rows[row] {
			var decoded []byte
			value := classifyRawInto(vibejson.RawValue{Src: []byte(src)}, &decoded)
			cells[row][column] = cellFromScalar(value)
			payload += int64(relationCellOwnedBytes(cells[row][column]))
		}
	}
	var spool relationSpool
	if err := spool.begin(len(rows), columns, payload); err != nil {
		t.Fatal(err)
	}
	for row := range cells {
		for column := range cells[row] {
			value, err := spool.ownCell(cells[row][column], nil)
			if err != nil {
				t.Fatal(err)
			}
			spool.columns[column].cells[row] = value
		}
	}
	return spool
}

func assertResultCellsEqual(t testing.TB, got, want Result) {
	t.Helper()
	if got.RowCount != want.RowCount || len(got.Columns) != len(want.Columns) {
		t.Fatalf("result shape = %dx%d, want %dx%d",
			got.RowCount, len(got.Columns), want.RowCount, len(want.Columns))
	}
	for column := range got.Columns {
		if got.Columns[column].Header != want.Columns[column].Header {
			t.Fatalf("header %d = %q, want %q", column,
				got.Columns[column].Header, want.Columns[column].Header)
		}
		for row := 0; row < got.RowCount; row++ {
			left, right := got.Columns[column].Cells[row], want.Columns[column].Cells[row]
			if left.Kind() != right.Kind() || left.String() != right.String() {
				t.Fatalf("cell [%d,%d] = (%v,%q), want (%v,%q)",
					row, column, left.Kind(), left.String(), right.Kind(), right.String())
			}
		}
	}
}

func TestRelationSpoolSlabArenaGrowthOversizedAndExactBudget(t *testing.T) {
	// Use a HAVING-active statement so materialize cannot pre-allocate from
	// rowHint/dataHint and must grow dynamically across many slabs + oversized
	// dedicated slabs.
	stmt, err := PrepareStatement(`SELECT id, body, note FROM docs GROUP BY id, body, note HAVING COUNT(*) > 0`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	if !stmt.having.active {
		t.Fatal("expected having.active to force dynamic slab growth")
	}

	const rowCount = 420
	idCells := make([]Cell, rowCount)
	bodyCells := make([]Cell, rowCount)
	noteCells := make([]Cell, rowCount)
	cntCells := make([]Cell, rowCount)

	oversizedA := strings.Repeat("A", relationSpoolMaxSlabBytes+4096)
	oversizedB := strings.Repeat("B\n", (relationSpoolMaxSlabBytes/2)+4096)
	medium := strings.Repeat("m", 4096)

	wantBody := make([]string, rowCount)
	wantNote := make([]string, rowCount)
	for i := range rowCount {
		idCells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(i)}
		switch {
		case i == 17:
			bodyCells[i] = Cell{kind: TypeString, text: oversizedA}
			wantBody[i] = oversizedA
		case i == 250:
			bodyCells[i] = Cell{kind: TypeString, text: oversizedB}
			wantBody[i] = oversizedB
		case i%10 == 0:
			s := fmt.Sprintf("med-%04d-%s", i, medium)
			bodyCells[i] = Cell{kind: TypeString, text: s}
			wantBody[i] = s
		default:
			s := fmt.Sprintf("small-row-%04d-payload-%s", i, strings.Repeat("x", 96))
			bodyCells[i] = Cell{kind: TypeString, text: s}
			wantBody[i] = s
		}
		switch i % 4 {
		case 0:
			noteCells[i] = Cell{kind: TypeString, text: fmt.Sprintf("line\t\"%d\"\nend", i)}
			wantNote[i] = fmt.Sprintf("line\t\"%d\"\nend", i)
		case 1:
			raw := []byte(fmt.Sprintf(`"raw-note-%04d"`, i))
			noteCells[i] = Cell{kind: TypeString, text: fmt.Sprintf("raw-note-%04d", i), raw: raw}
			wantNote[i] = fmt.Sprintf("raw-note-%04d", i)
		case 2:
			noteCells[i] = nullCell()
		default:
			noteCells[i] = cellFromScalar(scalar{kind: kindNull})
		}
		cntCells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: 1, raw: []byte("1")}
	}

	res := Result{
		Columns: []ResultColumn{
			{Cells: idCells},
			{Cells: bodyCells},
			{Cells: noteCells},
			{Cells: cntCells},
		},
		RowCount: rowCount,
	}

	var frame statementFrame
	if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		t.Fatal(err)
	}
	var spool relationSpool
	charge, err := spool.materialize(stmt.cursor(&res), 3, &frame, nil, "multi-slab spool")
	if err != nil {
		t.Fatalf("materialize: %v", err)
	}
	defer frame.intermediate.release(charge)

	if spool.rows != rowCount {
		t.Fatalf("rows = %d, want %d", spool.rows, rowCount)
	}
	if spool.dataBytes() != spool.plannedData {
		t.Fatalf("dataBytes=%d != plannedData=%d", spool.dataBytes(), spool.plannedData)
	}
	wantCharge := relationSpoolRetainedBytes(rowCount, 3, int64(spool.dataBytes()))
	if charge != wantCharge {
		t.Fatalf("charge = %d, want exact %d", charge, wantCharge)
	}
	if len(spool.slabs) < 2 {
		t.Fatalf("expected multi-slab growth, got %d slabs", len(spool.slabs))
	}
	if len(spool.largeSlabs) < 2 {
		t.Fatalf("expected >= 2 dedicated oversized slabs, got %d", len(spool.largeSlabs))
	}
	// Slab arena overhead is bounded by at most one partially filled tail slab
	// plus small boundary fragmentation — far below the 2x-5x old growth waste.
	maxExpectedCap := spool.dataBytes() + relationSpoolMaxSlabBytes + 64<<10
	if spool.dataCapacity() > maxExpectedCap {
		t.Fatalf("dataCapacity=%d exceeded bounded slab cap %d (dataBytes=%d)",
			spool.dataCapacity(), maxExpectedCap, spool.dataBytes())
	}

	for i := range rowCount {
		if got := spool.scalarAt(0, i); got.kind != kindNumber || !got.isInt || got.ival != int64(i) {
			t.Fatalf("row %d col 0 = %+v, want int %d", i, got, i)
		}
		if got := spool.scalarAt(1, i); got.kind != kindString || got.sval != wantBody[i] {
			t.Fatalf("row %d col 1 mismatch: len=%d want=%d", i, len(got.sval), len(wantBody[i]))
		}
		switch i % 4 {
		case 0, 1:
			if got := spool.scalarAt(2, i); got.kind != kindString || got.sval != wantNote[i] {
				t.Fatalf("row %d col 2 = %q, want %q", i, got.sval, wantNote[i])
			}
		case 2:
			if got := spool.scalarAt(2, i); got.kind != kindNull || string(got.raw) != "null" {
				t.Fatalf("row %d col 2 explicit null = %+v", i, got)
			}
		case 3:
			if got := spool.scalarAt(2, i); got.kind != kindNull || got.raw != nil {
				t.Fatalf("row %d col 2 missing null = %+v", i, got)
			}
		}
	}

	// Exact budget-1 must fail cleanly and release all slabs + budget.
	var tightFrame statementFrame
	if err := tightFrame.begin(ExecOptions{IntermediateBytes: charge - 1}); err != nil {
		t.Fatal(err)
	}
	var rejected relationSpool
	_, err = rejected.materialize(stmt.cursor(&res), 3, &tightFrame, nil, "tight multi-slab")
	var budgetErr *IntermediateBudgetError
	if !errors.As(err, &budgetErr) {
		t.Fatalf("charge-1 err = %v, want *IntermediateBudgetError", err)
	}
	if tightFrame.intermediate.used != 0 || rejected.dataCapacity() != 0 ||
		len(rejected.slabs) != 0 || len(rejected.largeSlabs) != 0 {
		t.Fatalf("rejected multi-slab retained used=%d cap=%d slabs=%d large=%d",
			tightFrame.intermediate.used, rejected.dataCapacity(),
			len(rejected.slabs), len(rejected.largeSlabs))
	}

	// Exact budget must succeed and clamp slab allocations to the remaining budget.
	if err := tightFrame.begin(ExecOptions{IntermediateBytes: charge}); err != nil {
		t.Fatal(err)
	}
	var exactSpool relationSpool
	exactCharge, err := exactSpool.materialize(stmt.cursor(&res), 3, &tightFrame, nil, "exact multi-slab")
	if err != nil {
		t.Fatalf("exact budget materialize failed: %v", err)
	}
	if exactCharge != charge || tightFrame.intermediate.used != charge {
		t.Fatalf("exact charge/used = %d/%d, want %d", exactCharge, tightFrame.intermediate.used, charge)
	}
	tightFrame.intermediate.release(exactCharge)
}

func TestRelationSpoolSlabResetReuseZeroAliasingAndZeroWarmAllocs(t *testing.T) {
	stmt := Statement{outputs: 2}
	makeResult := func(prefix byte, nRows int, largeAt int, largeSize int) Result {
		c0 := make([]Cell, nRows)
		c1 := make([]Cell, nRows)
		big := strings.Repeat(string(prefix), largeSize)
		for i := range nRows {
			c0[i] = Cell{kind: TypeString, text: fmt.Sprintf("%c-%04d-%s", prefix, i, strings.Repeat(string(prefix), 120))}
			if i == largeAt {
				c1[i] = Cell{kind: TypeString, text: big}
			} else {
				c1[i] = Cell{kind: TypeString, text: fmt.Sprintf("%c\nval-%04d", prefix, i)}
			}
		}
		return Result{
			Columns:  []ResultColumn{{Cells: c0}, {Cells: c1}},
			RowCount: nRows,
		}
	}

	resA := makeResult('A', 600, 100, relationSpoolMaxSlabBytes+1024)
	resB := makeResult('B', 450, 400, relationSpoolMaxSlabBytes+8192)

	var frame statementFrame
	if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		t.Fatal(err)
	}
	var spool relationSpool

	// Pass 1: materialize Dataset A.
	chargeA, err := spool.materialize(stmt.cursor(&resA), 2, &frame, nil, "pass A")
	if err != nil {
		t.Fatal(err)
	}
	if got := spool.scalarAt(1, 100).sval; len(got) != relationSpoolMaxSlabBytes+1024 || got[0] != 'A' {
		t.Fatalf("pass A oversized cell mismatch")
	}
	frame.intermediate.release(chargeA)

	// Pass 2: overwrite with Dataset B — verify zero stale bytes from A.
	chargeB, err := spool.materialize(stmt.cursor(&resB), 2, &frame, nil, "pass B")
	if err != nil {
		t.Fatal(err)
	}
	for i := range 450 {
		s0 := spool.scalarAt(0, i).sval
		if len(s0) == 0 || s0[0] != 'B' || strings.ContainsRune(s0, 'A') {
			t.Fatalf("pass B row %d col 0 corrupted: %q", i, s0)
		}
		s1 := spool.scalarAt(1, i).sval
		if len(s1) == 0 || s1[0] != 'B' || strings.ContainsRune(s1, 'A') {
			t.Fatalf("pass B row %d col 1 corrupted (len=%d)", i, len(s1))
		}
	}
	frame.intermediate.release(chargeB)

	// Pass 3: warm steady-state re-materialization of Dataset A must allocate 0.
	runA := func() {
		ch, err := spool.materialize(stmt.cursor(&resA), 2, &frame, nil, "warm A")
		if err != nil {
			panic(err)
		}
		frame.intermediate.release(ch)
		sqlSink += spool.dataBytes()
	}
	runA()
	runA()
	if allocs := alloctest.PerRun(50, runA); allocs != 0 {
		t.Fatalf("warm multi-slab + oversized re-materialization allocated %.2f times, want 0", allocs)
	}

	// Pass 4: release() drops all slabs cleanly and spool recovers on next use.
	spool.release()
	if spool.dataCapacity() != 0 || len(spool.slabs) != 0 || len(spool.largeSlabs) != 0 {
		t.Fatalf("release retained cap=%d slabs=%d large=%d",
			spool.dataCapacity(), len(spool.slabs), len(spool.largeSlabs))
	}
	chargeAfter, err := spool.materialize(stmt.cursor(&resB), 2, &frame, nil, "post-release B")
	if err != nil {
		t.Fatalf("materialize after release: %v", err)
	}
	if spool.rows != 450 || spool.scalarAt(1, 400).sval[0] != 'B' {
		t.Fatalf("post-release content mismatch")
	}
	frame.intermediate.release(chargeAfter)
}

func TestRelationSpoolNoPreGrowthBackingArrayPinning(t *testing.T) {
	// Dynamically grow a spool from 0 bytes to ~4 MiB without an upfront hint.
	// Previously, slices.Grow/append reallocated s.data repeatedly while older
	// scalars retained subslices pointing into EVERY prior backing array,
	// pinning ~4-5x logical bytes in live heap (~16-20 MiB for 4 MiB data).
	stmt, err := PrepareStatement(`SELECT id, val FROM docs GROUP BY id, val HAVING COUNT(*) > 0`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()

	const rowCount = 4096
	payloadChunk := strings.Repeat("p", 1024)
	idCells := make([]Cell, rowCount)
	valCells := make([]Cell, rowCount)
	cntCells := make([]Cell, rowCount)
	for i := range rowCount {
		idCells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(i)}
		valCells[i] = Cell{kind: TypeString, text: fmt.Sprintf("%04d-%s", i, payloadChunk)}
		cntCells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: 1, raw: []byte("1")}
	}
	res := Result{
		Columns:  []ResultColumn{{Cells: idCells}, {Cells: valCells}, {Cells: cntCells}},
		RowCount: rowCount,
	}

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	var frame statementFrame
	if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		t.Fatal(err)
	}
	// Pooled storage would count toward the capacity checked below.
	spool := relationSpool{columns: make([]spoolColumn, 0, 2)}
	charge, err := spool.materialize(stmt.cursor(&res), 2, &frame, nil, "heap pinning check")
	if err != nil {
		t.Fatal(err)
	}
	defer frame.intermediate.release(charge)

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(&spool)

	dataBytes := spool.dataBytes()
	if dataBytes < 4<<20 {
		t.Fatalf("dataBytes = %d, want >= 4 MiB", dataBytes)
	}
	// Slab arena capacity should stay within ~1.1x of logical data bytes.
	if spool.dataCapacity() > dataBytes+relationSpoolMaxSlabBytes+64<<10 {
		t.Fatalf("dataCapacity = %d too high for dataBytes = %d", spool.dataCapacity(), dataBytes)
	}
	// Verify live heap growth stayed well below the old pinned-array blowup
	// (logical data + column scalar arrays, with generous headroom for GC/test noise).
	if after.HeapAlloc > before.HeapAlloc {
		liveDelta := int64(after.HeapAlloc - before.HeapAlloc)
		maxExpectedHeap := charge*2 + (1 << 20)
		if liveDelta > maxExpectedHeap {
			t.Fatalf("live heap delta = %d bytes exceeded %d (charge=%d dataBytes=%d dataCap=%d)",
				liveDelta, maxExpectedHeap, charge, dataBytes, spool.dataCapacity())
		}
	}
}

func TestRelationSpoolMultiSlabExecutionMatchesSegmentOracle(t *testing.T) {
	// Materialize a multi-slab spool via materialize() (no pre-sizing) and
	// verify query execution matches FromSegment bit-for-bit.
	stmt, err := PrepareStatement(`SELECT id, doc FROM docs GROUP BY id, doc HAVING COUNT(*) > 0`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()

	const rowCount = 400
	pad := strings.Repeat("q", 900)
	idCells := make([]Cell, rowCount)
	docCells := make([]Cell, rowCount)
	cntCells := make([]Cell, rowCount)
	segmentDocs := make([]string, rowCount)
	for i := range rowCount {
		idCells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(i)}
		tag := fmt.Sprintf("g%d-%s", i%7, pad)
		docJSON := fmt.Sprintf(`{"tag":"%s","n":%d}`, tag, i)
		var decoded []byte
		docCells[i] = cellFromScalar(classifyRawInto(vibejson.RawValue{Src: []byte(docJSON)}, &decoded))
		cntCells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: 1, raw: []byte("1")}
		segmentDocs[i] = fmt.Sprintf(`{"0":%d,"1":%s}`, i, docJSON)
	}
	res := Result{
		Columns:  []ResultColumn{{Cells: idCells}, {Cells: docCells}, {Cells: cntCells}},
		RowCount: rowCount,
	}

	var frame statementFrame
	if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		t.Fatal(err)
	}
	var spool relationSpool
	charge, err := spool.materialize(stmt.cursor(&res), 2, &frame, nil, "parity multi-slab")
	if err != nil {
		t.Fatal(err)
	}
	defer frame.intermediate.release(charge)
	if len(spool.slabs) < 2 {
		t.Fatalf("expected multi-slab spool, got %d slabs", len(spool.slabs))
	}

	segment := mustSegment(t, segmentDocs...)
	plan := Select(Path("/1/tag"), Count()).
		Where(Cmp("/0", Gt, 49)).
		GroupBy("/1/tag").
		OrderBy("/1/tag", Asc)
	var relExec, segExec Exec
	if err := plan.RunInto(&relExec, spool.source()); err != nil {
		t.Fatalf("relation execution: %v", err)
	}
	if err := plan.RunInto(&segExec, FromSegment(segment)); err != nil {
		t.Fatalf("segment oracle: %v", err)
	}
	assertResultCellsEqual(t, relExec.Result, segExec.Result)
}

func TestRelationSpoolWindowGrowMultiSlabAndExactBudget(t *testing.T) {
	// Exercise windowOutputWriter dynamically growing e.result across multiple
	// slabs with wide plain and escaped strings.
	const rowCount = 400
	pad := strings.Repeat("w", 900)
	rows := make([][]string, rowCount)
	for i := range rowCount {
		var val string
		if i%5 == 0 {
			val = fmt.Sprintf(`"esc\n%04d-%s"`, i, pad)
		} else {
			val = fmt.Sprintf(`"plain-%04d-%s"`, i, pad)
		}
		rows[i] = []string{fmt.Sprintf("%d", i), val}
	}
	input := buildRelationSpoolForTest(t, rows)
	plan := windowPlan{
		order: []windowOrderKey{{column: 0, nulls: windowNullsLast}},
		functions: []windowFunctionSpec{
			{kind: windowLag, column: 1, offset: 1},
		},
	}
	shape, err := input.measureWindowExecution(&plan, nil)
	if err != nil {
		t.Fatal(err)
	}

	var exec windowExecutor
	var frame statementFrame
	if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		t.Fatal(err)
	}
	exactCharge, err := exec.execute(&input, &plan, &frame, nil)
	if err != nil {
		t.Fatalf("window execute: %v", err)
	}
	if len(exec.result.slabs) < 2 {
		t.Fatalf("expected multi-slab window output, got %d slabs", len(exec.result.slabs))
	}
	if got := relationSpoolRetainedBytes(rowCount, 1, int64(exec.result.dataBytes())); exactCharge != got {
		t.Fatalf("window charge = %d, want %d", exactCharge, got)
	}
	if exec.result.kindAt(0, 0) != kindNull {
		t.Fatalf("row 0 LAG = %+v, want NULL", exec.result.scalarAt(0, 0))
	}
	for i := 1; i < rowCount; i++ {
		if got, want := exec.result.scalarAt(0, i).sval, input.scalarAt(1, i-1).sval; got != want {
			t.Fatalf("row %d LAG sval mismatch: len=%d want=%d", i, len(got), len(want))
		}
	}
	frame.intermediate.release(exactCharge)

	// Warm re-execution across multiple slabs must allocate 0.
	run := func() {
		ch, err := exec.execute(&input, &plan, &frame, nil)
		if err != nil {
			panic(err)
		}
		frame.intermediate.release(ch)
	}
	run()
	if allocs := alloctest.PerRun(20, run); allocs != 0 {
		t.Fatalf("warm multi-slab window execution allocated %.2f times, want 0", allocs)
	}

	// Exact budget-1 must fail and release all slabs.
	var failExec windowExecutor
	var tight statementFrame
	if err := tight.begin(ExecOptions{IntermediateBytes: shape.workCharge + exactCharge - 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := failExec.execute(&input, &plan, &tight, nil); !errors.Is(err, ErrIntermediateBudget) {
		t.Fatalf("budget-1 err = %v, want %v", err, ErrIntermediateBudget)
	}
	if tight.intermediate.used != 0 || failExec.result.dataCapacity() != 0 {
		t.Fatalf("failed window retained used=%d cap=%d", tight.intermediate.used, failExec.result.dataCapacity())
	}
}

func TestRelationSpoolZeroAllocs(t *testing.T) {
	const rowCount = 1024
	result := Result{
		Columns:  make([]ResultColumn, 3),
		RowCount: rowCount,
	}
	for c := range result.Columns {
		result.Columns[c].Cells = make([]Cell, rowCount)
	}
	for i := range rowCount {
		result.Columns[0].Cells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(i), raw: []byte(fmt.Sprintf("%d", i))}
		result.Columns[1].Cells[i] = Cell{kind: TypeString, text: fmt.Sprintf("item-%06d", i), raw: []byte(fmt.Sprintf(`"item-%06d"`, i))}
		result.Columns[2].Cells[i] = Cell{kind: TypeString, text: fmt.Sprintf("computed\tline-%d", i)}
	}
	stmt := Statement{outputs: 3}
	var spool relationSpool
	var frame statementFrame
	if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		t.Fatal(err)
	}
	run := func() {
		charge, err := spool.materialize(stmt.cursor(&result), 3, &frame, nil, "zero alloc spool")
		if err != nil {
			panic(err)
		}
		frame.intermediate.release(charge)
	}
	run()
	run()
	if allocs := alloctest.PerRun(50, run); allocs != 0 {
		t.Fatalf("warm relationSpool.materialize allocated %.2f allocs/run, want 0", allocs)
	}
	// Double reset must be safe and allocation-free.
	spool.reset()
	spool.reset()
	if allocs := alloctest.PerRun(50, func() { spool.reset() }); allocs != 0 {
		t.Fatalf("relationSpool.reset allocated %.2f allocs/run, want 0", allocs)
	}
}

func TestRelationSpoolPoolIsolationAndCap(t *testing.T) {
	// 1. release() must leave caller's spool logically zeroed while recycling
	// bounded backing buffers cleanly with zero pointers retained.
	var s relationSpool
	if err := s.begin(16, 2, 128); err != nil {
		t.Fatal(err)
	}
	s.columns[0].owner = &s
	s.setExternal(scalar{kind: kindString, sval: "secret", raw: []byte(`"secret"`)})
	s.release()
	if !s.isEmptyStorage() || s.rows != 0 || s.dataLen != 0 || s.dataCap != 0 {
		t.Fatalf("released spool not zeroed: rows=%d dataLen=%d dataCap=%d", s.rows, s.dataLen, s.dataCap)
	}

	// 2. begin() reuses a larger warmed slab in s.slabs[1:] instead of
	// allocating a replacement slab.
	var multi relationSpool
	multi.slabs = [][]byte{make([]byte, 0, 64), make([]byte, 0, 512)}
	multi.dataCap = 576
	ptr := &multi.slabs[1][:1][0]
	if err := multi.begin(4, 1, 256); err != nil {
		t.Fatal(err)
	}
	if &multi.slabs[0][:1][0] != ptr || multi.dataCap != 576 {
		t.Fatalf("begin did not reuse warmed slab[1]: dataCap=%d", multi.dataCap)
	}
	multi.release()

	// 3. Oversized spool exceeds pool cap and must be dropped.
	var big relationSpool
	big.dataCap = relationSpoolPoolMaxDataCap + 1
	if big.withinPoolCap() {
		t.Fatal("oversized spool unexpectedly eligible for pooling")
	}

	// 4. Concurrent fresh-statement 3-way JOINs must stay race-free and exact.
	db, resolve := buildJoinOptimizeTestDB(t, 200, 50, 10)
	snap := db.Snapshot()
	sqlText := `SELECT h.id, m.tag, t.label, h.val FROM huge h JOIN mid m ON h.m_id = m.id JOIN tiny t ON m.t_id = t.id WHERE h.val >= 0`
	refStmt, err := PrepareStatement(sqlText)
	if err != nil {
		t.Fatal(err)
	}
	if err := refStmt.OptimizeJoins(resolve); err != nil {
		t.Fatal(err)
	}
	wantRows, _ := runSQLRows(t, snap, refStmt)
	refStmt.Release()

	const workers = 8
	const iters = 16
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range iters {
				stmt, err := PrepareStatement(sqlText)
				if err != nil {
					errs <- err
					return
				}
				if err := stmt.OptimizeJoins(resolve); err != nil {
					stmt.Release()
					errs <- err
					return
				}
				var e Exec
				cur, err := stmt.RunInto(&e, FromDatabase(snap, stmt.Table()), nil)
				if err != nil {
					e.Release()
					stmt.Release()
					errs <- err
					return
				}
				rows := 0
				for cur.Next() {
					rows++
				}
				if rows != len(wantRows) {
					e.Release()
					stmt.Release()
					errs <- fmt.Errorf("row count = %d, want %d", rows, len(wantRows))
					return
				}
				e.Release()
				stmt.Release()
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
