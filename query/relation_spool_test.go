package query

import (
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

func TestRelationSpoolPublicationExactlyMatchesSizingPass(t *testing.T) {
	large := []byte(`{"blob":"` + strings.Repeat("x", 128<<10) + `"}`)
	var decoded []byte
	largeCell := cellFromScalar(classifyRawInto(
		vibejson.RawValue{Src: large}, &decoded,
	))
	decoded = decoded[:0]
	escapedRaw := []byte(`"raw\nstring"`)
	escapedCell := cellFromScalar(classifyRawInto(
		vibejson.RawValue{Src: escapedRaw}, &decoded,
	))
	cells := []Cell{
		{kind: TypeString, text: "computed α"},
		{kind: TypeString, text: "line\n\"slash\\"},
		{kind: TypeNumber, flag: cellInteger, word: uint64(42)},
		{kind: TypeNumber, word: math.Float64bits(3.25)},
		largeCell,
		cellFromScalar(scalar{kind: kindNull}),
		nullCell(),
		escapedCell,
	}
	result := Result{Columns: make([]ResultColumn, len(cells)), RowCount: 1}
	for column := range cells {
		result.Columns[column].Cells = []Cell{cells[column]}
	}
	statement := Statement{outputs: len(cells)}
	cursor := statement.cursor(&result)
	var frame statementFrame
	if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		t.Fatal(err)
	}
	var spool relationSpool
	charge, err := spool.materialize(
		cursor, len(cells), &frame, nil, "test relation spool",
	)
	if err != nil {
		t.Fatal(err)
	}
	defer frame.intermediate.release(charge)
	if spool.dataBytes() != spool.plannedData {
		t.Fatalf("published data = %d bytes, sizing pass planned %d",
			spool.dataBytes(), spool.plannedData)
	}
	wantRaw := []string{
		`"computed α"`, `"line\n\"slash\\"`, "42", "3.25",
		string(large), "", "null", string(escapedRaw),
	}
	for column := range wantRaw {
		if got := string(spool.scalarAt(column, 0).raw); got != wantRaw[column] {
			t.Fatalf("column %d raw = %q, want %q", column, got, wantRaw[column])
		}
	}
	if got := spool.scalarAt(0, 0).sval; got != "computed α" {
		t.Fatalf("computed string text = %q", got)
	}
	if got := spool.scalarAt(1, 0).sval; got != "line\n\"slash\\" {
		t.Fatalf("escaped computed string text = %q", got)
	}
	if got := spool.scalarAt(7, 0).sval; got != "raw\nstring" {
		t.Fatalf("escaped raw string text = %q", got)
	}
	if spool.scalarAt(5, 0).raw != nil {
		t.Fatalf("missing raw = %q, want nil", spool.scalarAt(5, 0).raw)
	}
}

func TestRelationSpoolSinglePassControlCharsEmptyAndTightBudget(t *testing.T) {
	t.Run("empty cursor", func(t *testing.T) {
		result := Result{Columns: make([]ResultColumn, 2), RowCount: 0}
		stmt := Statement{outputs: 2}
		var frame statementFrame
		if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
			t.Fatal(err)
		}
		var spool relationSpool
		charge, err := spool.materialize(stmt.cursor(&result), 2, &frame, nil, "empty spool")
		if err != nil {
			t.Fatal(err)
		}
		defer frame.intermediate.release(charge)
		if spool.rows != 0 || spool.dataBytes() != 0 || spool.plannedData != 0 {
			t.Fatalf("empty spool rows=%d data=%d planned=%d", spool.rows, spool.dataBytes(), spool.plannedData)
		}
	})

	t.Run("control chars and tight budget", func(t *testing.T) {
		text := "\x00\x01\x1f\b\f\n\r\t\"\\"
		result := Result{
			Columns: []ResultColumn{
				{Cells: []Cell{{kind: TypeString, text: text}}},
			},
			RowCount: 1,
		}
		stmt := Statement{outputs: 1}
		var frame statementFrame
		if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
			t.Fatal(err)
		}
		var spool relationSpool
		exactCharge, err := spool.materialize(stmt.cursor(&result), 1, &frame, nil, "ctrl spool")
		if err != nil {
			t.Fatal(err)
		}
		frame.intermediate.release(exactCharge)
		wantRaw := `"\u0000\u0001\u001f\b\f\n\r\t\"\\"`
		if got := string(spool.scalarAt(0, 0).raw); got != wantRaw {
			t.Fatalf("raw = %q, want %q", got, wantRaw)
		}
		if got := spool.scalarAt(0, 0).sval; got != text {
			t.Fatalf("sval = %q, want %q", got, text)
		}
		if spool.dataBytes() != spool.plannedData {
			t.Fatalf("len(data)=%d != plannedData=%d", spool.dataBytes(), spool.plannedData)
		}

		var tightFrame statementFrame
		if err := tightFrame.begin(ExecOptions{IntermediateBytes: exactCharge - 1}); err != nil {
			t.Fatal(err)
		}
		var rejected relationSpool
		_, err = rejected.materialize(stmt.cursor(&result), 1, &tightFrame, nil, "ctrl spool")
		var budgetErr *IntermediateBudgetError
		if !errors.As(err, &budgetErr) {
			t.Fatalf("tight budget err = %v, want *IntermediateBudgetError", err)
		}
		if cap(rejected.columns) != 0 || rejected.dataCapacity() != 0 || rejected.rows != 0 {
			t.Fatalf("rejected spool retained cap columns=%d data=%d rows=%d",
				cap(rejected.columns), rejected.dataCapacity(), rejected.rows)
		}
		if tightFrame.intermediate.used != 0 {
			t.Fatalf("rejected spool leaked budget used=%d", tightFrame.intermediate.used)
		}
	})
}

func TestRelationSpoolPublicationRefusesUnmeasuredGrowth(t *testing.T) {
	var spool relationSpool
	if err := spool.begin(1, 1, 1); err != nil {
		t.Fatal(err)
	}
	beforeCap := spool.dataCapacity()
	_, err := spool.ownCell(
		Cell{kind: TypeString, text: strings.Repeat("x", 4096)}, nil,
	)
	if !errors.Is(err, errRelationSpoolSizing) {
		t.Fatalf("undersized publication error = %v, want sizing invariant", err)
	}
	if spool.dataBytes() != 0 || spool.dataCapacity() != beforeCap {
		t.Fatalf("rejected publication changed data len/cap to %d/%d, want 0/%d",
			spool.dataBytes(), spool.dataCapacity(), beforeCap)
	}
}

func TestRelationSpoolMixedCellWarmMaterializationIsAllocationFree(t *testing.T) {
	large := []byte(`{"blob":"` + strings.Repeat("z", 64<<10) + `"}`)
	var decoded []byte
	cells := []Cell{
		{kind: TypeString, text: "computed\nstring"},
		{kind: TypeNumber, flag: cellInteger, word: uint64(99)},
		{kind: TypeNumber, word: math.Float64bits(1.25)},
		cellFromScalar(classifyRawInto(vibejson.RawValue{Src: large}, &decoded)),
		cellFromScalar(scalar{kind: kindNull}),
		nullCell(),
	}
	result := Result{Columns: make([]ResultColumn, len(cells)), RowCount: 1}
	for column := range cells {
		result.Columns[column].Cells = []Cell{cells[column]}
	}
	statement := Statement{outputs: len(cells)}
	var spool relationSpool
	run := func() {
		var frame statementFrame
		if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
			panic(err)
		}
		charge, err := spool.materialize(
			statement.cursor(&result), len(cells), &frame, nil,
			"allocation relation spool",
		)
		if err != nil {
			panic(err)
		}
		frame.intermediate.release(charge)
		sqlSink += spool.dataBytes()
	}
	run()
	run()
	if got := alloctest.PerRun(100, run); got != 0 {
		t.Fatalf("warmed mixed relation materialization allocated %.1f times, want 0", got)
	}
}

func TestRelationSpoolExecutionMatchesSegmentOracle(t *testing.T) {
	rows := [][]string{
		{`1`, `{"x":"one"}`},
		{`3.00`, `{"x":"three"}`},
		{`2e0`, `{"x":"two"}`},
		{`null`, `{"x":"nil"}`},
	}
	spool := buildRelationSpoolForTest(t, rows)
	segment := mustSegment(t,
		`{"0":1,"1":{"x":"one"}}`,
		`{"0":3.00,"1":{"x":"three"}}`,
		`{"0":2e0,"1":{"x":"two"}}`,
		`{"0":null,"1":{"x":"nil"}}`,
	)
	plan := Select(Path("/0"), Path("/1/x")).
		Where(Cmp("/0", Gt, 1)).
		OrderBy("/0", Desc)
	var relationExec, segmentExec Exec
	if err := plan.RunInto(&relationExec, fromRelationSpool(&spool)); err != nil {
		t.Fatalf("relation execution: %v", err)
	}
	if err := plan.RunInto(&segmentExec, FromSegment(segment)); err != nil {
		t.Fatalf("segment oracle: %v", err)
	}
	assertResultCellsEqual(t, relationExec.Result, segmentExec.Result)
}

func TestRelationSpoolExecutionErrorsClearBorrowsAndExecReuses(t *testing.T) {
	spool := buildRelationSpoolForTest(t, [][]string{
		{`1`, `{"x":"one"}`},
		{`2`, `{"x":"two"}`},
		{`3`, `{"x":"one"}`},
	})
	tests := []struct {
		name string
		plan *Query
	}{
		{
			name: "ordered projection result budget",
			plan: Select(Path("/1/x")).OrderBy("/1/x", Asc),
		},
		{
			name: "grouped aggregate result budget",
			plan: Select(Path("/1/x"), Count()).
				GroupBy("/1/x").OrderBy("/1/x", Asc),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var exec Exec
			exec.Options.ResultBytes = 1
			err := test.plan.RunInto(&exec, fromRelationSpool(&spool))
			var budgetErr *ResultBudgetError
			if !errors.As(err, &budgetErr) {
				t.Fatalf("RunInto error = %v, want result budget", err)
			}
			assertWorkspaceBorrowedViewsCleared(t, &exec.Workspace)
			if exec.Result.RowCount != 0 {
				t.Fatalf("failed result retained %d rows", exec.Result.RowCount)
			}

			exec.Options.ResultBytes = -1
			if err := test.plan.RunInto(&exec, fromRelationSpool(&spool)); err != nil {
				t.Fatalf("Exec reuse: %v", err)
			}
			if exec.Result.RowCount == 0 {
				t.Fatal("Exec reuse returned no rows")
			}
		})
	}
}

func TestSQLRelationSpoolPreservesExactOwnedValuesAndMissing(t *testing.T) {
	var database store.Database
	docs, err := database.CreateTable("docs", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := docs.Put("one", []byte(
		`{"explicit":null,"decimal":12345678901234567890.0100,`+
			`"nested":{"a":[true,{"x":2}]},"escaped":"line\nend"}`,
	)); err != nil {
		t.Fatal(err)
	}
	stmt, err := PrepareStatement(
		`SELECT d.missing, d.explicit, d.decimal, d.nested.a[1].x, d.escaped ` +
			`FROM (SELECT missing, explicit, decimal, nested, escaped FROM docs) d`,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	var exec Exec
	cursor, err := stmt.RunInto(
		&exec, FromDatabase(database.Snapshot(), stmt.Table()), nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	if !cursor.Next() {
		t.Fatal("relation returned no row")
	}
	want := []string{
		"null", "null", "12345678901234567890.0100", "2", `"line\nend"`,
	}
	for i := range want {
		if got := cursor.Cell(i).String(); got != want[i] {
			t.Fatalf("cell %d = %q, want %q", i, got, want[i])
		}
	}
	d := stmt.derived()
	if d.spool.scalarAt(0, 0).raw != nil {
		t.Fatalf("missing output raw = %q, want nil missing marker", d.spool.scalarAt(0, 0).raw)
	}
	if got := string(d.spool.scalarAt(1, 0).raw); got != "null" {
		t.Fatalf("explicit null raw = %q, want null", got)
	}
	text, ok := cursor.Cell(4).Text()
	if !ok || text != "line\nend" {
		t.Fatalf("escaped text = (%q,%t), want decoded newline", text, ok)
	}
}

func TestSQLRelationSpoolBudgetRejectsBeforeGrowth(t *testing.T) {
	catalog := subqueryDatabase(t)
	const text = `SELECT d.id, d.tier FROM (` +
		`SELECT id, tier FROM customers ORDER BY id` +
		`) d`

	probe, err := PrepareStatement(text)
	if err != nil {
		t.Fatal(err)
	}
	child := probe.derived().stmt
	var childExec Exec
	if _, err := child.RunInto(
		&childExec, FromDatabase(catalog, child.Table()), nil,
	); err != nil {
		t.Fatal(err)
	}
	resultBytes := childExec.Result.resultBytesUsed
	var probeExec Exec
	if _, err := probe.RunInto(
		&probeExec, FromDatabase(catalog, probe.Table()), nil,
	); err != nil {
		t.Fatal(err)
	}
	spoolBytes := probe.derived().activeBytes
	probe.Release()
	if resultBytes <= 0 || spoolBytes <= 0 {
		t.Fatalf("charges = result %d spool %d, want positive", resultBytes, spoolBytes)
	}

	stmt, err := PrepareStatement(text)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	var exec Exec
	exec.Options.IntermediateBytes = resultBytes + spoolBytes - 1
	_, err = stmt.RunInto(
		&exec, FromDatabase(catalog, stmt.Table()), nil,
	)
	var budgetErr *IntermediateBudgetError
	if !errors.As(err, &budgetErr) || budgetErr.Resource != "derived relation spool" {
		t.Fatalf("RunInto error = %#v, want relation spool budget", err)
	}
	spool := &stmt.derived().spool
	if cap(spool.columns) != 0 || spool.dataCapacity() != 0 || spool.rows != 0 {
		t.Fatalf("rejected spool grew columns=%d data=%d rows=%d",
			cap(spool.columns), spool.dataCapacity(), spool.rows)
	}
}

func TestSQLRelationSpoolStaleViewsInvalidateAndRecover(t *testing.T) {
	catalog := subqueryDatabase(t)
	stmt, err := PrepareStatement(
		`SELECT d.id FROM (SELECT id FROM customers ORDER BY id) d`,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	var exec Exec
	stale, err := stmt.RunInto(
		&exec, FromDatabase(catalog, stmt.Table()), nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	if !stale.Next() {
		t.Fatal("first execution returned no row")
	}
	exec.Options.IntermediateBytes = -2
	if _, err := stmt.RunInto(
		&exec, FromDatabase(catalog, stmt.Table()), nil,
	); err == nil {
		t.Fatal("invalid execution option succeeded")
	}
	spool := &stmt.derived().spool
	if spool.rows != 0 || spool.dataBytes() != 0 || exec.Result.RowCount != 0 || stale.Next() {
		t.Fatalf("failed attempt retained stale state: spool rows=%d data=%d result=%d",
			spool.rows, spool.dataBytes(), exec.Result.RowCount)
	}
	for column := range spool.columns {
		if len(spool.columns[column].cells) != 0 {
			t.Fatalf("stale spool column %d retained %d rows", column, len(spool.columns[column].cells))
		}
	}

	exec.Options.IntermediateBytes = 0
	cursor, err := stmt.RunInto(
		&exec, FromDatabase(catalog, stmt.Table()), nil,
	)
	if err != nil || !cursor.Next() || cursor.Cell(0).String() != `"c1"` {
		t.Fatalf("recovery = cursor(%v) err %v", cursor.Row(), err)
	}
}

func TestSQLRelationSpoolCancellationDoesNotPublishAndRecovers(t *testing.T) {
	catalog := subqueryDatabase(t)
	stmt, err := PrepareStatement(
		`SELECT d.id FROM (SELECT id FROM customers ORDER BY id) d`,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	var cancel CancelFlag
	cancel.Cancel()
	var exec Exec
	exec.Options.Cancel = &cancel
	if _, err := stmt.RunInto(
		&exec, FromDatabase(catalog, stmt.Table()), nil,
	); !errors.Is(err, ErrCanceled) {
		t.Fatalf("canceled RunInto error = %v, want ErrCanceled", err)
	}
	spool := &stmt.derived().spool
	if spool.rows != 0 || spool.dataBytes() != 0 || exec.Result.RowCount != 0 {
		t.Fatalf("canceled execution published rows=%d data=%d result=%d",
			spool.rows, spool.dataBytes(), exec.Result.RowCount)
	}
	cancel.Reset()
	cursor, err := stmt.RunInto(
		&exec, FromDatabase(catalog, stmt.Table()), nil,
	)
	if err != nil || !cursor.Next() {
		t.Fatalf("post-cancel recovery failed: row=%d err=%v", cursor.Row(), err)
	}
	cancel.Cancel()
	if _, err := stmt.RunInto(
		&exec, FromDatabase(catalog, stmt.Table()), nil,
	); !errors.Is(err, ErrCanceled) {
		t.Fatalf("cancel after success error = %v, want ErrCanceled", err)
	}
	if spool.rows != 0 || spool.dataBytes() != 0 || exec.Result.RowCount != 0 {
		t.Fatalf("cancel after success retained rows=%d data=%d result=%d",
			spool.rows, spool.dataBytes(), exec.Result.RowCount)
	}
	assertWorkspaceBorrowedViewsCleared(t, &exec.Workspace)
	cancel.Reset()
	if _, err := stmt.RunInto(
		&exec, FromDatabase(catalog, stmt.Table()), nil,
	); err != nil {
		t.Fatalf("second post-cancel reuse: %v", err)
	}
}

func TestSQLRelationSpoolWarmExecutionIsAllocationFree(t *testing.T) {
	catalog := subqueryDatabase(t)
	stmt, err := PrepareStatement(
		`SELECT d.id, d.score FROM (` +
			`SELECT id, score FROM customers WHERE tier = ?` +
			`) d WHERE d.id <> ? ORDER BY d.id`,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	var exec Exec
	defer exec.Release()
	args := []any{"pro", "missing"}
	run := func() {
		cursor, err := stmt.RunInto(
			&exec, FromDatabase(catalog, stmt.Table()), args,
		)
		if err != nil {
			panic(err)
		}
		for cursor.Next() {
			sqlSink += len(cursor.Cell(0).Payload())
		}
	}
	run()
	run()
	if got := alloctest.PerRun(100, run); got != 0 {
		t.Fatalf("warmed relation spool execution allocated %.1f times, want 0", got)
	}
}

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
	if err := plan.RunInto(&relExec, fromRelationSpool(&spool)); err != nil {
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
	shape, err := measureWindowExecution(&input, &plan, nil)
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
