package query

import (
	"bytes"
	"encoding/binary"
	"hash/maphash"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

type testBugFixSettings struct{ val string }

func (s testBugFixSettings) CurrentSetting(string, bool) (string, bool, error) {
	return s.val, true, nil
}
func (s testBugFixSettings) SetConfig(_, v string, valid, _ bool) (string, bool, error) {
	return v, valid, nil
}

func TestBugFixFixpointComputedFloatRoundTrip(t *testing.T) {
	for _, f := range []float64{0.0, 1.5, -3.25, 1.25e-5} {
		in := Cell{kind: TypeNumber, word: math.Float64bits(f)}
		out := fromFixpointCell(toFixpointCell(in))
		got, ok := out.Float64()
		if !ok || got != f {
			t.Fatalf("round-trip %v: got (%v, %v) cell=%+v", f, got, ok, out)
		}
	}
}

func TestBugFixComputedFloatZeroCells(t *testing.T) {
	zero := Cell{kind: TypeNumber, word: math.Float64bits(0.0)}
	res := &Result{Columns: []ResultColumn{{Cells: []Cell{zero}}}, RowCount: 1}
	var ds resultDepSource
	ds.r = res
	qc := ds.Cell(0, 0)
	if string(qc.Raw) != "0" {
		t.Fatalf("resultDepSource.Cell(0.0).Raw = %q, want %q", string(qc.Raw), "0")
	}
	roundTrip := fromQCell(toQCell(zero))
	if roundTrip.flag != 0 || roundTrip.word != 0 {
		t.Fatalf("fromQCell(float64(0.0)) = %+v, want flag=0 word=0", roundTrip)
	}
}

func TestBugFixExtAggHavingThreeValuedLogic(t *testing.T) {
	seg := buildTestSegment(t, []string{
		`{"g":1,"amount":10,"tag":"a"}`,
		`{"g":2,"amount":null,"tag":"b"}`,
		`{"g":3,"amount":0,"tag":"c"}`,
	})
	cases := []struct {
		sql      string
		wantRows int
	}{
		// NULL aggregate: NOT (SUM(amount) > 0) is UNKNOWN (dropped), only g=3 (0 > 0 is FALSE -> NOT FALSE is TRUE).
		{`SELECT g, ARRAY_AGG(tag) FROM t GROUP BY g HAVING NOT (SUM(amount) > 0)`, 1},
		// NOT IN with NULL returns 0 rows.
		{`SELECT g, ARRAY_AGG(tag) FROM t GROUP BY g HAVING g NOT IN (2, NULL)`, 0},
		// g=1: 1 NOT BETWEEN NULL AND 5 => NOT (UNKNOWN AND TRUE) => UNKNOWN (dropped).
		// g=3: 3 NOT BETWEEN NULL AND 5 => UNKNOWN (dropped).
		{`SELECT g, ARRAY_AGG(tag) FROM t GROUP BY g HAVING g NOT BETWEEN NULL AND 5`, 0},
		// g=2: 2 NOT BETWEEN NULL AND 1 => NOT (UNKNOWN AND FALSE) => NOT FALSE => TRUE.
		// g=3: 3 NOT BETWEEN NULL AND 1 => TRUE.
		{`SELECT g, ARRAY_AGG(tag) FROM t GROUP BY g HAVING g NOT BETWEEN NULL AND 1`, 2},
	}
	for _, tc := range cases {
		stmt, err := PrepareStatement(tc.sql)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", tc.sql, err)
		}
		var ex Exec
		cur, err := stmt.RunInto(&ex, FromSegment(seg), nil)
		if err != nil {
			ex.Release()
			stmt.Release()
			t.Fatalf("RunInto(%q): %v", tc.sql, err)
		}
		rows := collectCursorMatrix(t, &cur, len(stmt.Columns()))
		ex.Release()
		stmt.Release()
		if len(rows) != tc.wantRows {
			t.Fatalf("%s: got %d rows (%+v), want %d", tc.sql, len(rows), rows, tc.wantRows)
		}
	}
}

func TestBugFixPGArrayLiteralTypeAwareAndSemanticOrder(t *testing.T) {
	var c compiler
	vals, hasNull, isNull, err := c.parseArrayParamValuesForType([]byte(`{t,f,true,false,100,001,NULL}`), sqlast.SQLTypeText)
	if err != nil || isNull || !hasNull || len(vals) != 6 {
		t.Fatalf("text array parse: len=%d hasNull=%v isNull=%v err=%v", len(vals), hasNull, isNull, err)
	}
	want := []string{"t", "f", "true", "false", "100", "001"}
	for i, w := range want {
		sp, ok := vals[i].(*string)
		if !ok || *sp != w {
			t.Fatalf("elem %d = %#v (%T), want string %q", i, vals[i], vals[i], w)
		}
	}
	// Unknown type preserves coercion.
	uvals, uHasNull, _, err := c.parseArrayParamValuesForType([]byte(`{t,f,100,NULL}`), sqlast.SQLTypeUnknown)
	if err != nil || !uHasNull || len(uvals) != 3 {
		t.Fatalf("unknown array parse: len=%d hasNull=%v err=%v", len(uvals), uHasNull, err)
	}
	if uvals[0] != true || uvals[1] != false || uvals[2] != int64(100) {
		t.Fatalf("unknown array values = %#v, want [true false 100]", uvals)
	}
	// lowerArrayQuantParam preserves semanticOrder on INTERVAL.
	var stmt Statement
	expr := &sqlast.Expr{
		Kind: sqlast.ExprArrayQuant,
		Op:   sqlast.OpEq,
		Path: &sqlast.PathExpr{
			Segments: []sqlast.Segment{{Key: "dur"}},
			Type:     sqlast.SQLTypeInterval,
		},
		ScalarRight: &sqlast.ScalarExpr{
			Kind:  sqlast.ScalarLiteral,
			Value: sqlast.Operand{Kind: sqlast.OperandString, Text: "{24 hours}"},
		},
	}
	pred, err := stmt.lowerArrayQuantParam(expr, true, nil)
	if err != nil {
		t.Fatalf("lowerArrayQuantParam: %v", err)
	}
	if pred.sem != semanticInterval {
		t.Fatalf("pred.sem = %v, want %v", pred.sem, semanticInterval)
	}
}

func TestBugFixSemanticOrderNonJITAndColumnarGuards(t *testing.T) {
	day := scalar{kind: kindString, sval: "1 day"}
	hours24 := scalar{kind: kindString, sval: "24 hours"}
	if got := compareTriSemantic(semanticInterval, day, havingLit{value: hours24, known: true}, Eq); got != triTrue {
		t.Fatalf("compareTriSemantic(interval) = %v, want triTrue", got)
	}
	if got := memberTriSemantic(semanticInterval, day, []havingLit{{value: hours24, known: true}}); got != triTrue {
		t.Fatalf("memberTriSemantic(interval) = %v, want triTrue", got)
	}
	var scratch []byte
	k1 := appendExtKeyCellSemantic(nil, semanticInterval, Cell{kind: TypeString, text: "1 day"}, &scratch)
	k2 := appendExtKeyCellSemantic(nil, semanticInterval, Cell{kind: TypeString, text: "24 hours"}, &scratch)
	if !bytes.Equal(k1, k2) {
		t.Fatalf("appendExtKeyCellSemantic(interval) mismatch: %x != %x", k1, k2)
	}
	var mb markBinding
	mb.seed = maphash.MakeSeed()
	var work heapWorkBudget
	h1, err1 := mb.hashBuildScalar(semanticInterval, day, &work)
	h2, err2 := mb.hashBuildScalar(semanticInterval, hours24, &work)
	if err1 != nil || err2 != nil || h1 != h2 {
		t.Fatalf("mark hashBuildScalar(interval): h1=%x h2=%x err1=%v err2=%v", h1, h2, err1, err2)
	}
	j1 := scalar{kind: kindContainer, raw: []byte(`{"a":1,"b":2}`)}
	j2 := scalar{kind: kindContainer, raw: []byte(`{"b":2,"a":1}`)}
	jh1, jerr1 := mb.hashBuildScalar(semanticJSONB, j1, &work)
	jh2, jerr2 := mb.hashBuildScalar(semanticJSONB, j2, &work)
	if jerr1 != nil || jerr2 != nil || jh1 != jh2 {
		t.Fatalf("mark hashBuildScalar(jsonb): jh1=%x jh2=%x err1=%v err2=%v", jh1, jh2, jerr1, jerr2)
	}
	// Columnar fast plan / unbounded order reject semantic orders and groupOrders.
	p1 := &plan{order: []planOrder{{slot: 0, value: 0, sem: semanticInterval}}, hasLimit: true, limit: 10}
	if p1.canRunColumnarFastPlan() {
		t.Fatal("canRunColumnarFastPlan accepted semanticInterval order")
	}
	p2 := &plan{order: []planOrder{{slot: 0, value: 0, sem: semanticInterval}}}
	if p2.canRunColumnarUnboundedOrder() {
		t.Fatal("canRunColumnarUnboundedOrder accepted semanticInterval order")
	}
	p3 := &plan{grouped: true, groupOrders: []semanticOrder{semanticInterval}}
	if p3.canRunColumnarFastPlan() {
		t.Fatal("canRunColumnarFastPlan accepted groupOrders")
	}
	if p3.canRunColumnarUnboundedOrder() {
		t.Fatal("canRunColumnarUnboundedOrder accepted groupOrders")
	}
	// WindowPages rowKeysEqual uses keySem.
	wp := WindowPages{keySem: []semanticOrder{semanticInterval}}
	res := &Result{Columns: []ResultColumn{{Cells: []Cell{{kind: TypeString, text: "1 day"}, {kind: TypeString, text: "24 hours"}}}}, RowCount: 2}
	if !wp.rowKeysEqual([]int{0}, res, 0, 1) {
		t.Fatal("WindowPages.rowKeysEqual failed to equate '1 day' and '24 hours' under semanticInterval")
	}
}

func TestBugFixWindowPagesFloatSumAvg(t *testing.T) {
	st := pageWindowColumn{float: true}
	var w Workspace
	w.aggregateBudget.begin(defaultAggregateBytes)
	if err := accumulatePageWindow(&st, sqlast.WindowSum, scalar{kind: kindNumber, num: []byte("0.1")}, &w.aggregateBudget); err != nil {
		t.Fatal(err)
	}
	if err := accumulatePageWindow(&st, sqlast.WindowSum, scalar{kind: kindNumber, num: []byte("0.2")}, &w.aggregateBudget); err != nil {
		t.Fatal(err)
	}
	sumCell, err := w.floatSumCell(&st.acc, false)
	if err != nil {
		t.Fatal(err)
	}
	a, b := 0.1, 0.2
	wantSum := a + b
	gotSum, ok := sumCell.Float64()
	if !ok || gotSum != wantSum {
		t.Fatalf("float sum = (%v, %v), want %v", gotSum, ok, wantSum)
	}
	avgCell, err := w.floatSumCell(&st.acc, true)
	if err != nil {
		t.Fatal(err)
	}
	wantAvg := wantSum / 2
	gotAvg, ok := avgCell.Float64()
	if !ok || gotAvg != wantAvg {
		t.Fatalf("float avg = (%v, %v), want %v", gotAvg, ok, wantAvg)
	}
}

func TestBugFixColumnWindowIllegalFrames(t *testing.T) {
	c := &colCompiler{windows: &colWindows{}}
	cases := []struct {
		name  string
		start sqlast.WindowFrameBoundKind
		end   sqlast.WindowFrameBoundKind
	}{
		{"unbounded_following_start", sqlast.WindowUnboundedFollowing, sqlast.WindowUnboundedFollowing},
		{"unbounded_preceding_end", sqlast.WindowUnboundedPreceding, sqlast.WindowUnboundedPreceding},
		{"current_to_preceding", sqlast.WindowCurrentRow, sqlast.WindowPreceding},
		{"following_to_current", sqlast.WindowFollowing, sqlast.WindowCurrentRow},
		{"following_to_preceding", sqlast.WindowFollowing, sqlast.WindowPreceding},
	}
	for _, tc := range cases {
		win := &sqlast.WindowExpr{
			Kind: sqlast.WindowRowNumber,
			Spec: sqlast.WindowSpec{
				Frame: sqlast.WindowFrame{
					Explicit:  true,
					Unit:      sqlast.WindowFrameRows,
					Start:     sqlast.WindowFrameBound{Kind: tc.start, Offset: sqlast.Operand{Kind: sqlast.OperandNumber, Text: "1"}},
					End:       sqlast.WindowFrameBound{Kind: tc.end, Offset: sqlast.Operand{Kind: sqlast.OperandNumber, Text: "1"}},
					Exclusion: sqlast.WindowExcludeNoOthers,
				},
			},
		}
		if got := c.window(win); got != nil {
			t.Fatalf("%s: expected nil fallback for illegal frame, got %+v", tc.name, got)
		}
	}
}

func TestBugFixJoinOnScalarBindUnbindRuntimeOptions(t *testing.T) {
	var sc statementScalar
	sc.ensureState()
	sc.hasExtOrCustom = true
	opts := ExecOptions{
		Replay:                     true,
		Settings:                   testBugFixSettings{val: "ok"},
		TrgmSimilarityThreshold:    0.42,
		TrgmSimilarityThresholdSet: true,
	}
	sc.bindRuntimeOptions(opts)
	if !sc.state.Replay || sc.state.Settings == nil || sc.state.Host != &sc {
		t.Fatalf("bindRuntimeOptions failed: replay=%v settings=%v host=%v", sc.state.Replay, sc.state.Settings, sc.state.Host)
	}
	if sc.extState == nil || !sc.extState.trgmThresholdSet || sc.extState.trgmThreshold != 0.42 {
		t.Fatalf("extState not bound: %+v", sc.extState)
	}
	sc.unbindRuntimeOptions()
	if sc.state.Replay || sc.state.Settings != nil || sc.extState.settings != nil || sc.extState.trgmThresholdSet {
		t.Fatalf("unbindRuntimeOptions leaked state: replay=%v settings=%v ext=%+v", sc.state.Replay, sc.state.Settings, sc.extState)
	}
}

func TestBugFixDenseGroupJITDescMultiOrder(t *testing.T) {
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "dense.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	tbl, err := durable.Create(f, durable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()
	specs := []columnbatch.ColSpec{
		{Name: "g", Type: columnbatch.TypeInt64},
		{Name: "v", Type: columnbatch.TypeInt64},
	}
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	b.ResetSchema(specs...)
	const n = 256
	keys := make([][]byte, n)
	kbuf := make([]byte, n*8)
	for i := range n {
		kb := kbuf[i*8 : i*8+8]
		binary.BigEndian.PutUint64(kb, uint64(i))
		keys[i] = kb
		b.Cols[0].AppendInt64(int64(i % 4))
		b.Cols[1].AppendInt64(1)
	}
	b.Rows = n
	if err := tbl.PutColumnarBatches(keys, []*columnbatch.Batch{b}); err != nil {
		t.Fatal(err)
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	schema := &ColumnarSchema{Columns: []string{"g", "v"}}
	stmt, err := PrepareStatement(`SELECT g, COUNT(*), SUM(v) FROM t GROUP BY g ORDER BY g DESC, g DESC`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	p, err := stmt.q.compiled()
	if err != nil {
		t.Fatal(err)
	}
	var ex Exec
	defer ex.Release()
	ex.Options.Workers = 1
	ex.Result.beginResultBudget(-1, -1)
	ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
	sc := ex.file.ensureColumnar()
	projCols := p.buildColumnarProjection(schema.Columns, sc)
	handled, err := p.tryRunFileColumnarGroupMultiAggJIT(&ex, snap, projCols, sc, ExecStats{})
	if err != nil || !handled {
		t.Fatalf("handled=%v err=%v", handled, err)
	}
	want := []int64{3, 2, 1, 0}
	if ex.Result.RowCount != len(want) {
		t.Fatalf("rowCount = %d, want %d", ex.Result.RowCount, len(want))
	}
	for i, w := range want {
		got, ok := ex.Result.Columns[0].Cells[i].Int64()
		if !ok || got != w {
			t.Fatalf("row %d: got (%d,%v), want %d", i, got, ok, w)
		}
	}
}

func TestBugFixJoinNativeReadyRace(t *testing.T) {
	var b joinBuild
	b.active = true
	b.allInt64 = true
	b.sem = semanticDefault
	b.seed = maphash.MakeSeed()
	for i := range 128 {
		b.int64Keys = append(b.int64Keys, int64(i*2))
	}
	b.ensureAux()
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				_ = b.nativeSemiReady()
				_ = b.nativeSemiExact()
				_ = b.ensureNativeSemiTables()
			}
		}()
	}
	wg.Wait()
	if !b.nativeSemiReady() || !b.nativeSemiExact() {
		t.Fatal("expected native semi tables ready and exact")
	}
}

func TestBugFixInvalidTypedTimestampConstant(t *testing.T) {
	for _, sql := range []string{
		`SELECT TIMESTAMP 'not-a-timestamp'`,
		`SELECT TIMESTAMPTZ 'not-a-timestamp'`,
	} {
		if stmt, err := PrepareStatement(sql); err == nil {
			stmt.Release()
			t.Fatalf("PrepareStatement(%q): expected error for invalid typed timestamp constant", sql)
		}
	}
}
