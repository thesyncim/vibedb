package query

import (
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/exprjit"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func testVecJITSchema() VecPipelineSchema {
	return VecPipelineSchema{
		Cols: []VecPipelineCol{
			{Name: "a", ColIdx: 0, Type: UVecTypeInt64},
			{Name: "b", ColIdx: 1, Type: UVecTypeInt64},
			{Name: "val", ColIdx: 2, Type: UVecTypeInt64},
			{Name: "grp", ColIdx: 3, Type: UVecTypeInt64},
		},
	}
}

func buildVecJITFixture(rows int, withNulls bool) (VecPipelineJITCols, []VecPipelineBatch) {
	rng := rand.New(rand.NewPCG(777, 1337))
	var colData VecPipelineJITCols
	colData.Rows = rows
	nullWords := (rows + 63) >> 6
	for c := range 4 {
		colData.Cols[c] = make([]int64, rows)
		if withNulls {
			colData.Nulls[c] = make([]uint64, nullWords)
		}
	}
	for r := range rows {
		colData.Cols[0][r] = int64(rng.IntN(600))      // a
		colData.Cols[1][r] = int64(rng.IntN(700))      // b
		colData.Cols[2][r] = int64(rng.IntN(200) - 20) // val
		colData.Cols[3][r] = int64(rng.IntN(64))       // grp [0..63]
		if withNulls && r%17 == 0 {
			colData.Nulls[0][r>>6] |= 1 << uint(r&63)
		}
		if withNulls && r%23 == 0 {
			colData.Nulls[1][r>>6] |= 1 << uint(r&63)
		}
		if withNulls && r%19 == 0 {
			colData.Nulls[2][r>>6] |= 1 << uint(r&63)
		}
		if withNulls && r%31 == 0 {
			colData.Nulls[3][r>>6] |= 1 << uint(r&63)
		}
	}

	var batches []VecPipelineBatch
	for off := 0; off < rows; off += UVecBatchRows {
		end := min(off+UVecBatchRows, rows)
		n := end - off
		var b VecPipelineBatch
		b.Cols.Rows = n
		b.Cols.Cols = make([]UVecReg, 4)
		b.GroupCodes = make([]uint32, n)
		b.MetricVals = make([]int64, n)
		if withNulls {
			b.MetricValid = make([]uint64, (n+63)>>6)
		}
		for c := range 4 {
			b.Cols.Cols[c].Kind = UVecTypeInt64
		}
		for i := range n {
			r := off + i
			for c := range 4 {
				b.Cols.Cols[c].I64[i] = colData.Cols[c][r]
				if withNulls && (colData.Nulls[c][r>>6]&(1<<uint(r&63))) != 0 {
					b.Cols.Cols[c].Null.SetNull(i)
				}
			}
			b.GroupCodes[i] = uint32(colData.Cols[3][r])
			b.MetricVals[i] = colData.Cols[2][r]
			if withNulls && (colData.Nulls[2][r>>6]&(1<<uint(r&63))) == 0 {
				b.MetricValid[i>>6] |= 1 << uint(i&63)
			}
		}
		batches = append(batches, b)
	}
	return colData, batches
}

func remapJITCols(plan *VecPipelinePlan, raw VecPipelineJITCols) VecPipelineJITCols {
	var out VecPipelineJITCols
	out.Rows = raw.Rows
	for s := range plan.JITNumCols {
		ci := plan.JITCols[s]
		out.Cols[s] = raw.Cols[ci]
		out.Nulls[s] = raw.Nulls[ci]
	}
	return out
}

func TestVecPipelineExprJITParityExplainAndZeroAllocs(t *testing.T) {
	schema := testVecJITSchema()
	exec := NewTieredExprExecutor(exprjit.DefaultCodeCacheBytes)
	defer func() { _ = exec.Close() }()

	rawCols, batches := buildVecJITFixture(8192, false)
	nullCols, nullBatches := buildVecJITFixture(4096, true)

	// 1. Real parsed SQL: SELECT COUNT(*), SUM(val * 3 + 7) FROM events WHERE a > 10 AND b < 500
	const aggSQL = `SELECT COUNT(*), SUM(val * 3 + 7) FROM events WHERE a > 10 AND b < 500`
	aggStmt, err := sqlast.Parse(aggSQL)
	if err != nil {
		t.Fatalf("Parse aggSQL: %v", err)
	}
	var rwSc ComplexRewriteScratch
	aggPlan, err := CompileVecPipeline(aggStmt, schema, VecPipelineOptions{JITExec: exec}, &rwSc)
	if err != nil {
		t.Fatalf("CompileVecPipeline aggSQL: %v", err)
	}
	if aggPlan.JITProg == nil {
		t.Fatalf("expected aggSQL to lower to exprjit, reason=%q\n%s", aggPlan.JITReason, aggPlan.Explain())
	}
	exp := aggPlan.Explain()
	if exprjit.NativeJITSupported() && !strings.Contains(exp, "exprjit=tier2(") {
		t.Fatalf("EXPLAIN missing exprjit=tier2:\n%s", exp)
	}
	if !exprjit.NativeJITSupported() && !strings.Contains(exp, "exprjit=fallback-nojit(") {
		t.Fatalf("EXPLAIN missing exprjit=fallback-nojit:\n%s", exp)
	}
	t.Logf("EXPLAIN (aggSQL):\n%s", exp)

	var sc VecPipelineScratch
	aggCols := remapJITCols(aggPlan, rawCols)
	for range JITPromoteHits {
		_, err = aggPlan.ExecuteJITColumnsInto(&aggCols, &sc)
		if err != nil {
			t.Fatal(err)
		}
	}
	gotAgg, err := aggPlan.ExecuteJITColumnsInto(&aggCols, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var wantSum int64
	var wantCnt uint64
	for r := range rawCols.Rows {
		if rawCols.Cols[0][r] > 10 && rawCols.Cols[1][r] < 500 {
			wantSum += rawCols.Cols[2][r]*3 + 7
			wantCnt++
		}
	}
	if gotAgg.Eval.Count != wantCnt || gotAgg.Eval.Sum != wantSum {
		t.Fatalf("aggSQL JIT mismatch: got=(cnt=%d,sum=%d) want=(cnt=%d,sum=%d)", gotAgg.Eval.Count, gotAgg.Eval.Sum, wantCnt, wantSum)
	}
	gotBatch, err := aggPlan.ExecuteBatchesInto(batches, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if gotBatch.Agg.CountVal != wantCnt || gotBatch.Agg.Sum != wantSum {
		t.Fatalf("aggSQL ExecuteBatchesInto mismatch: got=%+v want=(cnt=%d,sum=%d)", gotBatch.Agg, wantCnt, wantSum)
	}

	// Warm 0.00 allocs/run gates.
	if a := testing.AllocsPerRun(20, func() {
		_, _ = aggPlan.ExecuteJITColumnsInto(&aggCols, &sc)
	}); a != 0 {
		t.Fatalf("ExecuteJITColumnsInto aggSQL allocs=%v want 0", a)
	}
	if a := testing.AllocsPerRun(20, func() {
		_, _ = aggPlan.ExecuteBatchesInto(batches, &sc)
	}); a != 0 {
		t.Fatalf("ExecuteBatchesInto aggSQL allocs=%v want 0", a)
	}

	// Nullable 3VL parity on ExecuteJITColumnsInto.
	nullAggCols := remapJITCols(aggPlan, nullCols)
	gotNull, err := aggPlan.ExecuteJITColumnsInto(&nullAggCols, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var wNullCnt uint64
	var wNullSum int64
	isNull := func(c, r int) bool { return nullCols.Nulls[c][r>>6]&(1<<uint(r&63)) != 0 }
	for r := range nullCols.Rows {
		if isNull(0, r) || isNull(1, r) || isNull(2, r) {
			continue
		}
		if nullCols.Cols[0][r] > 10 && nullCols.Cols[1][r] < 500 {
			wNullSum += nullCols.Cols[2][r]*3 + 7
			wNullCnt++
		}
	}
	if gotNull.Eval.Count != wNullCnt || gotNull.Eval.Sum != wNullSum {
		t.Fatalf("nullable aggSQL mismatch: got=(%d,%d) want=(%d,%d)", gotNull.Eval.Count, gotNull.Eval.Sum, wNullCnt, wNullSum)
	}
	// Verify ExecuteBatchesInto falls back transparently on nullable MetricValid.
	if _, err := aggPlan.ExecuteBatchesInto(nullBatches, &sc); err != nil {
		t.Fatalf("nullable ExecuteBatchesInto fallback failed: %v", err)
	}

	// 2. Real parsed GROUP BY SQL with BETWEEN and <>.
	const grpSQL = `SELECT grp, SUM(val) FROM events WHERE a BETWEEN 10 AND 400 AND b <> 0 GROUP BY grp`
	grpStmt, err := sqlast.Parse(grpSQL)
	if err != nil {
		t.Fatalf("Parse grpSQL: %v", err)
	}
	grpPlan, err := CompileVecPipeline(grpStmt, schema, VecPipelineOptions{
		GroupDomainHint: 64,
		JITExec:         exec,
	}, &rwSc)
	if err != nil {
		t.Fatalf("CompileVecPipeline grpSQL: %v", err)
	}
	if grpPlan.JITProg == nil || grpPlan.JITProg.Sink != exprjit.SinkGroupCodeSum {
		t.Fatalf("expected GroupCodeSum JIT, reason=%q sink=%v\n%s", grpPlan.JITReason, grpPlan.JITProg, grpPlan.Explain())
	}
	grpCols := remapJITCols(grpPlan, rawCols)
	for range JITPromoteHits {
		_, err = grpPlan.ExecuteJITColumnsInto(&grpCols, &sc)
		if err != nil {
			t.Fatal(err)
		}
	}
	gotGrp, err := grpPlan.ExecuteJITColumnsInto(&grpCols, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var wantGSum [64]int64
	var wantGCnt [64]uint64
	for r := range rawCols.Rows {
		if rawCols.Cols[0][r] >= 10 && rawCols.Cols[0][r] <= 400 && rawCols.Cols[1][r] != 0 {
			g := rawCols.Cols[3][r]
			wantGSum[g] += rawCols.Cols[2][r]
			wantGCnt[g]++
		}
	}
	for g := range 64 {
		if gotGrp.GroupSums[g] != wantGSum[g] || gotGrp.GroupCounts[g] != wantGCnt[g] {
			t.Fatalf("group %d mismatch: got=(%d,%d) want=(%d,%d)", g, gotGrp.GroupSums[g], gotGrp.GroupCounts[g], wantGSum[g], wantGCnt[g])
		}
	}
	if a := testing.AllocsPerRun(20, func() {
		_, _ = grpPlan.ExecuteJITColumnsInto(&grpCols, &sc)
	}); a != 0 {
		t.Fatalf("ExecuteJITColumnsInto grpSQL allocs=%v want 0", a)
	}
	// Parity vs ExecuteBatchesInto with DisableJIT (UniversalVecVM).
	grpVMPlan, err := CompileVecPipeline(grpStmt, schema, VecPipelineOptions{
		GroupDomainHint: 64,
		DisableJIT:      true,
	}, &rwSc)
	if err != nil {
		t.Fatal(err)
	}
	if grpVMPlan.JITProg != nil || !strings.Contains(grpVMPlan.Explain(), "exprjit=fallback(disabled)") {
		t.Fatalf("expected DisableJIT fallback in EXPLAIN:\n%s", grpVMPlan.Explain())
	}
	vmGrp, err := grpVMPlan.ExecuteBatchesInto(batches, &sc)
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range vmGrp.Groups {
		if wantGSum[g.Code] != g.Stats.Sum || wantGCnt[g.Code] != g.Stats.CountVal {
			t.Fatalf("VM group %d mismatch: got=%+v want=(%d,%d)", g.Code, g.Stats, wantGSum[g.Code], wantGCnt[g.Code])
		}
	}

	// 3. Real parsed filtered scan with CASE WHEN.
	const scanSQL = `SELECT val FROM events WHERE (a > 10 AND b < 500) OR CASE WHEN grp >= 50 THEN 1 ELSE 0 END = 1`
	scanStmt, err := sqlast.Parse(scanSQL)
	if err != nil {
		t.Fatalf("Parse scanSQL: %v", err)
	}
	scanPlan, err := CompileVecPipeline(scanStmt, schema, VecPipelineOptions{JITExec: exec}, &rwSc)
	if err != nil {
		t.Fatalf("CompileVecPipeline scanSQL: %v", err)
	}
	if scanPlan.JITProg == nil || scanPlan.JITProg.Sink != exprjit.SinkFilterIndices {
		t.Fatalf("expected FilterIndices JIT, reason=%q\n%s", scanPlan.JITReason, scanPlan.Explain())
	}
	scanCols := remapJITCols(scanPlan, rawCols)
	for range JITPromoteHits {
		_, err = scanPlan.ExecuteJITColumnsInto(&scanCols, &sc)
		if err != nil {
			t.Fatal(err)
		}
	}
	gotScan, err := scanPlan.ExecuteJITColumnsInto(&scanCols, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var wantScan uint64
	for r := range rawCols.Rows {
		if (rawCols.Cols[0][r] > 10 && rawCols.Cols[1][r] < 500) || rawCols.Cols[3][r] >= 50 {
			wantScan++
		}
	}
	if gotScan.Eval.Count != wantScan {
		t.Fatalf("scanSQL count mismatch: got=%d want=%d", gotScan.Eval.Count, wantScan)
	}
	if a := testing.AllocsPerRun(20, func() {
		_, _ = scanPlan.ExecuteJITColumnsInto(&scanCols, &sc)
	}); a != 0 {
		t.Fatalf("ExecuteJITColumnsInto scanSQL allocs=%v want 0", a)
	}

	// 4. String/LIKE query transparently falls back to UniversalVecVM.
	likeStmt, err := sqlast.Parse(complexPipelineSQL)
	if err != nil {
		t.Fatal(err)
	}
	likePlan, err := CompileVecPipeline(likeStmt, testVecPipelineSchema(), VecPipelineOptions{GroupDomainHint: 64}, &rwSc)
	if err != nil {
		t.Fatal(err)
	}
	if likePlan.JITProg != nil || !strings.Contains(likePlan.Explain(), "exprjit=fallback(") {
		t.Fatalf("expected string/LIKE query fallback, EXPLAIN:\n%s", likePlan.Explain())
	}

	// 5. JIT-MULTI-2 live SQL wiring:
	//    (a) IS NULL / IS NOT NULL
	nullSQL := `SELECT COUNT(*) FROM events WHERE a IS NOT NULL AND b IS NULL`
	nullStmt, err := sqlast.Parse(nullSQL)
	if err != nil {
		t.Fatalf("Parse nullSQL: %v", err)
	}
	nullPlan, err := CompileVecPipeline(nullStmt, schema, VecPipelineOptions{JITExec: exec}, &rwSc)
	if err != nil {
		t.Fatalf("CompileVecPipeline nullSQL: %v", err)
	}
	if nullPlan.JITProg == nil {
		t.Fatalf("expected nullSQL to lower to exprjit, reason=%q", nullPlan.JITReason)
	}
	nullQCols := remapJITCols(nullPlan, nullCols)
	gotNullCnt, err := nullPlan.ExecuteJITColumnsInto(&nullQCols, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var wantNullCnt uint64
	for r := range nullCols.Rows {
		if !isNull(0, r) && isNull(1, r) {
			wantNullCnt++
		}
	}
	if gotNullCnt.Eval.Count != wantNullCnt {
		t.Fatalf("IS [NOT] NULL mismatch: got=%d want=%d", gotNullCnt.Eval.Count, wantNullCnt)
	}

	//    (b) Constant DIV / MOD (Granlund-Montgomery magic multiply-high) & LEAST/GREATEST
	mathSQL := `SELECT SUM(GREATEST(0, LEAST(50, val / 3 + val % 7))) FROM events WHERE a < 500`
	mathStmt, err := sqlast.Parse(mathSQL)
	if err != nil {
		t.Fatalf("Parse mathSQL: %v", err)
	}
	mathPlan, err := CompileVecPipeline(mathStmt, schema, VecPipelineOptions{JITExec: exec}, &rwSc)
	if err != nil {
		t.Fatalf("CompileVecPipeline mathSQL: %v", err)
	}
	if mathPlan.JITProg == nil {
		t.Fatalf("expected mathSQL to lower to exprjit, reason=%q", mathPlan.JITReason)
	}
	hasDiv, hasMod, hasMin2, hasMax2 := false, false, false, false
	for _, n := range mathPlan.JITProg.Nodes {
		switch n.Op {
		case exprjit.OpDivConst:
			hasDiv = true
		case exprjit.OpModConst:
			hasMod = true
		case exprjit.OpMin2:
			hasMin2 = true
		case exprjit.OpMax2:
			hasMax2 = true
		}
	}
	if !hasDiv || !hasMod || !hasMin2 || !hasMax2 {
		t.Fatalf("mathSQL missing JIT-MULTI-2 ops: div=%v mod=%v min2=%v max2=%v nodes=%+v", hasDiv, hasMod, hasMin2, hasMax2, mathPlan.JITProg.Nodes)
	}
	mathCols := remapJITCols(mathPlan, rawCols)
	for range JITPromoteHits {
		if _, err := mathPlan.ExecuteJITColumnsInto(&mathCols, &sc); err != nil {
			t.Fatal(err)
		}
	}
	gotMath, err := mathPlan.ExecuteJITColumnsInto(&mathCols, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var wantMathSum int64
	for r := range rawCols.Rows {
		if rawCols.Cols[0][r] < 500 {
			v := rawCols.Cols[2][r]
			x := v/3 + v%7
			if x > 50 {
				x = 50
			}
			if x < 0 {
				x = 0
			}
			wantMathSum += x
		}
	}
	if gotMath.Eval.Sum != wantMathSum {
		t.Fatalf("mathSQL mismatch: got=%d want=%d", gotMath.Eval.Sum, wantMathSum)
	}
	if a := testing.AllocsPerRun(20, func() {
		_, _ = mathPlan.ExecuteJITColumnsInto(&mathCols, &sc)
	}); a != 0 {
		t.Fatalf("ExecuteJITColumnsInto mathSQL allocs=%v want 0", a)
	}

	//    (c) Divisor 0 must gracefully decline JIT (fail-closed)
	div0Stmt, err := sqlast.Parse(`SELECT SUM(val / 0) FROM events`)
	if err != nil {
		t.Fatal(err)
	}
	div0Plan, err := CompileVecPipeline(div0Stmt, schema, VecPipelineOptions{JITExec: exec}, &rwSc)
	if err != nil {
		t.Fatal(err)
	}
	if div0Plan.JITProg != nil {
		t.Fatalf("expected div-by-zero to decline JIT")
	}

	//    (d) Fused SinkGroupMinMaxSumCount via SQL GROUP BY
	grpMMSQL := `SELECT grp, COUNT(*), SUM(val), MIN(val), MAX(val) FROM events WHERE a < 400 GROUP BY grp`
	grpMMStmt, err := sqlast.Parse(grpMMSQL)
	if err != nil {
		t.Fatalf("Parse grpMMSQL: %v", err)
	}
	grpMMPlan, err := CompileVecPipeline(grpMMStmt, schema, VecPipelineOptions{
		GroupDomainHint: 64,
		JITExec:         exec,
	}, &rwSc)
	if err != nil {
		t.Fatalf("CompileVecPipeline grpMMSQL: %v", err)
	}
	if grpMMPlan.JITProg == nil || grpMMPlan.JITProg.Sink != exprjit.SinkGroupMinMaxSumCount {
		t.Fatalf("expected SinkGroupMinMaxSumCount JIT, reason=%q prog=%+v", grpMMPlan.JITReason, grpMMPlan.JITProg)
	}
	grpMMCols := remapJITCols(grpMMPlan, rawCols)
	for range JITPromoteHits {
		if _, err := grpMMPlan.ExecuteJITColumnsInto(&grpMMCols, &sc); err != nil {
			t.Fatal(err)
		}
	}
	gotMM, err := grpMMPlan.ExecuteJITColumnsInto(&grpMMCols, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var wCnt [64]uint64
	var wSum, wMin, wMax [64]int64
	for r := range rawCols.Rows {
		if rawCols.Cols[0][r] < 400 {
			g := rawCols.Cols[3][r]
			v := rawCols.Cols[2][r]
			if wCnt[g] == 0 {
				wMin[g], wMax[g] = v, v
			} else {
				if v < wMin[g] {
					wMin[g] = v
				}
				if v > wMax[g] {
					wMax[g] = v
				}
			}
			wSum[g] += v
			wCnt[g]++
		}
	}
	for g := range 64 {
		if gotMM.GroupCounts[g] != wCnt[g] || gotMM.GroupSums[g] != wSum[g] ||
			(wCnt[g] > 0 && (gotMM.GroupMins[g] != wMin[g] || gotMM.GroupMaxs[g] != wMax[g])) {
			t.Fatalf("grpMM[%d] mismatch: got=(cnt=%d,sum=%d,min=%d,max=%d) want=(%d,%d,%d,%d)",
				g, gotMM.GroupCounts[g], gotMM.GroupSums[g], gotMM.GroupMins[g], gotMM.GroupMaxs[g],
				wCnt[g], wSum[g], wMin[g], wMax[g])
		}
	}
	if a := testing.AllocsPerRun(20, func() {
		_, _ = grpMMPlan.ExecuteJITColumnsInto(&grpMMCols, &sc)
	}); a != 0 {
		t.Fatalf("ExecuteJITColumnsInto grpMMSQL allocs=%v want 0", a)
	}

	//    (e) NEON-eligible SQL query (CSE reuses ColRef so nodes <= 5)
	neonSQL := `SELECT SUM(a + b) FROM events WHERE a + b > 50`
	neonStmt, err := sqlast.Parse(neonSQL)
	if err != nil {
		t.Fatalf("Parse neonSQL: %v", err)
	}
	neonPlan, err := CompileVecPipeline(neonStmt, schema, VecPipelineOptions{JITExec: exec}, &rwSc)
	if err != nil {
		t.Fatalf("CompileVecPipeline neonSQL: %v", err)
	}
	if neonPlan.JITProg == nil || !exprjit.EligibleForARM64NEON(mustVerifyIR(t, neonPlan.JITProg)) {
		t.Fatalf("expected neonSQL to be NEON-eligible, reason=%q prog=%+v", neonPlan.JITReason, neonPlan.JITProg)
	}
	neonCols := remapJITCols(neonPlan, rawCols)
	for range JITPromoteHits {
		if _, err := neonPlan.ExecuteJITColumnsInto(&neonCols, &sc); err != nil {
			t.Fatal(err)
		}
	}
	gotNeon, err := neonPlan.ExecuteJITColumnsInto(&neonCols, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var wantNeon int64
	for r := range rawCols.Rows {
		v := rawCols.Cols[0][r] + rawCols.Cols[1][r]
		if v > 50 {
			wantNeon += v
		}
	}
	if gotNeon.Eval.Sum != wantNeon {
		t.Fatalf("neonSQL mismatch: got=%d want=%d", gotNeon.Eval.Sum, wantNeon)
	}
	if a := testing.AllocsPerRun(20, func() {
		_, _ = neonPlan.ExecuteJITColumnsInto(&neonCols, &sc)
	}); a != 0 {
		t.Fatalf("ExecuteJITColumnsInto neonSQL allocs=%v want 0", a)
	}
}

func mustVerifyIR(t *testing.T, p *exprjit.Program) *exprjit.VerifiedProgram {
	t.Helper()
	vp, err := exprjit.VerifyIR(p)
	if err != nil {
		t.Fatalf("VerifyIR: %v", err)
	}
	return vp
}

func BenchmarkVecPipelineJIT100k(b *testing.B) {
	const rows = 100_000
	schema := testVecJITSchema()
	rawCols, batches := buildVecJITFixture(rows, false)
	exec := NewTieredExprExecutor(exprjit.DefaultCodeCacheBytes)
	defer func() { _ = exec.Close() }()
	var rwSc ComplexRewriteScratch
	var sc VecPipelineScratch

	const aggSQL = `SELECT COUNT(*), SUM(val * 3 + 7) FROM events WHERE a > 10 AND b < 500`
	aggStmt, _ := sqlast.Parse(aggSQL)
	aggVM, _ := CompileVecPipeline(aggStmt, schema, VecPipelineOptions{DisableJIT: true}, &rwSc)
	aggJIT, _ := CompileVecPipeline(aggStmt, schema, VecPipelineOptions{JITExec: exec}, &rwSc)
	aggCols := remapJITCols(aggJIT, rawCols)
	for range JITPromoteHits {
		_, _ = aggJIT.ExecuteJITColumnsInto(&aggCols, &sc)
	}

	b.Run("Agg_UniversalVecVM", func(b *testing.B) {
		for range b.N {
			_, _ = aggVM.ExecuteBatchesInto(batches, &sc)
		}
	})
	b.Run("Agg_Tier2JIT_Batches", func(b *testing.B) {
		for range b.N {
			_, _ = aggJIT.ExecuteBatchesInto(batches, &sc)
		}
	})
	b.Run("Agg_Tier2JIT_Columns", func(b *testing.B) {
		for range b.N {
			_, _ = aggJIT.ExecuteJITColumnsInto(&aggCols, &sc)
		}
	})
	b.Run("Agg_HandCompiledGo", func(b *testing.B) {
		ca, cb, cv := rawCols.Cols[0], rawCols.Cols[1], rawCols.Cols[2]
		for range b.N {
			var sum int64
			var cnt uint64
			for r := range rows {
				if ca[r] > 10 && cb[r] < 500 {
					sum += cv[r]*3 + 7
					cnt++
				}
			}
			_ = sum + int64(cnt)
		}
	})

	const grpSQL = `SELECT grp, SUM(val) FROM events WHERE a BETWEEN 10 AND 400 AND b <> 0 GROUP BY grp`
	grpStmt, _ := sqlast.Parse(grpSQL)
	grpVM, _ := CompileVecPipeline(grpStmt, schema, VecPipelineOptions{GroupDomainHint: 64, DisableJIT: true}, &rwSc)
	grpJIT, _ := CompileVecPipeline(grpStmt, schema, VecPipelineOptions{GroupDomainHint: 64, JITExec: exec}, &rwSc)
	grpCols := remapJITCols(grpJIT, rawCols)
	for range JITPromoteHits {
		_, _ = grpJIT.ExecuteJITColumnsInto(&grpCols, &sc)
	}

	b.Run("GroupBy_UniversalVecVM", func(b *testing.B) {
		for range b.N {
			_, _ = grpVM.ExecuteBatchesInto(batches, &sc)
		}
	})
	b.Run("GroupBy_Tier2JIT_Columns", func(b *testing.B) {
		for range b.N {
			_, _ = grpJIT.ExecuteJITColumnsInto(&grpCols, &sc)
		}
	})
	b.Run("GroupBy_HandCompiledGo", func(b *testing.B) {
		ca, cb, cv, cg := rawCols.Cols[0], rawCols.Cols[1], rawCols.Cols[2], rawCols.Cols[3]
		var gs [64]int64
		var gc [64]uint64
		for range b.N {
			clear(gs[:])
			clear(gc[:])
			for r := range rows {
				if ca[r] >= 10 && ca[r] <= 400 && cb[r] != 0 {
					g := uint64(cg[r])
					if g < 64 {
						gs[g] += cv[r]
						gc[g]++
					}
				}
			}
		}
	})

	const scanSQL = `SELECT val FROM events WHERE (a > 10 AND b < 500) OR CASE WHEN grp >= 50 THEN 1 ELSE 0 END = 1`
	scanStmt, _ := sqlast.Parse(scanSQL)
	scanVM, _ := CompileVecPipeline(scanStmt, schema, VecPipelineOptions{DisableJIT: true}, &rwSc)
	scanJIT, _ := CompileVecPipeline(scanStmt, schema, VecPipelineOptions{JITExec: exec}, &rwSc)
	scanCols := remapJITCols(scanJIT, rawCols)
	for range JITPromoteHits {
		_, _ = scanJIT.ExecuteJITColumnsInto(&scanCols, &sc)
	}

	b.Run("Scan_UniversalVecVM", func(b *testing.B) {
		for range b.N {
			_, _ = scanVM.ExecuteBatchesInto(batches, &sc)
		}
	})
	b.Run("Scan_Tier2JIT_Columns", func(b *testing.B) {
		for range b.N {
			_, _ = scanJIT.ExecuteJITColumnsInto(&scanCols, &sc)
		}
	})
	b.Run("Scan_HandCompiledGo", func(b *testing.B) {
		ca, cb, cg := rawCols.Cols[0], rawCols.Cols[1], rawCols.Cols[3]
		out := make([]uint32, rows)
		b.ResetTimer()
		for range b.N {
			cnt := 0
			for r := range rows {
				if (ca[r] > 10 && cb[r] < 500) || cg[r] >= 50 {
					out[cnt] = uint32(r)
					cnt++
				}
			}
		}
	})

	// NEON-eligible SQL: SUM(a + b) WHERE a + b > 50
	neonStmt, _ := sqlast.Parse(`SELECT SUM(a + b) FROM events WHERE a + b > 50`)
	neonJIT, _ := CompileVecPipeline(neonStmt, schema, VecPipelineOptions{JITExec: exec}, &rwSc)
	neonCols := remapJITCols(neonJIT, rawCols)
	for range JITPromoteHits {
		_, _ = neonJIT.ExecuteJITColumnsInto(&neonCols, &sc)
	}
	b.Run("NEON_Tier2JIT_Columns", func(b *testing.B) {
		for range b.N {
			_, _ = neonJIT.ExecuteJITColumnsInto(&neonCols, &sc)
		}
	})
	b.Run("NEON_HandCompiledGo", func(b *testing.B) {
		ca, cb := rawCols.Cols[0], rawCols.Cols[1]
		for range b.N {
			var sum int64
			for r := range rows {
				v := ca[r] + cb[r]
				if v > 50 {
					sum += v
				}
			}
			_ = sum
		}
	})

	// Magic-div + LEAST/GREATEST SQL
	mathStmt, _ := sqlast.Parse(`SELECT SUM(GREATEST(0, LEAST(50, val / 3 + val % 7))) FROM events WHERE a < 500`)
	mathJIT, _ := CompileVecPipeline(mathStmt, schema, VecPipelineOptions{JITExec: exec}, &rwSc)
	mathCols := remapJITCols(mathJIT, rawCols)
	for range JITPromoteHits {
		_, _ = mathJIT.ExecuteJITColumnsInto(&mathCols, &sc)
	}
	b.Run("MagicDivClamp_Tier2JIT_Columns", func(b *testing.B) {
		for range b.N {
			_, _ = mathJIT.ExecuteJITColumnsInto(&mathCols, &sc)
		}
	})

	// Fused SinkGroupMinMaxSumCount SQL
	grpMMStmt, _ := sqlast.Parse(`SELECT grp, COUNT(*), SUM(val), MIN(val), MAX(val) FROM events WHERE a < 400 GROUP BY grp`)
	grpMMJIT, _ := CompileVecPipeline(grpMMStmt, schema, VecPipelineOptions{GroupDomainHint: 64, JITExec: exec}, &rwSc)
	grpMMCols := remapJITCols(grpMMJIT, rawCols)
	for range JITPromoteHits {
		_, _ = grpMMJIT.ExecuteJITColumnsInto(&grpMMCols, &sc)
	}
	b.Run("GroupMultiAgg_Tier2JIT_Columns", func(b *testing.B) {
		for range b.N {
			_, _ = grpMMJIT.ExecuteJITColumnsInto(&grpMMCols, &sc)
		}
	})
}
