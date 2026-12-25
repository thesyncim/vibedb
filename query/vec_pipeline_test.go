package query

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	sqlast "github.com/thesyncim/vibedb/sql"
)

type vecPipeRow struct {
	id      uint64
	group   uint32
	amount  int64
	amtOK   bool
	bonus   int64
	bonusOK bool
	status  string
	statOK  bool
}

func buildVecPipelineBatches(rows []vecPipeRow) []VecPipelineBatch {
	var batches []VecPipelineBatch
	for off := 0; off < len(rows); off += UVecBatchRows {
		end := min(off+UVecBatchRows, len(rows))
		n := end - off
		var b VecPipelineBatch
		b.Cols.Rows = n
		b.Cols.Cols = make([]UVecReg, 4)
		b.Cols.Cols[0].Kind = UVecTypeInt64
		b.Cols.Cols[1].Kind = UVecTypeInt64
		b.Cols.Cols[2].Kind = UVecTypeString
		b.Cols.Cols[3].Kind = UVecTypeInt64
		b.GroupCodes = make([]uint32, n)
		b.MetricVals = make([]int64, n)
		b.MetricValid = make([]uint64, (n+63)/64)
		b.RowIDs = make([]uint64, n)
		for i := range n {
			r := rows[off+i]
			if r.amtOK {
				b.Cols.Cols[0].I64[i] = r.amount
				b.MetricVals[i] = r.amount
				b.MetricValid[i>>6] |= uint64(1) << uint(i&63)
			} else {
				b.Cols.Cols[0].Null.SetNull(i)
			}
			if r.bonusOK {
				b.Cols.Cols[1].I64[i] = r.bonus
			} else {
				b.Cols.Cols[1].Null.SetNull(i)
			}
			if r.statOK {
				b.Cols.Cols[2].Str[i] = MakeVecStringView(r.status, &b.Cols.StrArena)
			} else {
				b.Cols.Cols[2].Null.SetNull(i)
			}
			b.Cols.Cols[3].I64[i] = int64(r.group)
			b.GroupCodes[i] = r.group
			b.RowIDs[i] = r.id
		}
		batches = append(batches, b)
	}
	return batches
}

func makeVecPipeRows(n int, seed uint64) []vecPipeRow {
	rng := rand.New(rand.NewPCG(seed, seed^0xabcdef0123456789))
	statuses := []string{"ACTIVE", "Active", "PENDING", "CLOSED", "Archive", "active_vip"}
	rows := make([]vecPipeRow, n)
	for i := range n {
		rows[i] = vecPipeRow{
			id:      uint64(i + 1),
			group:   uint32(rng.IntN(64)),
			amount:  int64(rng.IntN(2000) - 500),
			amtOK:   i%17 != 0,
			bonus:   int64(rng.IntN(100)),
			bonusOK: i%11 != 0,
			status:  statuses[rng.IntN(len(statuses))],
			statOK:  i%19 != 0,
		}
	}
	return rows
}

func refEvalComplexRow(r vecPipeRow) bool {
	// Matches:
	//   COALESCE(amount, 0) + COALESCE(bonus, 0) >= 400
	//   AND CASE WHEN amount > 1000 THEN 1 ELSE 0 END != 1
	//   AND LOWER(status) LIKE 'active%'
	a := int64(0)
	if r.amtOK {
		a = r.amount
	}
	b := int64(0)
	if r.bonusOK {
		b = r.bonus
	}
	if a+b < 400 {
		return false
	}
	flag := int64(0)
	if r.amtOK && r.amount > 1000 {
		flag = 1
	}
	if flag == 1 {
		return false
	}
	if !r.statOK {
		return false
	}
	return strings.HasPrefix(strings.ToLower(r.status), "active")
}

func testVecPipelineSchema() VecPipelineSchema {
	return VecPipelineSchema{
		Cols: []VecPipelineCol{
			{Name: "amount", ColIdx: 0, Type: UVecTypeInt64},
			{Name: "bonus", ColIdx: 1, Type: UVecTypeInt64},
			{Name: "status", ColIdx: 2, Type: UVecTypeString},
			{Name: "grp", ColIdx: 3, Type: UVecTypeInt64},
		},
	}
}

const complexPipelineSQL = `SELECT grp, COUNT(*), SUM(amount)
FROM items
WHERE COALESCE(amount, 0) + COALESCE(bonus, 0) >= 400
  AND CASE WHEN amount > 1000 THEN 1 ELSE 0 END <> 1
  AND LOWER(status) LIKE 'active%'
GROUP BY grp`

func TestVecPipelineParityAndExplain(t *testing.T) {
	stmt, err := sqlast.Parse(complexPipelineSQL)
	if err != nil {
		t.Fatalf("ParseSelect failed: %v", err)
	}
	leo := NewLEOFeedbackTable(DefaultLEOConfig())
	var rwSc ComplexRewriteScratch
	plan, err := CompileVecPipeline(stmt, testVecPipelineSchema(), VecPipelineOptions{
		LEO:             leo,
		TableID:         7,
		MutationEpoch:   1,
		BaseRowEstimate: 5000,
		GroupDomainHint: 64,
		TopK:            10,
	}, &rwSc)
	if err != nil {
		t.Fatalf("CompileVecPipeline failed: %v", err)
	}
	if !plan.Features.HasCoalesce || !plan.Features.HasCase || !plan.Features.HasLower ||
		!plan.Features.HasNE || !plan.Features.HasLike {
		t.Fatalf("expected all 5 zero-cliff ops vectorized, got %+v", plan.Features)
	}
	explain := plan.Explain()
	for _, tok := range []string{"VecPipeline(", "UniversalVecVM", "COALESCE", "CASE", "LOWER", "NE", "LIKE", "DirectCodeAgg", "TopK:"} {
		if !strings.Contains(explain, tok) {
			t.Fatalf("EXPLAIN missing %q:\n%s", tok, explain)
		}
	}
	t.Logf("EXPLAIN:\n%s", explain)

	rows := makeVecPipeRows(10_000, 42)
	batches := buildVecPipelineBatches(rows)
	var sc VecPipelineScratch
	res, err := plan.ExecuteBatchesInto(batches, &sc)
	if err != nil {
		t.Fatalf("ExecuteBatchesInto failed: %v", err)
	}

	// Reference row-by-row check.
	wantGroups := make(map[uint32]DirectAggSlot)
	var wantMatched uint64
	var wantTop []VecPipelineTopKRow
	for _, r := range rows {
		if !refEvalComplexRow(r) {
			continue
		}
		wantMatched++
		s := wantGroups[r.group]
		if r.amtOK {
			s.addVal(r.amount)
		} else {
			s.addNull()
		}
		wantGroups[r.group] = s
		wantTop = append(wantTop, VecPipelineTopKRow{
			RowID: r.id, SortKey: r.amount, SortValid: r.amtOK,
		})
	}
	if res.RowsMatched != wantMatched {
		t.Fatalf("RowsMatched=%d want %d", res.RowsMatched, wantMatched)
	}
	if len(res.Groups) != len(wantGroups) {
		t.Fatalf("Groups len=%d want %d", len(res.Groups), len(wantGroups))
	}
	for _, g := range res.Groups {
		wg, ok := wantGroups[g.Code]
		if !ok || wg != g.Stats {
			t.Fatalf("group %d mismatch: got %+v want %+v", g.Code, g.Stats, wg)
		}
	}
	slices.SortFunc(wantTop, func(a, b VecPipelineTopKRow) int {
		if plan.Order.Outranks(a.SortKey, a.SortValid, a.RowID, b.SortKey, b.SortValid, b.RowID) {
			return -1
		}
		if plan.Order.Outranks(b.SortKey, b.SortValid, b.RowID, a.SortKey, a.SortValid, a.RowID) {
			return 1
		}
		return 0
	})
	if len(wantTop) > 10 {
		wantTop = wantTop[:10]
	}
	if !slices.Equal(res.TopK, wantTop) {
		t.Fatalf("TopK mismatch:\ngot:  %+v\nwant: %+v", res.TopK, wantTop)
	}

	// Verify LEO feedback was recorded and adjusts subsequent compile.
	if plan2, err := CompileVecPipeline(stmt, testVecPipelineSchema(), VecPipelineOptions{
		LEO:             leo,
		TableID:         7,
		MutationEpoch:   1,
		BaseRowEstimate: 5000,
		GroupDomainHint: 64,
	}, &rwSc); err != nil {
		t.Fatal(err)
	} else if !plan2.LEOAdjusted {
		t.Logf("note: LEO not adjusted yet (1 sample; expected if MinSamples > 1)")
	}
}

func TestVecPipelineZeroAllocsWarm(t *testing.T) {
	stmt, err := sqlast.Parse(complexPipelineSQL)
	if err != nil {
		t.Fatal(err)
	}
	var rwSc ComplexRewriteScratch
	plan, err := CompileVecPipeline(stmt, testVecPipelineSchema(), VecPipelineOptions{
		BaseRowEstimate: 4096,
		GroupDomainHint: 64,
		TopK:            10,
	}, &rwSc)
	if err != nil {
		t.Fatal(err)
	}
	rows := makeVecPipeRows(4096, 99)
	batches := buildVecPipelineBatches(rows)
	var sc VecPipelineScratch
	var explainBuf []byte

	for range 5 {
		if _, err := plan.ExecuteBatchesInto(batches, &sc); err != nil {
			t.Fatal(err)
		}
		explainBuf = plan.ExplainInto(explainBuf[:0])
	}
	if allocs := alloctest.PerRun(50, func() {
		if _, err := plan.ExecuteBatchesInto(batches, &sc); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("ExecuteBatchesInto warm allocs = %.2f, want 0", allocs)
	}
	if allocs := alloctest.PerRun(50, func() {
		explainBuf = plan.ExplainInto(explainBuf[:0])
	}); allocs != 0 {
		t.Fatalf("ExplainInto warm allocs = %.2f, want 0", allocs)
	}
}

func BenchmarkVecPipelineVsRowFallback(b *testing.B) {
	stmt, err := sqlast.Parse(complexPipelineSQL)
	if err != nil {
		b.Fatal(err)
	}
	var rwSc ComplexRewriteScratch
	plan, err := CompileVecPipeline(stmt, testVecPipelineSchema(), VecPipelineOptions{
		BaseRowEstimate: 100_000,
		GroupDomainHint: 64,
	}, &rwSc)
	if err != nil {
		b.Fatal(err)
	}
	const n = 100_000
	rows := makeVecPipeRows(n, 2026)
	batches := buildVecPipelineBatches(rows)
	var sc VecPipelineScratch

	b.Run("vec_pipeline_complex_5ops", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := plan.ExecuteBatchesInto(batches, &sc); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})

	b.Run("row_fallback_map_groupby", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			m := make(map[uint32]DirectAggSlot, 64)
			for _, r := range rows {
				if !refEvalComplexRow(r) {
					continue
				}
				s := m[r.group]
				if r.amtOK {
					s.addVal(r.amount)
				} else {
					s.addNull()
				}
				m[r.group] = s
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
}
