package query

import (
	"cmp"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestLateralPKDecorrelateZeroUnsafe(t *testing.T) {
	data, err := os.ReadFile("lateral_pk_decorrelate.go")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), `"unsafe"`) {
		t.Fatal("sota_lateral_pk_decorrelate.go must not import unsafe")
	}
}

func defaultEntitiesInfo() LateralPKTableInfo {
	return LateralPKTableInfo{
		TableName:     "entities",
		TenantCol:     "tenant_id",
		PKCol:         "id",
		SoftDeleteCol: "deleted_at",
		HasUniquePK:   true,
		PKNullFree:    true,
	}
}

func TestDetectLateralPKDecorrelationAcceptAndDecline(t *testing.T) {
	info := defaultEntitiesInfo()

	// 1. Canonical CTE + ROW_NUMBER() + LIMIT K + JOIN LATERAL + ORDER BY _row_order.
	cteSQL := `
		WITH filtered AS MATERIALIZED (
			SELECT entity_id, ROW_NUMBER() OVER (ORDER BY entity_id) AS _row_order
			FROM events
			LIMIT 30
		)
		SELECT f.entity_id, e.score
		FROM filtered f
		JOIN LATERAL (
			SELECT id, score
			FROM entities
			WHERE tenant_id = ? AND id = f.entity_id AND deleted_at IS NULL
			LIMIT 1
		) e ON true
		ORDER BY f._row_order`
	stmt, err := sqlast.Parse(cteSQL)
	if err != nil {
		t.Fatalf("Parse cteSQL: %v", err)
	}
	plan, reason := DetectLateralPKDecorrelationReason(stmt, info)
	if reason != LateralPKDeclineNone {
		t.Fatalf("expected accept on canonical CTE SQL, got decline=%d", reason)
	}
	if !plan.FilterSoftDelete || !plan.ElideRowNumber || !plan.ElideOrderBy ||
		!plan.OuterCTEMaterialized || plan.OuterCTELimit != 30 ||
		plan.OuterKeyCol != "entity_id" || plan.RowOrderCol != "_row_order" ||
		!plan.TenantIsParam || plan.TenantParamOrdinal != 0 {
		t.Fatalf("unexpected plan: %+v", plan)
	}

	// 2. Direct form without soft-delete predicate and literal tenant_id.
	directSQL := `
		SELECT f.entity_id, e.score
		FROM filtered f
		JOIN LATERAL (
			SELECT id, score
			FROM entities
			WHERE tenant_id = 'tenant-a' AND id = f.entity_id
			LIMIT 1
		) e ON true`
	stmt2, err := sqlast.Parse(directSQL)
	if err != nil {
		t.Fatalf("Parse directSQL: %v", err)
	}
	plan2, ok := DetectLateralPKDecorrelation(stmt2, info)
	if !ok {
		t.Fatal("expected accept on direct SQL")
	}
	if plan2.FilterSoftDelete || plan2.TenantIsParam || plan2.TenantLiteral != "tenant-a" || plan2.ElideOrderBy {
		t.Fatalf("unexpected direct plan: %+v", plan2)
	}

	// 3. Fail-closed decline matrix.
	declines := []struct {
		name string
		sql  string
		info LateralPKTableInfo
		want LateralPKDeclineReason
	}{
		{
			name: "left_join_lateral",
			sql:  `SELECT f.entity_id, e.score FROM filtered f LEFT JOIN LATERAL (SELECT id, score FROM entities WHERE tenant_id = ? AND id = f.entity_id LIMIT 1) e ON true`,
			info: info,
			want: LateralPKDeclineJoinKind,
		},
		{
			name: "non_true_on_cond",
			sql:  `SELECT f.entity_id, e.score FROM filtered f JOIN LATERAL (SELECT id, score FROM entities WHERE tenant_id = ? AND id = f.entity_id LIMIT 1) e ON e.score > 0`,
			info: info,
			want: LateralPKDeclineJoinCond,
		},
		{
			name: "limit_2_multi_row",
			sql:  `SELECT f.entity_id, e.score FROM filtered f JOIN LATERAL (SELECT id, score FROM entities WHERE tenant_id = ? AND id = f.entity_id LIMIT 2) e ON true`,
			info: info,
			want: LateralPKDeclineLimitNotOne,
		},
		{
			name: "missing_tenant_pk",
			sql:  `SELECT f.entity_id, e.score FROM filtered f JOIN LATERAL (SELECT id, score FROM entities WHERE id = f.entity_id LIMIT 1) e ON true`,
			info: info,
			want: LateralPKDeclineMissingPKPredicate,
		},
		{
			name: "extra_unsupported_predicate",
			sql:  `SELECT f.entity_id, e.score FROM filtered f JOIN LATERAL (SELECT id, score FROM entities WHERE tenant_id = ? AND id = f.entity_id AND score > 5 LIMIT 1) e ON true`,
			info: info,
			want: LateralPKDeclineUnsupportedPredicate,
		},
		{
			name: "non_unique_pk",
			sql:  `SELECT f.entity_id, e.score FROM filtered f JOIN LATERAL (SELECT id, score FROM entities WHERE tenant_id = ? AND id = f.entity_id LIMIT 1) e ON true`,
			info: LateralPKTableInfo{TableName: "entities", TenantCol: "tenant_id", PKCol: "id", HasUniquePK: false},
			want: LateralPKDeclineInvalidInput,
		},
		{
			name: "desc_order_by",
			sql:  `WITH filtered AS MATERIALIZED (SELECT entity_id, ROW_NUMBER() OVER (ORDER BY entity_id) AS _row_order FROM events LIMIT 10) SELECT f.entity_id, e.score FROM filtered f JOIN LATERAL (SELECT id, score FROM entities WHERE tenant_id = ? AND id = f.entity_id LIMIT 1) e ON true ORDER BY f._row_order DESC`,
			info: info,
			want: LateralPKDeclineOrderByMismatch,
		},
	}
	for _, tc := range declines {
		t.Run(tc.name, func(t *testing.T) {
			s, err := sqlast.Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse(%s): %v", tc.name, err)
			}
			_, got := DetectLateralPKDecorrelationReason(s, tc.info)
			if got != tc.want {
				t.Fatalf("%s: got decline=%d, want=%d", tc.name, got, tc.want)
			}
		})
	}

	// Volatile function injected directly into inner SELECT list AST must fail closed.
	t.Run("volatile_function_in_select", func(t *testing.T) {
		s, err := sqlast.Parse(directSQL)
		if err != nil {
			t.Fatal(err)
		}
		s.From[1].Query.Columns[1] = sqlast.ResultColumn{
			Alias:  "r",
			Scalar: &sqlast.ScalarExpr{Kind: sqlast.ScalarFunc, Value: sqlast.Operand{Kind: sqlast.OperandString, Text: "random"}},
		}
		if _, got := DetectLateralPKDecorrelationReason(s, info); got != LateralPKDeclineVolatileExpr {
			t.Fatalf("got decline=%d, want LateralPKDeclineVolatileExpr", got)
		}
	})
}

// Reference unoptimized executor mirroring ROW_NUMBER() materialization,
// nested-loop LATERAL scan, and final ORDER BY _row_order sort.
func executeUnoptimizedLateralPK(
	entities []LateralPKEntityRow,
	tenantID uint64,
	outer []LateralPKOuterRow,
	filterSoftDelete bool,
	outerLimit int,
) []LateralPKOutputRow {
	type matRow struct {
		rowOrder int64
		outer    LateralPKOuterRow
		origIdx  uint32
	}
	n := len(outer)
	if outerLimit > 0 && outerLimit < n {
		n = outerLimit
	}
	mat := make([]matRow, n)
	for i := range n {
		mat[i] = matRow{rowOrder: int64(i + 1), outer: outer[i], origIdx: uint32(i)}
	}
	type joinedRow struct {
		rowOrder int64
		out      LateralPKOutputRow
	}
	var joined []joinedRow
	for _, mr := range mat {
		if mr.outer.IsNull {
			continue
		}
		for ei := range entities {
			er := &entities[ei]
			if er.TenantID == tenantID && er.ID == mr.outer.EntityID {
				if filterSoftDelete && er.HasDelete {
					break
				}
				joined = append(joined, joinedRow{
					rowOrder: mr.rowOrder,
					out: LateralPKOutputRow{
						OuterIdx:  mr.origIdx,
						EntityIdx: uint32(ei),
						OuterTag:  mr.outer.OuterTag,
						EntityID:  mr.outer.EntityID,
						Score:     er.Score,
					},
				})
				break
			}
		}
	}
	slices.SortFunc(joined, func(a, b joinedRow) int {
		return cmp.Compare(a.rowOrder, b.rowOrder)
	})
	out := make([]LateralPKOutputRow, len(joined))
	for i := range joined {
		out[i] = joined[i].out
	}
	return out
}

func makeLateralPKFixture(numEntities int, seed uint64) ([]LateralPKEntityRow, *LateralPKTable) {
	rng := rand.New(rand.NewPCG(seed, seed^0x517cc1b727220a95))
	rows := make([]LateralPKEntityRow, numEntities)
	for i := range numEntities {
		tid := uint64(1)
		if i%5 == 0 {
			tid = 2 // multi-tenant isolation
		}
		rows[i] = LateralPKEntityRow{
			TenantID:  tid,
			ID:        int64(i + 1),
			HasDelete: rng.IntN(10) == 0, // 10% soft-deleted
			DeletedAt: 1700000000 + int64(i),
			Score:     int64(rng.IntN(10000)),
		}
	}
	return rows, NewLateralPKTable(rows)
}

func TestExecuteDecorrelatedLateralPKParityAndZeroAlloc(t *testing.T) {
	raw, tbl := makeLateralPKFixture(2048, 42)
	outer := []LateralPKOuterRow{
		{EntityID: 1, OuterTag: 10},      // exists, tenant 1 or 2
		{EntityID: 2, OuterTag: 20},      // exists, tenant 1
		{IsNull: true, OuterTag: 30},     // NULL key -> dropped
		{EntityID: 999999, OuterTag: 40}, // missing -> dropped
		{EntityID: 2, OuterTag: 50},      // duplicate outer key preserving order
		{EntityID: 6, OuterTag: 60},      // tenant 2 only -> dropped for tenant 1
		{EntityID: 7, OuterTag: 70},      // exists
		{EntityID: 12, OuterTag: 80},     // exists
		{EntityID: 2, OuterTag: 90},      // third dup
		{EntityID: 3, OuterTag: 100},     // exists
	}
	// Inject a guaranteed soft-deleted entity in tenant 1.
	for i := range raw {
		if raw[i].TenantID == 1 {
			raw[i].HasDelete = true
			delID := raw[i].ID
			tbl = NewLateralPKTable(raw)
			outer = append(outer, LateralPKOuterRow{EntityID: delID, OuterTag: 110})
			break
		}
	}

	var sc LateralPKScratch
	for _, softDel := range []bool{false, true} {
		want := executeUnoptimizedLateralPK(raw, 1, outer, softDel, 0)
		got := ExecuteDecorrelatedLateralPK(tbl, 1, outer, softDel, 0, &sc)
		if !slices.Equal(got, want) {
			t.Fatalf("softDel=%v mismatch:\ngot =%v\nwant=%v", softDel, got, want)
		}
	}

	// Empty outer input.
	if got := ExecuteDecorrelatedLateralPK(tbl, 1, nil, true, 0, &sc); len(got) != 0 {
		t.Fatalf("expected empty result for nil outer, got %v", got)
	}

	// Zero-alloc warm gate.
	sc.Out = make([]LateralPKOutputRow, 0, len(outer))
	_ = ExecuteDecorrelatedLateralPK(tbl, 1, outer, true, 0, &sc)
	if allocs := alloctest.PerRun(200, func() {
		_ = ExecuteDecorrelatedLateralPK(tbl, 1, outer, true, 0, &sc)
	}); allocs != 0 {
		t.Fatalf("ExecuteDecorrelatedLateralPK warm allocs=%.2f, want 0.00", allocs)
	}
}

var lateralPKBenchSink int64

func BenchmarkLateralPKDecorrelate100k(b *testing.B) {
	const numEntities = 100_000
	raw, tbl := makeLateralPKFixture(numEntities, 20261223)
	rng := rand.New(rand.NewPCG(7, 13))

	for _, k := range []int{30, 200, 1000} {
		outer := make([]LateralPKOuterRow, k)
		for i := range k {
			outer[i] = LateralPKOuterRow{
				EntityID: int64(1 + rng.IntN(numEntities)),
				OuterTag: int64(i),
			}
		}
		var sc LateralPKScratch
		sc.Out = make([]LateralPKOutputRow, 0, k)

		name := "K" + string(rune('0'))
		switch k {
		case 30:
			name = "K30"
		case 200:
			name = "K200"
		case 1000:
			name = "K1000"
		}

		b.Run(name+"/UnoptimizedNestedLoopSort", func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				out := executeUnoptimizedLateralPK(raw, 1, outer, true, k)
				lateralPKBenchSink = int64(len(out))
			}
		})
		b.Run(name+"/DecorrelatedSWAR_ZeroAlloc", func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				out := ExecuteDecorrelatedLateralPK(tbl, 1, outer, true, k, &sc)
				lateralPKBenchSink = int64(len(out))
			}
		})
	}
}
