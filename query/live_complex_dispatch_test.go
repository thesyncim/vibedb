package query

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

func mustParseSelectForLiveComplex(t *testing.T, text string) *sqlast.SelectStmt {
	t.Helper()
	stmt, err := sqlast.Parse(text)
	if err != nil {
		t.Fatalf("sql.Parse(%q): %v", text, err)
	}
	return stmt
}

func TestDetectLiveSemiJoinGreatestTopK(t *testing.T) {
	info := DefaultLiveSemiJoinSchemaInfo()

	// Positive p2 query with 3-valued IS NOT true filters, EXISTS membership, GREATEST DESC NULLS LAST, LIMIT/OFFSET.
	q := `SELECT e.entity_id, e.kind, e.last_event_at
		FROM entities e
		WHERE e.tenant_id = ?
		  AND e.kind = ?
		  AND e.disabled IS NOT true
		  AND e.hidden IS NOT true
		  AND e.deleted IS NOT true
		  AND EXISTS (
		      SELECT 1 FROM memberships m
		      WHERE m.tenant_id = ? AND m.account_id = ? AND m.entity_id = e.entity_id
		  )
		ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
		LIMIT 30 OFFSET 5`
	stmt := mustParseSelectForLiveComplex(t, q)
	spec, ok := DetectLiveSemiJoinGreatestTopK(stmt, info)
	if !ok {
		t.Fatalf("expected DetectLiveSemiJoinGreatestTopK to match p2 query")
	}
	if !spec.TenantIsParam || spec.TenantParamOrdinal != 0 ||
		!spec.HasKind || !spec.KindIsParam || spec.KindParamOrdinal != 1 ||
		!spec.MemberTenantParam || spec.MemberTenantOrd != 2 ||
		!spec.AccountIsParam || spec.AccountParamOrd != 3 ||
		!spec.RequireNotDisabled || !spec.RequireNotHidden || !spec.RequireNotDeleted ||
		spec.Limit != 30 || spec.Offset != 5 {
		t.Fatalf("unexpected spec: %+v", spec)
	}

	// Negative fail-closed cases.
	negatives := []struct {
		name string
		sql  string
	}{
		{
			name: "missing_tenant_scope",
			sql: `SELECT e.entity_id FROM entities e
				WHERE EXISTS (SELECT 1 FROM memberships m WHERE m.tenant_id = ? AND m.account_id = ? AND m.entity_id = e.entity_id)
				ORDER BY GREATEST(e.last_event_at, e.created_at) DESC LIMIT 10`,
		},
		{
			name: "mismatched_member_tenant_literal",
			sql: `SELECT e.entity_id FROM entities e
				WHERE e.tenant_id = 1
				  AND EXISTS (SELECT 1 FROM memberships m WHERE m.tenant_id = 2 AND m.account_id = ? AND m.entity_id = e.entity_id)
				ORDER BY GREATEST(e.last_event_at, e.created_at) DESC LIMIT 10`,
		},
		{
			name: "not_exists_rejected",
			sql: `SELECT e.entity_id FROM entities e
				WHERE e.tenant_id = ?
				  AND NOT EXISTS (SELECT 1 FROM memberships m WHERE m.tenant_id = ? AND m.account_id = ? AND m.entity_id = e.entity_id)
				ORDER BY GREATEST(e.last_event_at, e.created_at) DESC LIMIT 10`,
		},
		{
			name: "wrong_order_direction_asc",
			sql: `SELECT e.entity_id FROM entities e
				WHERE e.tenant_id = ?
				  AND EXISTS (SELECT 1 FROM memberships m WHERE m.tenant_id = ? AND m.account_id = ? AND m.entity_id = e.entity_id)
				ORDER BY GREATEST(e.last_event_at, e.created_at) ASC LIMIT 10`,
		},
		{
			name: "nulls_first_rejected",
			sql: `SELECT e.entity_id FROM entities e
				WHERE e.tenant_id = ?
				  AND EXISTS (SELECT 1 FROM memberships m WHERE m.tenant_id = ? AND m.account_id = ? AND m.entity_id = e.entity_id)
				ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS FIRST LIMIT 10`,
		},
		{
			name: "ne_true_not_accepted_for_is_not_true",
			sql: `SELECT e.entity_id FROM entities e
				WHERE e.tenant_id = ? AND e.disabled <> true
				  AND EXISTS (SELECT 1 FROM memberships m WHERE m.tenant_id = ? AND m.account_id = ? AND m.entity_id = e.entity_id)
				ORDER BY GREATEST(e.last_event_at, e.created_at) DESC LIMIT 10`,
		},
	}
	for _, tc := range negatives {
		s := mustParseSelectForLiveComplex(t, tc.sql)
		if _, ok := DetectLiveSemiJoinGreatestTopK(s, info); ok {
			t.Fatalf("negative case %s unexpectedly matched", tc.name)
		}
	}
}

func TestDetectLiveLateralPKTopOneInnerAndLeft(t *testing.T) {
	info := LateralPKTableInfo{
		TableName:     "entities",
		TenantCol:     "tenant_id",
		PKCol:         "entity_id",
		SoftDeleteCol: "deleted_at",
		HasUniquePK:   true,
		PKNullFree:    true,
	}

	innerSQL := `WITH filtered AS MATERIALIZED (
			SELECT m.entity_id, ROW_NUMBER() OVER (ORDER BY m.entity_id DESC) AS _row_order
			FROM memberships m
			LIMIT 30
		)
		SELECT f.entity_id, e.kind
		FROM filtered f
		JOIN LATERAL (
			SELECT x.entity_id, x.kind
			FROM entities x
			WHERE x.tenant_id = ? AND x.entity_id = f.entity_id AND x.deleted_at IS NULL
			LIMIT 1
		) AS e ON true
		ORDER BY f._row_order ASC`
	innerStmt := mustParseSelectForLiveComplex(t, innerSQL)
	innerSpec, ok := DetectLiveLateralPKTopOne(innerStmt, info)
	if !ok || innerSpec.IsLeft || !innerSpec.Plan.ElideRowNumber || !innerSpec.Plan.ElideOrderBy || !innerSpec.Plan.FilterSoftDelete {
		t.Fatalf("unexpected inner lateral spec: ok=%v spec=%+v", ok, innerSpec)
	}

	leftSQL := `WITH filtered AS MATERIALIZED (
			SELECT m.entity_id, ROW_NUMBER() OVER (ORDER BY m.entity_id DESC) AS _row_order
			FROM memberships m
			LIMIT 30
		)
		SELECT f.entity_id, e.kind
		FROM filtered f
		LEFT JOIN LATERAL (
			SELECT x.entity_id, x.kind
			FROM entities x
			WHERE x.tenant_id = ? AND x.entity_id = f.entity_id AND x.deleted_at IS NULL
			ORDER BY x.entity_id DESC
			LIMIT 1
		) AS e ON true
		ORDER BY f._row_order ASC`
	leftStmt := mustParseSelectForLiveComplex(t, leftSQL)
	leftSpec, ok := DetectLiveLateralPKTopOne(leftStmt, info)
	if !ok || !leftSpec.IsLeft || !leftSpec.Plan.ElideRowNumber || !leftSpec.Plan.ElideOrderBy || !leftSpec.Plan.FilterSoftDelete {
		t.Fatalf("unexpected left lateral spec: ok=%v spec=%+v", ok, leftSpec)
	}

	// Verify LEFT JOIN LATERAL fails closed on LIMIT 2.
	badLeft := strings.Replace(leftSQL, "LIMIT 1", "LIMIT 2", 1)
	if _, ok := DetectLiveLateralPKTopOne(mustParseSelectForLiveComplex(t, badLeft), info); ok {
		t.Fatal("expected LIMIT 2 LEFT JOIN LATERAL to fail closed")
	}
}

func naiveLeftLateralReference(
	rows []LateralPKEntityRow,
	tenantID uint64,
	outer []LateralPKOuterRow,
	filterSoftDelete bool,
	outerLimit int,
) []LateralPKLeftOutputRow {
	n := len(outer)
	if outerLimit > 0 && outerLimit < n {
		n = outerLimit
	}
	out := make([]LateralPKLeftOutputRow, 0, n)
	for i := range n {
		orow := outer[i]
		matched := false
		var entIdx uint32
		var eid, score int64
		if !orow.IsNull {
			for j, er := range rows {
				if er.TenantID == tenantID && er.ID == orow.EntityID && (!filterSoftDelete || !er.HasDelete) {
					matched = true
					entIdx = uint32(j)
					eid = er.ID
					score = er.Score
					break
				}
			}
		}
		out = append(out, LateralPKLeftOutputRow{
			OuterIdx:  uint32(i),
			EntityIdx: entIdx,
			Matched:   matched,
			OuterTag:  orow.OuterTag,
			EntityID:  eid,
			Score:     score,
		})
	}
	return out
}

func TestLiveComplexParityAndExplainAndSnapshotHook(t *testing.T) {
	// 1. Live snapshot hook parity vs generic SQL executor (p2).
	const entityCount = 512
	const memberCount = 160
	entities, memIdx, cand := makeSyntheticEntitiesAndMemberships(entityCount, memberCount, 202601)

	entDB, err := store.New(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	memDB, err := store.New(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for r := range entityCount {
		var lastExpr, creExpr string
		if entityBitIsSet(entities.LastEventAtValid, uint32(r)) {
			lastExpr = fmt.Sprintf("%d", entities.LastEventAt[r])
		} else {
			lastExpr = "null"
		}
		if entityBitIsSet(entities.CreatedAtValid, uint32(r)) {
			creExpr = fmt.Sprintf("%d", entities.CreatedAt[r])
		} else {
			creExpr = "null"
		}
		doc := fmt.Sprintf(`{"entity_id":%d,"tenant_id":%d,"kind":%d,"disabled":%s,"hidden":%s,"deleted":%s,"last_event_at":%s,"created_at":%s}`,
			entities.EntityID[r],
			entities.TenantID[r],
			entities.Kind[r],
			boolOrNullJSON(entities.DisabledValid, entities.DisabledTrue, uint32(r)),
			boolOrNullJSON(entities.HiddenValid, entities.HiddenTrue, uint32(r)),
			boolOrNullJSON(entities.DeletedValid, entities.DeletedTrue, uint32(r)),
			lastExpr,
			creExpr,
		)
		if _, err := entDB.Put(fmt.Appendf(nil, "e:%d", r), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	for i, r := range cand {
		doc := fmt.Sprintf(`{"tenant_id":1,"account_id":42,"entity_id":%d}`, entities.EntityID[r])
		if _, err := memDB.Put(fmt.Appendf(nil, "m:%d", i), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	entSnap, err := entDB.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	memSnap, err := memDB.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	src := FromNamedSnapshots([]NamedSnapshot{
		{Name: "entities", Snapshot: entSnap},
		{Name: "memberships", Snapshot: memSnap},
	}, "entities")

	sqlP2 := `SELECT e.entity_id, e.kind, GREATEST(e.last_event_at, e.created_at) AS sort_ts
		FROM entities e
		WHERE e.tenant_id = 1
		  AND e.kind = 1
		  AND e.disabled IS NOT true
		  AND e.hidden IS NOT true
		  AND e.deleted IS NOT true
		  AND EXISTS (
		      SELECT 1 FROM memberships m
		      WHERE m.tenant_id = 1 AND m.account_id = 42 AND m.entity_id = e.entity_id
		  )
		ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
		LIMIT 20`

	// Generic SQL baseline.
	stmtBase, err := PrepareStatement(sqlP2)
	if err != nil {
		t.Fatalf("PrepareStatement p2: %v", err)
	}
	defer stmtBase.Release()
	var eBase Exec
	curBase, err := stmtBase.RunInto(&eBase, src, nil)
	if err != nil {
		t.Fatalf("generic p2 RunInto: %v", err)
	}
	var wantIDs []uint64
	for curBase.Next() {
		f, _ := curBase.Cell(0).Float64()
		wantIDs = append(wantIDs, uint64(f))
	}

	// Fast Q2 binding + live execution + EXPLAIN attribution.
	var eFast Exec
	b := &LiveComplexBinding{
		Entities:    entities,
		Memberships: memIdx,
		AccountID:   42,
		SemiJoinQuery: SemiJoinTopKQuery{
			TenantID:           1,
			HasKind:            true,
			Kind:               1,
			RequireNotDisabled: true,
			RequireNotHidden:   true,
			RequireNotDeleted:  true,
			Limit:              20,
		},
	}
	eFast.InstallLiveComplexBinding(b)
	fastRows, err := eFast.ExecuteLiveSemiJoinTopK()
	if err != nil {
		t.Fatalf("ExecuteLiveSemiJoinTopK: %v", err)
	}
	if len(fastRows) != len(wantIDs) {
		t.Fatalf("p2 row count mismatch: fast=%d generic=%d", len(fastRows), len(wantIDs))
	}
	for i := range fastRows {
		if fastRows[i].EntityID != wantIDs[i] {
			t.Fatalf("p2 row %d id mismatch: fast=%d generic=%d", i, fastRows[i].EntityID, wantIDs[i])
		}
	}
	infoP2, ok := eFast.LiveComplexExplain()
	if !ok || infoP2.FastPath != LiveComplexFastPathSemiJoinTopK || infoP2.Engine != ExplainEngineLateMat {
		t.Fatalf("unexpected p2 EXPLAIN info: ok=%v info=%+v", ok, infoP2)
	}
	expP2 := FormatLiveComplexExplain(infoP2)
	if !strings.Contains(expP2, "engine=LateMatSemiJoinTopK fastpath=p2 driving=memberships") {
		t.Fatalf("unexpected p2 EXPLAIN line: %q", expP2)
	}

	// Verify live plan.runSnapshotInto hook intercepts when opted in and returns identical rows.
	eFast.EnableLiveComplexSnapshotHook(true)
	curHook, err := stmtBase.RunInto(&eFast, src, nil)
	if err != nil {
		t.Fatalf("hooked p2 RunInto: %v", err)
	}
	var hookIDs []uint64
	for curHook.Next() {
		f, _ := curHook.Cell(0).Float64()
		hookIDs = append(hookIDs, uint64(f))
	}
	if !slices.Equal(hookIDs, wantIDs) {
		t.Fatalf("hooked p2 ids mismatch: hook=%v generic=%v", hookIDs, wantIDs)
	}

	// 2. Live Q3 INNER + LEFT JOIN LATERAL parity + EXPLAIN attribution.
	rng := rand.New(rand.NewPCG(77, 88))
	entRows := make([]LateralPKEntityRow, 200)
	for i := range entRows {
		entRows[i] = LateralPKEntityRow{
			TenantID:  1,
			ID:        int64(i + 1),
			HasDelete: i%9 == 0,
			Score:     int64(i * 10),
		}
	}
	outer := make([]LateralPKOuterRow, 80)
	for i := range outer {
		switch i % 8 {
		case 0:
			outer[i] = LateralPKOuterRow{IsNull: true, OuterTag: int64(i)}
		case 1:
			outer[i] = LateralPKOuterRow{EntityID: 99999, OuterTag: int64(i)} // missing
		default:
			outer[i] = LateralPKOuterRow{EntityID: int64(1 + rng.IntN(200)), OuterTag: int64(i)}
		}
	}
	latTbl := NewLateralPKTable(entRows)

	leftSQL := `WITH filtered AS MATERIALIZED (
			SELECT m.entity_id, ROW_NUMBER() OVER (ORDER BY m.entity_id DESC) AS _row_order
			FROM memberships m
			LIMIT 50
		)
		SELECT f.entity_id, e.kind
		FROM filtered f
		LEFT JOIN LATERAL (
			SELECT x.entity_id, x.kind
			FROM entities x
			WHERE x.tenant_id = ? AND x.entity_id = f.entity_id AND x.deleted_at IS NULL
			LIMIT 1
		) AS e ON true
		ORDER BY f._row_order ASC`
	leftSpec, ok := DetectLiveLateralPKTopOne(mustParseSelectForLiveComplex(t, leftSQL), LateralPKTableInfo{
		TableName: "entities", TenantCol: "tenant_id", PKCol: "entity_id", SoftDeleteCol: "deleted_at", HasUniquePK: true, PKNullFree: true,
	})
	if !ok || !leftSpec.IsLeft {
		t.Fatal("failed to detect left lateral spec")
	}
	b.LateralTable = latTbl
	b.LateralSpec = leftSpec
	b.LateralTenant = 1
	b.LateralOuter = outer
	b.LateralEnabled = true

	_, gotLeft, ok := eFast.ExecuteLiveLateralPK()
	if !ok {
		t.Fatal("ExecuteLiveLateralPK LEFT returned ok=false")
	}
	wantLeft := naiveLeftLateralReference(entRows, 1, outer, true, 50)
	if !slices.Equal(gotLeft, wantLeft) {
		t.Fatalf("LEFT LATERAL parity mismatch:\n  got =%+v\n  want=%+v", gotLeft[:min(5, len(gotLeft))], wantLeft[:min(5, len(wantLeft))])
	}
	infoP3, ok := eFast.LiveComplexExplain()
	if !ok || infoP3.FastPath != LiveComplexFastPathLateralPKLeft || infoP3.Engine != ExplainEngineDirectPoint {
		t.Fatalf("unexpected p3 EXPLAIN info: ok=%v info=%+v", ok, infoP3)
	}
	expP3 := FormatLiveComplexExplain(infoP3)
	if !strings.Contains(expP3, "engine=LateralPKDecorrelate fastpath=p3_left driving=outer_cte join=left elide_rownum=true elide_orderby=true") {
		t.Fatalf("unexpected p3 EXPLAIN line: %q", expP3)
	}
}

func boolOrNullJSON(valid, val []uint64, row uint32) string {
	if !entityBitIsSet(valid, row) {
		return "null"
	}
	if entityBitIsSet(val, row) {
		return "true"
	}
	return "false"
}

func TestLiveComplexDispatchZeroAllocs(t *testing.T) {
	entities, memIdx, _ := makeSyntheticEntitiesAndMemberships(10_000, 2_000, 999)
	entRows := make([]LateralPKEntityRow, 2_000)
	outer := make([]LateralPKOuterRow, 200)
	for i := range entRows {
		entRows[i] = LateralPKEntityRow{TenantID: 1, ID: int64(i + 1), HasDelete: i%11 == 0, Score: int64(i)}
	}
	for i := range outer {
		outer[i] = LateralPKOuterRow{EntityID: int64((i*7)%2000 + 1), OuterTag: int64(i)}
	}
	var e Exec
	e.InstallLiveComplexBinding(&LiveComplexBinding{
		Entities:    entities,
		Memberships: memIdx,
		AccountID:   42,
		SemiJoinQuery: SemiJoinTopKQuery{
			TenantID:           1,
			HasKind:            true,
			Kind:               1,
			RequireNotDisabled: true,
			RequireNotHidden:   true,
			RequireNotDeleted:  true,
			Limit:              30,
		},
		LateralTable:   NewLateralPKTable(entRows),
		LateralSpec:    LiveLateralPKSpec{IsLeft: true, Plan: LateralPKDecorrelationPlan{FilterSoftDelete: true, OuterCTELimit: 100, ElideRowNumber: true, ElideOrderBy: true}},
		LateralTenant:  1,
		LateralOuter:   outer,
		LateralEnabled: true,
	})
	// Warm all paths.
	_, _ = e.ExecuteLiveSemiJoinTopK()
	_, _, _ = e.ExecuteLiveLateralPK()
	var expBuf [256]byte
	info, _ := e.LiveComplexExplain()

	allocsP2 := alloctest.PerRun(200, func() {
		_, _ = e.ExecuteLiveSemiJoinTopK()
	})
	if allocsP2 != 0 {
		t.Fatalf("expected 0 allocs/run warm on ExecuteLiveSemiJoinTopK, got %.2f", allocsP2)
	}
	allocsP3 := alloctest.PerRun(200, func() {
		_, _, _ = e.ExecuteLiveLateralPK()
	})
	if allocsP3 != 0 {
		t.Fatalf("expected 0 allocs/run warm on ExecuteLiveLateralPK, got %.2f", allocsP3)
	}
	allocsExp := alloctest.PerRun(200, func() {
		_ = AppendLiveComplexExplainInto(expBuf[:0], info)
	})
	if allocsExp != 0 {
		t.Fatalf("expected 0 allocs/run warm on AppendLiveComplexExplainInto, got %.2f", allocsExp)
	}
}

func BenchmarkLiveComplexSQLDispatch(b *testing.B) {
	const entityCount = 20_000
	const memberCount = 5_000
	entities, memIdx, cand := makeSyntheticEntitiesAndMemberships(entityCount, memberCount, 4242)

	entDB, err := store.New(store.Options{})
	if err != nil {
		b.Fatal(err)
	}
	memDB, err := store.New(store.Options{})
	if err != nil {
		b.Fatal(err)
	}
	for r := range entityCount {
		doc := fmt.Sprintf(`{"entity_id":%d,"tenant_id":%d,"kind":%d,"disabled":%s,"hidden":%s,"deleted":%s,"last_event_at":%d,"created_at":%d}`,
			entities.EntityID[r], entities.TenantID[r], entities.Kind[r],
			boolOrNullJSON(entities.DisabledValid, entities.DisabledTrue, uint32(r)),
			boolOrNullJSON(entities.HiddenValid, entities.HiddenTrue, uint32(r)),
			boolOrNullJSON(entities.DeletedValid, entities.DeletedTrue, uint32(r)),
			entities.LastEventAt[r], entities.CreatedAt[r],
		)
		if _, err := entDB.Put(fmt.Appendf(nil, "e:%d", r), []byte(doc)); err != nil {
			b.Fatal(err)
		}
	}
	for i, r := range cand {
		doc := fmt.Sprintf(`{"tenant_id":1,"account_id":42,"entity_id":%d}`, entities.EntityID[r])
		if _, err := memDB.Put(fmt.Appendf(nil, "m:%d", i), []byte(doc)); err != nil {
			b.Fatal(err)
		}
	}
	entSnap, err := entDB.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	memSnap, err := memDB.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	src := FromNamedSnapshots([]NamedSnapshot{
		{Name: "entities", Snapshot: entSnap},
		{Name: "memberships", Snapshot: memSnap},
	}, "entities")
	sqlP2 := `SELECT e.entity_id, e.kind, GREATEST(e.last_event_at, e.created_at) AS sort_ts
		FROM entities e
		WHERE e.tenant_id = 1
		  AND e.kind = 1
		  AND e.disabled IS NOT true
		  AND e.hidden IS NOT true
		  AND e.deleted IS NOT true
		  AND EXISTS (
		      SELECT 1 FROM memberships m
		      WHERE m.tenant_id = 1 AND m.account_id = 42 AND m.entity_id = e.entity_id
		  )
		ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
		LIMIT 30`
	stmt, err := PrepareStatement(sqlP2)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Release()

	bind := &LiveComplexBinding{
		Entities:    entities,
		Memberships: memIdx,
		AccountID:   42,
		SemiJoinQuery: SemiJoinTopKQuery{
			TenantID:           1,
			HasKind:            true,
			Kind:               1,
			RequireNotDisabled: true,
			RequireNotHidden:   true,
			RequireNotDeleted:  true,
			Limit:              30,
		},
	}

	b.Run("p2_generic_sql_executor", func(b *testing.B) {
		var e Exec
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			cur, err := stmt.RunInto(&e, src, nil)
			if err != nil {
				b.Fatal(err)
			}
			for cur.Next() {
			}
		}
	})

	b.Run("p2_live_hook_q2", func(b *testing.B) {
		var e Exec
		e.InstallLiveComplexBinding(bind)
		e.EnableLiveComplexSnapshotHook(true)
		cur, err := stmt.RunInto(&e, src, nil)
		if err != nil {
			b.Fatal(err)
		}
		for cur.Next() {
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			cur, err := stmt.RunInto(&e, src, nil)
			if err != nil {
				b.Fatal(err)
			}
			for cur.Next() {
			}
		}
	})

	b.Run("p2_direct_q2_kernel", func(b *testing.B) {
		var e Exec
		e.InstallLiveComplexBinding(bind)
		_, _ = e.ExecuteLiveSemiJoinTopK()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _ = e.ExecuteLiveSemiJoinTopK()
		}
	})

	// p3 LEFT JOIN LATERAL benchmark: naive nested loop vs fused Q3 lookup.
	entRows := make([]LateralPKEntityRow, entityCount)
	outer := make([]LateralPKOuterRow, 200)
	for i := range entRows {
		entRows[i] = LateralPKEntityRow{TenantID: 1, ID: int64(i + 1), HasDelete: i%9 == 0, Score: int64(i)}
	}
	for i := range outer {
		outer[i] = LateralPKOuterRow{EntityID: int64((i*97)%entityCount + 1), OuterTag: int64(i)}
	}
	bind.LateralTable = NewLateralPKTable(entRows)
	bind.LateralSpec = LiveLateralPKSpec{IsLeft: true, Plan: LateralPKDecorrelationPlan{FilterSoftDelete: true, OuterCTELimit: 200, ElideRowNumber: true, ElideOrderBy: true}}
	bind.LateralTenant = 1
	bind.LateralOuter = outer
	bind.LateralEnabled = true

	b.Run("p3_left_naive_nested_loop", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_ = naiveLeftLateralReference(entRows, 1, outer, true, 200)
		}
	})

	b.Run("p3_left_live_q3_kernel", func(b *testing.B) {
		var e Exec
		e.InstallLiveComplexBinding(bind)
		_, _, _ = e.ExecuteLiveLateralPK()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _, _ = e.ExecuteLiveLateralPK()
		}
	})
}
