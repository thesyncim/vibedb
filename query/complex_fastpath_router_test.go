package query

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/store"
)

func buildComplexRouterP2Fixture(t testing.TB, entityCount, memberCount int) (*EntityColumns, *MembershipIndex, Source, *Statement, []uint64) {
	t.Helper()
	entities, memIdx, cand := makeSyntheticEntitiesAndMemberships(entityCount, memberCount, 202607)

	entDB, err := store.New(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	memDB, err := store.New(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for r := range entityCount {
		last := "null"
		if entityBitIsSet(entities.LastEventAtValid, uint32(r)) {
			last = fmt.Sprintf("%d", entities.LastEventAt[r])
		}
		cre := "null"
		if entityBitIsSet(entities.CreatedAtValid, uint32(r)) {
			cre = fmt.Sprintf("%d", entities.CreatedAt[r])
		}
		dis := "null"
		if entityBitIsSet(entities.DisabledValid, uint32(r)) {
			if entityBitIsSet(entities.DisabledTrue, uint32(r)) {
				dis = "true"
			} else {
				dis = "false"
			}
		}
		hid := "null"
		if entityBitIsSet(entities.HiddenValid, uint32(r)) {
			if entityBitIsSet(entities.HiddenTrue, uint32(r)) {
				hid = "true"
			} else {
				hid = "false"
			}
		}
		del := "null"
		if entityBitIsSet(entities.DeletedValid, uint32(r)) {
			if entityBitIsSet(entities.DeletedTrue, uint32(r)) {
				del = "true"
			} else {
				del = "false"
			}
		}
		doc := fmt.Sprintf(`{"entity_id":%d,"tenant_id":%d,"kind":%d,"disabled":%s,"hidden":%s,"deleted":%s,"last_event_at":%s,"created_at":%s}`,
			entities.EntityID[r], entities.TenantID[r], entities.Kind[r], dis, hid, del, last, cre)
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

	sqlText := `SELECT e.entity_id, e.kind, GREATEST(e.last_event_at, e.created_at) AS sort_ts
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
	stmt, err := PrepareStatement(sqlText)
	if err != nil {
		t.Fatalf("PrepareStatement: %v", err)
	}

	var eBase Exec
	cur, err := stmt.RunInto(&eBase, src, nil)
	if err != nil {
		t.Fatalf("generic RunInto: %v", err)
	}
	var wantIDs []uint64
	for cur.Next() {
		f, _ := cur.Cell(0).Float64()
		wantIDs = append(wantIDs, uint64(f))
	}
	return entities, memIdx, src, stmt, wantIDs
}

func TestComplexFastPathRouterParityExplainAndFallback(t *testing.T) {
	entities, memIdx, src, stmt, wantIDs := buildComplexRouterP2Fixture(t, 1024, 300)
	defer stmt.Release()

	// 1. Live Statement.RunInto p2 fast path matches generic SQL executor identically.
	binding := &ComplexFastPathBinding{
		Kind:        ComplexFastPathSemiJoinTopK,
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
	router := binding.NewRouter()
	stmt.InstallComplexFastPath(router)

	var eFast Exec
	cur, err := stmt.RunInto(&eFast, src, nil)
	if err != nil {
		t.Fatalf("routed p2 RunInto: %v", err)
	}
	var gotIDs []uint64
	for cur.Next() {
		f, _ := cur.Cell(0).Float64()
		gotIDs = append(gotIDs, uint64(f))
	}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("p2 parity mismatch:\n  got =%v\n  want=%v", gotIDs, wantIDs)
	}
	exp, ok := stmt.ComplexFastPathExplain()
	if !ok || exp.Kind != ComplexFastPathSemiJoinTopK || exp.Engine != ExplainEngineLateMat {
		t.Fatalf("unexpected p2 explain: ok=%v exp=%+v", ok, exp)
	}
	if !strings.Contains(exp.String(), "engine=LateMat fastpath=semijoin_greatest_topk driving=memberships") {
		t.Fatalf("unexpected p2 explain string: %q", exp.String())
	}

	// 2. Fail-closed fallback when binding is cleared.
	router.SetBinding(nil)
	curFB, err := stmt.RunInto(&eFast, src, nil)
	if err != nil {
		t.Fatalf("fallback RunInto: %v", err)
	}
	var fbIDs []uint64
	for curFB.Next() {
		f, _ := curFB.Cell(0).Float64()
		fbIDs = append(fbIDs, uint64(f))
	}
	if !slices.Equal(fbIDs, wantIDs) {
		t.Fatalf("fallback parity mismatch: got=%v want=%v", fbIDs, wantIDs)
	}
	expFB, ok := stmt.ComplexFastPathExplain()
	if !ok || expFB.Kind != ComplexFastPathNone || expFB.FallbackReason != "no_binding" {
		t.Fatalf("unexpected fallback explain: ok=%v exp=%+v", ok, expFB)
	}

	// 3. Q3 INNER + LEFT JOIN LATERAL PK routing and EXPLAIN.
	rng := rand.New(rand.NewPCG(11, 22))
	entRows := make([]LateralPKEntityRow, 200)
	for i := range entRows {
		entRows[i] = LateralPKEntityRow{TenantID: 1, ID: int64(i + 1), HasDelete: i%9 == 0, Score: int64(i * 10)}
	}
	outer := make([]LateralPKOuterRow, 40)
	for i := range outer {
		if i%5 == 0 {
			outer[i] = LateralPKOuterRow{IsNull: true, OuterTag: int64(i)}
		} else {
			outer[i] = LateralPKOuterRow{EntityID: int64(1 + rng.IntN(220)), OuterTag: int64(i)}
		}
	}
	latTbl := NewLateralPKTable(entRows)
	router.SetBinding(&ComplexFastPathBinding{
		Kind:          ComplexFastPathLateralPKLeft,
		LateralTable:  latTbl,
		LateralLeft:   true,
		LateralTenant: 1,
		LateralOuter:  outer,
		LateralPlan:   LateralPKDecorrelationPlan{FilterSoftDelete: true, OuterCTELimit: 40, ElideRowNumber: true, ElideOrderBy: true},
	})
	curLat, err := stmt.RunInto(&eFast, src, nil)
	if err != nil {
		t.Fatalf("routed lateral LEFT RunInto: %v", err)
	}
	latCount := 0
	for curLat.Next() {
		latCount++
	}
	if latCount != len(outer) {
		t.Fatalf("expected all %d outer rows preserved on LEFT LATERAL, got %d", len(outer), latCount)
	}
	expLat, ok := stmt.ComplexFastPathExplain()
	if !ok || expLat.Kind != ComplexFastPathLateralPKLeft || !expLat.ElideRowNumber || !expLat.ElideOrderBy {
		t.Fatalf("unexpected lateral explain: ok=%v exp=%+v", ok, expLat)
	}
}

func TestComplexFastPathRouterZeroAllocsAndRace(t *testing.T) {
	entities, memIdx, src, stmt, wantIDs := buildComplexRouterP2Fixture(t, 4096, 1024)
	defer stmt.Release()

	binding := &ComplexFastPathBinding{
		Kind:        ComplexFastPathSemiJoinTopK,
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
	router := binding.NewRouter()
	stmt.InstallComplexFastPath(router)

	var e Exec
	// Warm once.
	cur, err := stmt.RunInto(&e, src, nil)
	if err != nil {
		t.Fatal(err)
	}
	for cur.Next() {
	}

	var expBuf [256]byte
	exp, _ := stmt.ComplexFastPathExplain()
	allocs := alloctest.PerRun(200, func() {
		c, err := stmt.RunInto(&e, src, nil)
		if err != nil {
			t.Fatal(err)
		}
		if c.left != len(wantIDs) {
			t.Fatalf("row count %d != %d", c.left, len(wantIDs))
		}
		_ = exp.AppendInto(expBuf[:0])
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/run warm on live Statement.RunInto p2, got %.2f", allocs)
	}

	// Concurrent safety across goroutines sharing the immutable router binding.
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var localExec Exec
			localStmt, err := PrepareStatement(stmt.text)
			if err != nil {
				t.Error(err)
				return
			}
			defer localStmt.Release()
			localStmt.InstallComplexFastPath(router)
			for range 20 {
				c, err := localStmt.RunInto(&localExec, src, nil)
				if err != nil {
					t.Error(err)
					return
				}
				for c.Next() {
				}
			}
		}()
	}
	wg.Wait()
}

func BenchmarkComplexFastPathRouterLiveP2(b *testing.B) {
	entities, memIdx, src, stmt, _ := buildComplexRouterP2Fixture(b, 20_000, 5_000)
	defer stmt.Release()

	b.Run("generic_sql_statement_runinto", func(b *testing.B) {
		stmt.InstallComplexFastPath(nil)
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

	b.Run("routed_live_statement_runinto_p2", func(b *testing.B) {
		binding := &ComplexFastPathBinding{
			Kind:        ComplexFastPathSemiJoinTopK,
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
		router := binding.NewRouter()
		stmt.InstallComplexFastPath(router)
		var e Exec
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
}
