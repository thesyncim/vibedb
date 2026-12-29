package gateway

import (
	"fmt"
	"strings"
	"testing"

	queryplanner "github.com/thesyncim/vibedb-ext/planner"
	"github.com/thesyncim/vibedb/distribution"
)

func z9Manifest16(t testing.TB, dist distribution.DistributionName) *distribution.Manifest {
	t.Helper()
	shards := make([]distribution.Shard, 16)
	for i := range 16 {
		var start distribution.KeyspacePoint
		if i > 0 {
			start = point(byte(i * 16))
		}
		end := distribution.KeyspaceEnd{Max: true}
		if i < 15 {
			end = distribution.KeyspaceEnd{Point: point(byte((i + 1) * 16))}
		}
		shards[i] = distribution.Shard{
			ID:                   distribution.ShardID(fmt.Sprintf("%s-%02d", dist, i)),
			AllocationGeneration: distribution.ShardAllocationGeneration(i + 1),
			Range:                distribution.KeyRange{Start: start, End: end},
			Leaders:              []distribution.EndpointID{"ep-a"},
			Epoch:                distribution.OwnershipEpoch(i + 1),
		}
	}
	m, err := distribution.NewManifest(dist, 3, shards)
	if err != nil {
		t.Fatalf("NewManifest(%s): %v", dist, err)
	}
	return m
}

func newZ9MultiShardSnapshot(t testing.TB) *Snapshot {
	t.Helper()
	// Build a 16-shard catalog across 3 distribution groups so Colocated,
	// BroadcastCSB2, RepartitionXCB2+DBLM1, TwoStagePartialAgg, and
	// AlignedWindow / RepartitionXCB2Window are all exercised cleanly.
	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: "grp_tenant", Arity: 1, MapperVersion: 1},
			{Name: "grp_other", Arity: 1, MapperVersion: 1},
			{Name: "grp_dim", Arity: 1, MapperVersion: 1},
		},
		Placements: []distribution.TablePlacement{
			{Table: "orders", Distribution: "grp_tenant", Columns: []string{"/tenant_id"}},
			{Table: "customers", Distribution: "grp_tenant", Columns: []string{"/tenant_id"}},
			{Table: "dim_region", Distribution: "grp_dim", Columns: []string{"/region_id"}},
			{Table: "events", Distribution: "grp_other", Columns: []string{"/event_id"}},
		},
		Manifests: []*distribution.Manifest{
			z9Manifest16(t, "grp_tenant"),
			z9Manifest16(t, "grp_other"),
			z9Manifest16(t, "grp_dim"),
		},
	}
	endpoints := testEndpoints()
	stats := []TableStatistics{
		{
			Table:    "orders",
			Rows:     Estimate{Value: 400_000, Lower: 400_000, Upper: 400_000, Confidence: 1},
			RowBytes: Estimate{Value: 512, Lower: 512, Upper: 512, Confidence: 1},
			Columns: []ColumnStatistics{
				{Path: "/tenant_id", Distinct: queryplanner.ExactEstimate(10_000)},
				{Path: "/event_id", Distinct: queryplanner.ExactEstimate(400_000)},
				{Path: "/region_id", Distinct: queryplanner.ExactEstimate(200)},
			},
		},
		{
			Table:    "customers",
			Rows:     Estimate{Value: 50_000, Lower: 50_000, Upper: 50_000, Confidence: 1},
			RowBytes: Estimate{Value: 128, Lower: 128, Upper: 128, Confidence: 1},
			Columns: []ColumnStatistics{
				{Path: "/tenant_id", Distinct: queryplanner.ExactEstimate(50_000)},
			},
		},
		{
			Table:    "dim_region",
			Rows:     Estimate{Value: 200, Lower: 200, Upper: 200, Confidence: 1},
			RowBytes: Estimate{Value: 32, Lower: 32, Upper: 32, Confidence: 1},
			Columns: []ColumnStatistics{
				{Path: "/region_id", Distinct: queryplanner.ExactEstimate(200)},
			},
		},
		{
			Table:    "events",
			Rows:     Estimate{Value: 5_000, Lower: 5_000, Upper: 5_000, Confidence: 1},
			RowBytes: Estimate{Value: 512, Lower: 512, Upper: 512, Confidence: 1},
			Columns: []ColumnStatistics{
				{Path: "/event_id", Distinct: queryplanner.ExactEstimate(5_000)},
			},
		},
	}
	snap, err := NewSnapshotWithPlannerMetadata(cfg, endpoints, 1, nil, stats)
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

func TestZ9DistributedCBOPhysicalJoinModesAndExplain(t *testing.T) {
	snap := newZ9MultiShardSnapshot(t)
	e := NewExecutor(nil, NewCatalogHolder(snap), Options{})
	profile := DefaultProfiles()[ClassBatch]

	tests := []struct {
		name     string
		sql      string
		wantMode DistJoinMode
		wantText []string
	}{
		{
			name:     "colocated",
			sql:      `SELECT orders.id, customers.name FROM orders JOIN customers ON orders.tenant_id = customers.tenant_id`,
			wantMode: DistJoinColocated,
			wantText: []string{"DistJoin mode=Colocated", "net_bytes=0"},
		},
		{
			name:     "broadcast_csb2",
			sql:      `SELECT orders.id, dim_region.name FROM orders JOIN dim_region ON orders.region_id = dim_region.region_id`,
			wantMode: DistJoinBroadcastCSB2,
			wantText: []string{"DistJoin mode=BroadcastCSB2"},
		},
		{
			name:     "repartition_xcb2_dblm1",
			sql:      `SELECT orders.id, events.kind FROM orders JOIN events ON orders.event_id = events.event_id`,
			wantMode: DistJoinRepartitionXCB2,
			wantText: []string{"DistJoin mode=RepartitionXCB2+DBLM1"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			prep, err := snap.Prepare(t.Context(), tc.sql)
			if err != nil {
				t.Fatalf("prepare: %v", err)
			}
			sp, err := e.planCoordinator(t.Context(), snap, Query{SQL: tc.sql, Class: ClassBatch}, prep, profile, nil)
			if err != nil {
				t.Fatalf("planCoordinator: %v", err)
			}
			if sp.distJoinPlan == nil || sp.distJoinPlan.Root < 0 {
				t.Fatalf("expected distJoinPlan attached for %s", tc.name)
			}
			root := sp.distJoinPlan.Nodes[sp.distJoinPlan.Root]
			if root.DistMode != tc.wantMode {
				t.Fatalf("got mode %s, want %s\nEXPLAIN:\n%s", root.DistMode, tc.wantMode, sp.explanation.PhysicalPlan)
			}
			for _, want := range tc.wantText {
				if !strings.Contains(sp.explanation.PhysicalPlan, want) {
					t.Fatalf("missing %q in EXPLAIN:\n%s", want, sp.explanation.PhysicalPlan)
				}
			}
			if tc.name == "repartition_xcb2_dblm1" && (root.Flags&DistFlagPredicateTransfer == 0 || root.BloomBytes == 0) {
				t.Fatalf("expected DBLM1 predicate transfer flag and BloomBytes > 0, got flags=%d bloom=%d", root.Flags, root.BloomBytes)
			}
		})
	}
}

func TestZ9TwoStagePartialAggAndWindowExplain(t *testing.T) {
	snap := newZ9MultiShardSnapshot(t)
	e := NewExecutor(nil, NewCatalogHolder(snap), Options{})
	profile := DefaultProfiles()[ClassBatch]

	// 1. Two-stage partial -> final GROUP BY (eligible).
	aggSQL := `SELECT orders.tenant_id, COUNT(*), SUM(orders.amount), AVG(orders.amount), MIN(orders.amount), MAX(orders.amount) FROM orders JOIN customers ON orders.tenant_id = customers.tenant_id GROUP BY orders.tenant_id`
	prepAgg, err := snap.Prepare(t.Context(), aggSQL)
	if err != nil {
		t.Fatal(err)
	}
	spAgg, err := e.planCoordinator(t.Context(), snap, Query{SQL: aggSQL, Class: ClassBatch}, prepAgg, profile, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !spAgg.twoStageAgg || len(spAgg.twoStageSpec.GroupKeyCols) != 1 || len(spAgg.twoStageSpec.Aggs) != 5 {
		t.Fatalf("expected TwoStagePartialAgg(groups=1,aggs=5), got ok=%v spec=%+v", spAgg.twoStageAgg, spAgg.twoStageSpec)
	}
	if !strings.Contains(spAgg.explanation.PhysicalPlan, "TwoStagePartialAgg groups=1 aggs=5 wire=XCB2") {
		t.Fatalf("missing TwoStagePartialAgg in EXPLAIN:\n%s", spAgg.explanation.PhysicalPlan)
	}

	// 2. Non-decomposable COUNT(DISTINCT) must NOT report TwoStagePartialAgg.
	distinctSQL := `SELECT orders.tenant_id, COUNT(DISTINCT orders.event_id) FROM orders JOIN customers ON orders.tenant_id = customers.tenant_id GROUP BY orders.tenant_id`
	prepDistinct, err := snap.Prepare(t.Context(), distinctSQL)
	if err != nil {
		t.Fatal(err)
	}
	spDistinct, err := e.planCoordinator(t.Context(), snap, Query{SQL: distinctSQL, Class: ClassBatch}, prepDistinct, profile, nil)
	if err != nil {
		t.Fatal(err)
	}
	if spDistinct.twoStageAgg || strings.Contains(spDistinct.explanation.PhysicalPlan, "TwoStagePartialAgg") {
		t.Fatalf("COUNT(DISTINCT) should not select TwoStagePartialAgg:\n%s", spDistinct.explanation.PhysicalPlan)
	}

	// 3. AlignedWindow (PARTITION BY distribution key tenant_id).
	winAlignedSQL := `SELECT orders.id, ROW_NUMBER() OVER (PARTITION BY orders.tenant_id ORDER BY orders.id) FROM orders JOIN customers ON orders.tenant_id = customers.tenant_id`
	prepWinA, err := snap.Prepare(t.Context(), winAlignedSQL)
	if err != nil {
		t.Fatal(err)
	}
	spWinA, err := e.planCoordinator(t.Context(), snap, Query{SQL: winAlignedSQL, Class: ClassBatch}, prepWinA, profile, nil)
	if err != nil {
		t.Fatal(err)
	}
	if spWinA.windowMode != WindowModeAligned || !strings.Contains(spWinA.explanation.PhysicalPlan, "AlignedWindow mode=aligned_zero_shuffle") {
		t.Fatalf("expected AlignedWindow, got mode=%s\nEXPLAIN:\n%s", spWinA.windowMode, spWinA.explanation.PhysicalPlan)
	}

	// 4. RepartitionXCB2Window (PARTITION BY non-distribution column region_id).
	winRepartSQL := `SELECT orders.id, ROW_NUMBER() OVER (PARTITION BY orders.region_id ORDER BY orders.id) FROM orders JOIN customers ON orders.tenant_id = customers.tenant_id`
	prepWinR, err := snap.Prepare(t.Context(), winRepartSQL)
	if err != nil {
		t.Fatal(err)
	}
	spWinR, err := e.planCoordinator(t.Context(), snap, Query{SQL: winRepartSQL, Class: ClassBatch}, prepWinR, profile, nil)
	if err != nil {
		t.Fatal(err)
	}
	if spWinR.windowMode != WindowModeRepartition || !strings.Contains(spWinR.explanation.PhysicalPlan, "RepartitionXCB2Window mode=xcb2_repartition") {
		t.Fatalf("expected RepartitionXCB2Window, got mode=%s\nEXPLAIN:\n%s", spWinR.windowMode, spWinR.explanation.PhysicalPlan)
	}
}

func TestZ9DistCBOPlannerWarmZeroAllocs(t *testing.T) {
	snap := newZ9MultiShardSnapshot(t)
	profile := DefaultProfiles()[ClassBatch]
	sqlText := `SELECT orders.id, events.kind FROM orders JOIN events ON orders.event_id = events.event_id`
	prep, err := snap.Prepare(t.Context(), sqlText)
	if err != nil {
		t.Fatal(err)
	}
	stmt := prep.statement.Select
	if _, ok := snap.planCoordinatorDistributedPhysicalJoin(stmt, profile); !ok {
		t.Fatal("expected valid plan")
	}
	allocs := testing.AllocsPerRun(100, func() {
		p, ok := snap.planCoordinatorDistributedPhysicalJoin(stmt, profile)
		if !ok || p.Root < 0 {
			t.Fatal("plan failed")
		}
	})
	if allocs != 0 {
		t.Fatalf("planCoordinatorDistributedPhysicalJoin warm allocs = %.2f, want 0", allocs)
	}
}

func BenchmarkZ9PlanCoordinatorDistributed(b *testing.B) {
	snap := newZ9MultiShardSnapshot(b)
	e := NewExecutor(nil, NewCatalogHolder(snap), Options{})
	profile := DefaultProfiles()[ClassBatch]
	sqlText := `SELECT orders.tenant_id, COUNT(*), SUM(orders.amount) FROM orders JOIN events ON orders.event_id = events.event_id GROUP BY orders.tenant_id`
	prep, err := snap.Prepare(b.Context(), sqlText)
	if err != nil {
		b.Fatal(err)
	}
	stmt := prep.statement.Select

	b.Run("dist_cbo_only", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			p, ok := snap.planCoordinatorDistributedPhysicalJoin(stmt, profile)
			if !ok || p.Root < 0 {
				b.Fatal("plan failed")
			}
		}
	})

	b.Run("full_plan_coordinator", func(b *testing.B) {
		q := Query{SQL: sqlText, Class: ClassBatch}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			sp, err := e.planCoordinator(b.Context(), snap, q, prep, profile, nil)
			if err != nil || sp.distJoinPlan == nil {
				b.Fatalf("planCoordinator: err=%v", err)
			}
		}
	})
}
