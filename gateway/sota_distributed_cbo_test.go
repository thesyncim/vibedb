package gateway

import (
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	queryengine "github.com/thesyncim/vibedb/query"
)

func sd1HasPointerField(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Ptr, reflect.UnsafePointer, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface, reflect.String:
		return true
	case reflect.Array:
		return sd1HasPointerField(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if sd1HasPointerField(t.Field(i).Type) {
				return true
			}
		}
	}
	return false
}

func sd1BuildVCS1Stats(t testing.TB, tableID uint32, rows, ndv uint64, colID uint32) storeio.VCS1StatsView {
	t.Helper()
	var b storeio.VCS1Builder
	b.Reset(uint64(tableID), rows)
	var col storeio.VCS1ColSpec
	col.Reset(colID, storeio.VCS1KindInt64)
	for i := uint64(0); i < rows; i++ {
		col.AddInt64(int64(i % ndv))
	}
	b.Cols = append(b.Cols, col)
	raw, err := b.AppendInto(nil)
	if err != nil {
		t.Fatalf("VCS1 AppendInto table %d: %v", tableID, err)
	}
	var view storeio.VCS1StatsView
	if err := storeio.OpenVCS1Into(raw, &view); err != nil {
		t.Fatalf("OpenVCS1Into table %d: %v", tableID, err)
	}
	return view
}

func TestDistributedPhysicalPlanNoScan(t *testing.T) {
	if sd1HasPointerField(reflect.TypeOf(DistributedPhysicalPlan{})) {
		t.Fatal("DistributedPhysicalPlan must be strictly pointer-free (noscan)")
	}
	if sd1HasPointerField(reflect.TypeOf(DistributedPhysicalNode{})) {
		t.Fatal("DistributedPhysicalNode must be strictly pointer-free (noscan)")
	}
	if sd1HasPointerField(reflect.TypeOf(DistTablePlacement{})) {
		t.Fatal("DistTablePlacement must be strictly pointer-free (noscan)")
	}
	if sd1HasPointerField(reflect.TypeOf(DistributedNodeDist{})) {
		t.Fatal("DistributedNodeDist must be strictly pointer-free (noscan)")
	}
}

func TestPlanDistributedPhysicalJoinModes(t *testing.T) {
	pl := NewDistributedCBOPlanner()

	t.Run("Colocated16Shard", func(t *testing.T) {
		sA := sd1BuildVCS1Stats(t, 1, 50_000, 10_000, 10)
		sB := sd1BuildVCS1Stats(t, 2, 50_000, 10_000, 20)
		plan, ok := PlanDistributedPhysicalJoin(DistCBOInput{
			NodeCount: 16,
			Relations: []DistRelation{
				{
					TableID:   1,
					Stats:     &sA,
					Caps:      queryengine.CBOStorageCaps{RowBytes: 128},
					Placement: DistTablePlacement{ShardCount: 16, PlacementGroupID: 1, PartitionKind: ShardPartitionHash, PartitionColID: 10, RowBytes: 128},
				},
				{
					TableID:   2,
					Stats:     &sB,
					Caps:      queryengine.CBOStorageCaps{RowBytes: 128},
					Placement: DistTablePlacement{ShardCount: 16, PlacementGroupID: 1, PartitionKind: ShardPartitionHash, PartitionColID: 20, RowBytes: 128},
				},
			},
			Edges: []DistJoinEdge{{Left: 0, Right: 1, LeftColID: 10, RightColID: 20, EquiJoin: true}},
		}, pl)
		if !ok {
			t.Fatal("expected valid plan")
		}
		root := plan.Nodes[plan.Root]
		if root.DistMode != DistJoinColocated {
			t.Fatalf("got mode %s, want Colocated", root.DistMode)
		}
		if plan.NetBytes != 0 {
			t.Fatalf("got NetBytes=%v, want 0 for colocated join", plan.NetBytes)
		}
	})

	t.Run("BroadcastCSB2SmallDim16Shard", func(t *testing.T) {
		sFact := sd1BuildVCS1Stats(t, 10, 200_000, 500, 1)
		sDim := sd1BuildVCS1Stats(t, 11, 500, 500, 2)
		plan, ok := PlanDistributedPhysicalJoin(DistCBOInput{
			NodeCount: 16,
			Relations: []DistRelation{
				{
					TableID:   10,
					Stats:     &sFact,
					Caps:      queryengine.CBOStorageCaps{RowBytes: 160},
					Placement: DistTablePlacement{ShardCount: 16, PlacementGroupID: 1, PartitionKind: ShardPartitionHash, PartitionColID: 99, RowBytes: 160},
				},
				{
					TableID:   11,
					Stats:     &sDim,
					Caps:      queryengine.CBOStorageCaps{RowBytes: 48},
					Placement: DistTablePlacement{ShardCount: 16, PlacementGroupID: 2, PartitionKind: ShardPartitionHash, PartitionColID: 88, RowBytes: 48},
				},
			},
			Edges: []DistJoinEdge{{Left: 0, Right: 1, LeftColID: 1, RightColID: 2, EquiJoin: true}},
		}, pl)
		if !ok {
			t.Fatal("expected valid plan")
		}
		root := plan.Nodes[plan.Root]
		if root.DistMode != DistJoinBroadcastCSB2 {
			t.Fatalf("got mode %s, want BroadcastCSB2", root.DistMode)
		}
		if root.NetBytes <= 0 {
			t.Fatalf("expected positive broadcast NetBytes, got %v", root.NetBytes)
		}
	})

	t.Run("RepartitionXCB2WithPredicateTransfer", func(t *testing.T) {
		// Uncolocated large wide probe table joining a selective filtered build table.
		sProbe := sd1BuildVCS1Stats(t, 20, 400_000, 400_000, 1)
		sBuild := sd1BuildVCS1Stats(t, 21, 5_000, 5_000, 2)
		plan, ok := PlanDistributedPhysicalJoin(DistCBOInput{
			NodeCount: 16,
			Relations: []DistRelation{
				{
					TableID:   20,
					Stats:     &sProbe,
					Caps:      queryengine.CBOStorageCaps{RowBytes: 512},
					Placement: DistTablePlacement{ShardCount: 16, PlacementGroupID: 1, PartitionKind: ShardPartitionHash, PartitionColID: 99, RowBytes: 512},
				},
				{
					TableID:   21,
					Stats:     &sBuild,
					Caps:      queryengine.CBOStorageCaps{RowBytes: 512},
					Placement: DistTablePlacement{ShardCount: 16, PlacementGroupID: 2, PartitionKind: ShardPartitionHash, PartitionColID: 88, RowBytes: 512},
				},
			},
			Edges: []DistJoinEdge{{Left: 0, Right: 1, LeftColID: 1, RightColID: 2, EquiJoin: true}},
		}, pl)
		if !ok {
			t.Fatal("expected valid plan")
		}
		root := plan.Nodes[plan.Root]
		if root.DistMode != DistJoinRepartitionXCB2 {
			t.Fatalf("got mode %s, want RepartitionXCB2", root.DistMode)
		}
		if root.Flags&DistFlagPredicateTransfer == 0 {
			t.Fatalf("expected PredicateTransfer flag on selective wide RepartitionXCB2 join (bloom=%d net=%v)", root.BloomBytes, root.NetBytes)
		}
		if root.BloomBytes == 0 {
			t.Fatal("expected non-zero BloomBytes when PredicateTransfer is enabled")
		}
	})

	t.Run("CoordinatorGatherNonEqui", func(t *testing.T) {
		sA := sd1BuildVCS1Stats(t, 30, 100, 100, 1)
		sB := sd1BuildVCS1Stats(t, 31, 100, 100, 2)
		plan, ok := PlanDistributedPhysicalJoin(DistCBOInput{
			NodeCount: 16,
			Relations: []DistRelation{
				{
					TableID:   30,
					Stats:     &sA,
					Caps:      queryengine.CBOStorageCaps{RowBytes: 64},
					Placement: DistTablePlacement{ShardCount: 16, PlacementGroupID: 1, PartitionKind: ShardPartitionHash, PartitionColID: 99, RowBytes: 64},
				},
				{
					TableID:   31,
					Stats:     &sB,
					Caps:      queryengine.CBOStorageCaps{RowBytes: 64},
					Placement: DistTablePlacement{ShardCount: 16, PlacementGroupID: 2, PartitionKind: ShardPartitionHash, PartitionColID: 88, RowBytes: 64},
				},
			},
			Edges: []DistJoinEdge{{Left: 0, Right: 1, LeftColID: 1, RightColID: 2, EquiJoin: false}},
		}, pl)
		if !ok {
			t.Fatal("expected valid plan")
		}
		root := plan.Nodes[plan.Root]
		if root.DistMode != DistJoinCoordinatorGather {
			t.Fatalf("got mode %s, want CoordinatorGather", root.DistMode)
		}
		if root.OutDist.Kind != ShardPartitionSingle || root.OutDist.ShardCount != 1 {
			t.Fatalf("expected single-node coordinator output, got %+v", root.OutDist)
		}
	})

	t.Run("FourWayStar16ShardAndWarmZeroAlloc", func(t *testing.T) {
		sFact := sd1BuildVCS1Stats(t, 100, 200_000, 10_000, 1)
		sCust := sd1BuildVCS1Stats(t, 101, 10_000, 10_000, 1)
		sProd := sd1BuildVCS1Stats(t, 102, 500, 500, 2)
		sReg := sd1BuildVCS1Stats(t, 103, 16, 16, 3)

		in := DistCBOInput{
			NodeCount: 16,
			Relations: []DistRelation{
				{
					TableID:   100,
					Stats:     &sFact,
					Caps:      queryengine.CBOStorageCaps{RowBytes: 128},
					Placement: DistTablePlacement{ShardCount: 16, PlacementGroupID: 1, PartitionKind: ShardPartitionHash, PartitionColID: 1, RowBytes: 128},
				},
				{
					TableID:   101,
					Stats:     &sCust,
					Caps:      queryengine.CBOStorageCaps{RowBytes: 128},
					Placement: DistTablePlacement{ShardCount: 16, PlacementGroupID: 1, PartitionKind: ShardPartitionHash, PartitionColID: 1, RowBytes: 128},
				},
				{
					TableID:   102,
					Stats:     &sProd,
					Caps:      queryengine.CBOStorageCaps{RowBytes: 64},
					Placement: DistTablePlacement{ShardCount: 16, PlacementGroupID: 2, PartitionKind: ShardPartitionHash, PartitionColID: 99, RowBytes: 64},
				},
				{
					TableID:   103,
					Stats:     &sReg,
					Caps:      queryengine.CBOStorageCaps{RowBytes: 32},
					Placement: DistTablePlacement{ShardCount: 16, PlacementGroupID: 3, PartitionKind: ShardPartitionReplicated, RowBytes: 32},
				},
			},
			Edges: []DistJoinEdge{
				{Left: 0, Right: 1, LeftColID: 1, RightColID: 1, EquiJoin: true},
				{Left: 0, Right: 2, LeftColID: 2, RightColID: 2, EquiJoin: true},
				{Left: 0, Right: 3, LeftColID: 3, RightColID: 3, EquiJoin: true},
			},
		}

		plan, ok := PlanDistributedPhysicalJoin(in, pl)
		if !ok || plan.Len != 7 {
			t.Fatalf("expected 7-node 4-way plan, ok=%v len=%d", ok, plan.Len)
		}

		allocs := testing.AllocsPerRun(100, func() {
			p, ok := PlanDistributedPhysicalJoin(in, pl)
			if !ok || p.Root < 0 {
				t.Fatal("unexpected planning failure")
			}
		})
		if allocs != 0 {
			t.Fatalf("expected 0 allocs/run warm, got %v", allocs)
		}
	})
}

func BenchmarkPlanDistributedPhysicalJoin4Way16Shard(b *testing.B) {
	sFact := sd1BuildVCS1Stats(b, 100, 200_000, 10_000, 1)
	sCust := sd1BuildVCS1Stats(b, 101, 10_000, 10_000, 1)
	sProd := sd1BuildVCS1Stats(b, 102, 500, 500, 2)
	sReg := sd1BuildVCS1Stats(b, 103, 16, 16, 3)

	in := DistCBOInput{
		NodeCount: 16,
		Relations: []DistRelation{
			{TableID: 100, Stats: &sFact, Caps: queryengine.CBOStorageCaps{RowBytes: 128}, Placement: DistTablePlacement{ShardCount: 16, PlacementGroupID: 1, PartitionKind: ShardPartitionHash, PartitionColID: 1, RowBytes: 128}},
			{TableID: 101, Stats: &sCust, Caps: queryengine.CBOStorageCaps{RowBytes: 128}, Placement: DistTablePlacement{ShardCount: 16, PlacementGroupID: 1, PartitionKind: ShardPartitionHash, PartitionColID: 1, RowBytes: 128}},
			{TableID: 102, Stats: &sProd, Caps: queryengine.CBOStorageCaps{RowBytes: 64}, Placement: DistTablePlacement{ShardCount: 16, PlacementGroupID: 2, PartitionKind: ShardPartitionHash, PartitionColID: 99, RowBytes: 64}},
			{TableID: 103, Stats: &sReg, Caps: queryengine.CBOStorageCaps{RowBytes: 32}, Placement: DistTablePlacement{ShardCount: 16, PlacementGroupID: 3, PartitionKind: ShardPartitionReplicated, RowBytes: 32}},
		},
		Edges: []DistJoinEdge{
			{Left: 0, Right: 1, LeftColID: 1, RightColID: 1, EquiJoin: true},
			{Left: 0, Right: 2, LeftColID: 2, RightColID: 2, EquiJoin: true},
			{Left: 0, Right: 3, LeftColID: 3, RightColID: 3, EquiJoin: true},
		},
	}
	pl := NewDistributedCBOPlanner()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p, ok := PlanDistributedPhysicalJoin(in, pl)
		if !ok || p.Root < 0 {
			b.Fatal("plan failed")
		}
	}
}
