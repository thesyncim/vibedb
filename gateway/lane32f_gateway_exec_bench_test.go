package gateway

import (
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/shardservice"
)

func TestWholeShardAccessScopeIntoZeroAlloc(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("race detector tracks allocations")
	}
	snap := newZ9MultiShardSnapshot(t)
	placement, spec, manifest, ok := snap.plannerTableFor("orders")
	if !ok || manifest == nil {
		t.Fatal("missing orders placement")
	}
	bits := spec.EffectiveBucketBits()
	targetIdx := 2
	meta, ok := manifest.ShardMetadataAt(targetIdx)
	if !ok {
		t.Fatal("missing shard metadata")
	}
	leader, ok := manifest.ShardLeaderAt(targetIdx, 0)
	if !ok {
		t.Fatal("missing shard leader")
	}
	target := distribution.Target{
		Shard:                meta.ID,
		AllocationGeneration: meta.AllocationGeneration,
		ManifestOrdinal:      targetIdx,
		Endpoint:             leader,
		OwnershipEpoch:       meta.Epoch,
		Role:                 distribution.RoleLeader,
	}
	_ = placement

	wantBits, wantScopes := wholeShardAccessScope(manifest, target, bits)
	if wantBits != bits || len(wantScopes) != 1 {
		t.Fatalf("unexpected whole shard scope: bits=%d len=%d", wantBits, len(wantScopes))
	}

	// Verify ordinal-mismatch fallback returns identical scope.
	staleOrdTarget := target
	staleOrdTarget.ManifestOrdinal = 0
	fbBits, fbScopes := wholeShardAccessScopeInto(manifest, staleOrdTarget, bits, nil)
	if fbBits != wantBits || !slices.Equal(fbScopes, wantScopes) {
		t.Fatalf("fallback scope mismatch: got (%d, %v), want (%d, %v)", fbBits, fbScopes, wantBits, wantScopes)
	}

	// Verify nil manifest fails closed.
	if b, sc := wholeShardAccessScopeInto(nil, target, bits, nil); b != 0 || sc != nil {
		t.Fatalf("nil manifest returned (%d, %v), want (0, nil)", b, sc)
	}

	// Verify caller-buffer API performs 0 allocs/op.
	var scopeBuf [4]distributedtxn.IntentScope
	allocs := testing.AllocsPerRun(500, func() {
		gotBits, gotScopes := wholeShardAccessScopeInto(manifest, target, bits, scopeBuf[:0])
		if gotBits != wantBits || len(gotScopes) != 1 || gotScopes[0] != wantScopes[0] {
			panic("scope mismatch")
		}
	})
	if allocs != 0 {
		t.Fatalf("wholeShardAccessScopeInto allocs = %v, want 0", allocs)
	}
}

func TestCoordinatorSourcesFragmentQuoting(t *testing.T) {
	s := coordinatorSources{
		tables:   []string{`a"b`, `t2`},
		columns:  [][]string{{`id`, `c"q`}, {`x`}},
		width:    2,
		ordinals: true,
	}
	got0 := s.fragment(`a"b`, 0)
	want0 := `SELECT "id" AS c0,"c""q" AS c1,0 AS __source FROM "a""b"`
	if got0 != want0 {
		t.Fatalf("fragment(0) = %q, want %q", got0, want0)
	}
	got1 := s.fragment(`t2`, 1)
	want1 := `SELECT "x" AS c0,NULL AS c1,1 AS __source FROM "t2"`
	if got1 != want1 {
		t.Fatalf("fragment(1) = %q, want %q", got1, want1)
	}
}

func TestKWayMergeSingleNonEmptyShard(t *testing.T) {
	cols := []shardservice.Column{{Name: "n"}}
	res := []*shardservice.ShardResponse{
		{Kind: shardservice.ResponseRows, Columns: cols},
		{
			Kind:    shardservice.ResponseRows,
			Columns: cols,
			Rows:    rowsOfJSON([][]shardservice.Cell{{cell("1")}, {cell("2")}, {cell("3")}, {cell("4")}}),
		},
		{Kind: shardservice.ResponseRows, Columns: cols},
	}
	got := kwayMerge(res, []OrderKey{{Column: 0}}, 1, 3)
	if got.Len() != 2 {
		t.Fatalf("len = %d, want 2", got.Len())
	}
	if v, ok := got.Cell(0, 0).Int64(); !ok || v != 2 {
		t.Fatalf("row 0 = %v (%v), want 2", v, ok)
	}
	if v, ok := got.Cell(1, 0).Int64(); !ok || v != 3 {
		t.Fatalf("row 1 = %v (%v), want 3", v, ok)
	}
}

func BenchmarkWholeShardAccessScopeInto(b *testing.B) {
	snap := newZ9MultiShardSnapshot(b)
	_, spec, manifest, ok := snap.plannerTableFor("orders")
	if !ok || manifest == nil {
		b.Fatal("missing orders placement")
	}
	bits := spec.EffectiveBucketBits()
	meta, _ := manifest.ShardMetadataAt(2)
	leader, _ := manifest.ShardLeaderAt(2, 0)
	target := distribution.Target{
		Shard:                meta.ID,
		AllocationGeneration: meta.AllocationGeneration,
		ManifestOrdinal:      2,
		Endpoint:             leader,
		OwnershipEpoch:       meta.Epoch,
		Role:                 distribution.RoleLeader,
	}
	var scopeBuf [4]distributedtxn.IntentScope
	b.ReportAllocs()
	for b.Loop() {
		gb, gs := wholeShardAccessScopeInto(manifest, target, bits, scopeBuf[:0])
		if gb == 0 || len(gs) != 1 {
			b.Fatal("bad scope")
		}
	}
}
