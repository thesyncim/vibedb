//go:build !race

package distribution

import (
	"fmt"
	"strings"
	"testing"
)

func TestDistributionZeroAllocHotPaths(t *testing.T) {
	man64 := manifestFromBounds(t, evenlySpacedBounds(64)...)
	man4096 := manifestFromBounds(t, evenlySpacedBounds(4096)...)
	nm2 := NewNativeMapper(2)
	policy := NewRoutePolicy(AdmissionAllowScatter, RouteLimits{MaxCandidateMappings: 256, MaxTargetShards: 64})
	r := NewRouter()

	// 1. Multi-key IN (...) RouteInto (>16 items exercises heapsort + normalizeInPlace) -> 0 allocs/op.
	many := make([]Scalar, 20)
	for i := range many {
		many[i] = mustNumber(fmt.Sprintf("%d", 100-i))
	}
	consIN := BoundConstraints{
		{Kind: DomainFinite, Values: []Scalar{NewString("tenant-a"), NewString("tenant-b")}},
		{Kind: DomainFinite, Values: many},
	}
	var targets [64]Target
	if _, err := r.RouteInto(consIN, nm2, man64, policy, targets[:0]); err != nil {
		t.Fatalf("warm RouteInto(IN): %v", err)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		route, err := r.RouteInto(consIN, nm2, man64, policy, targets[:0])
		if err != nil || len(route.Targets) == 0 {
			t.Fatalf("RouteInto(IN): %v", err)
		}
	}); allocs != 0 {
		t.Fatalf("multi-key IN RouteInto allocated %.2f allocs/op, want 0", allocs)
	}

	// 2. Shorter-prefix RouteInto (range destination + normalizeInPlace) -> 0 allocs/op.
	consPrefix := BoundConstraints{
		{Kind: DomainFinite, Values: []Scalar{NewString("tenant-a"), NewString("tenant-b")}},
		{Kind: DomainUnknown},
	}
	if _, err := r.RouteInto(consPrefix, nm2, man64, policy, targets[:0]); err != nil {
		t.Fatalf("warm RouteInto(prefix): %v", err)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		route, err := r.RouteInto(consPrefix, nm2, man64, policy, targets[:0])
		if err != nil || route.Kind != RouteScatter {
			t.Fatalf("RouteInto(prefix): %+v, %v", route.Kind, err)
		}
	}); allocs != 0 {
		t.Fatalf("prefix RouteInto allocated %.2f allocs/op, want 0", allocs)
	}

	// 3. Manifest.ResolveRangeInto (4096 shards) -> 0 allocs/op.
	shardScratch := make([]ShardID, 0, 600)
	kr := KeyRange{Start: pt(1 << 61), End: kend(2 << 61)}
	if allocs := testing.AllocsPerRun(200, func() {
		got, ok := man4096.ResolveRangeInto(kr, shardScratch[:0])
		if !ok || len(got) == 0 {
			t.Fatal("ResolveRangeInto failed")
		}
	}); allocs != 0 {
		t.Fatalf("ResolveRangeInto(4096) allocated %.2f allocs/op, want 0", allocs)
	}

	// 4. Manifest.ResolveDestinationSetInto -> 0 allocs/op.
	ds := DestinationSet{
		Points: []KeyspacePoint{pt(10), pt(500), pt(1 << 62), pt(10)},
		Ranges: []KeyRange{{Start: pt(1 << 60), End: kend((1 << 60) + (1 << 58))}},
	}
	if allocs := testing.AllocsPerRun(200, func() {
		got, err := man64.ResolveDestinationSetInto(ds, shardScratch[:0])
		if err != nil || len(got) == 0 {
			t.Fatalf("ResolveDestinationSetInto: %v", err)
		}
	}); allocs != 0 {
		t.Fatalf("ResolveDestinationSetInto allocated %.2f allocs/op, want 0", allocs)
	}

	// 5. DestinationSet.NormalizeInto -> 0 allocs/op.
	var pScratch [8]KeyspacePoint
	var rScratch [8]KeyRange
	if allocs := testing.AllocsPerRun(200, func() {
		if _, err := ds.NormalizeInto(pScratch[:0], rScratch[:0]); err != nil {
			t.Fatalf("NormalizeInto: %v", err)
		}
	}); allocs != 0 {
		t.Fatalf("NormalizeInto allocated %.2f allocs/op, want 0", allocs)
	}

	// 6. ConstraintBuilder + AddMembership (>16 items) + DomainInto -> 0 allocs/op.
	cb := NewConstraintBuilder()
	var scalarScratch [32]Scalar
	cb.Reset()
	if err := cb.AddMembership(many); err != nil {
		t.Fatal(err)
	}
	_ = cb.DomainInto(scalarScratch[:0])
	if allocs := testing.AllocsPerRun(200, func() {
		cb.Reset()
		if err := cb.AddMembership(many); err != nil {
			t.Fatal(err)
		}
		dom := cb.DomainInto(scalarScratch[:0])
		if dom.Kind != DomainFinite || len(dom.Values) != len(many) {
			t.Fatalf("unexpected domain: %+v", dom)
		}
	}); allocs != 0 {
		t.Fatalf("ConstraintBuilder.AddMembership+DomainInto allocated %.2f allocs/op, want 0", allocs)
	}

	// 7. NativePointForEncodedTuplePrefix -> 0 allocs/op.
	encTuple, err := CurrentTupleCodec.AppendTuple(nil, []Scalar{NewString("acme"), mustNumber("12345.67")})
	if err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		if _, n, ok := NativePointForEncodedTuplePrefix(encTuple, 2, DefaultVirtualBucketBits); !ok || n != len(encTuple) {
			t.Fatal("NativePointForEncodedTuplePrefix failed")
		}
	}); allocs != 0 {
		t.Fatalf("NativePointForEncodedTuplePrefix allocated %.2f allocs/op, want 0", allocs)
	}

	// 8. DocumentPointProgram.Point with >256B placement key (warm workspace) -> 0 allocs/op.
	prog, err := CompileDocumentPointProgram([]string{"/tenant", "/seq"}, DefaultVirtualBucketBits)
	if err != nil {
		t.Fatal(err)
	}
	longDoc := []byte(fmt.Sprintf(`{"tenant":%q,"seq":42}`, strings.Repeat("x", 320)))
	var ws DocumentPointWorkspace
	if _, err := prog.Point(longDoc, &ws); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		if _, err := prog.Point(longDoc, &ws); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("warm DocumentPointProgram.Point(>256B) allocated %.2f allocs/op, want 0", allocs)
	}
}
