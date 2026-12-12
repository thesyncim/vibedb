package gateway

import (
	"context"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/shardservice"
)

func TestGatewayDeclaresExactAndShardAccessScopes(t *testing.T) {
	snapshot := twoShardSnapshot(t, 1, 7)
	executor := NewExecutor(NewClient(nil), NewCatalogHolder(snapshot), Options{})
	query := Query{
		SQL: `INSERT INTO messages (tenant_id, n) VALUES (?, ?)`,
		Params: []shardservice.Param{
			shardservice.StringParam("scoped-key"), shardservice.NumberParam("1"),
		},
		Class: ClassInteractive,
	}
	bound := writePlanBind(t, snapshot, query.SQL, query.Params, nil)
	call, _, _, err := executor.routeWrite(snapshot, &query, bound, executor.profileFor(query.Class))
	if err != nil {
		t.Fatal(err)
	}
	if call == nil || call.req.BucketBits != distribution.DefaultVirtualBucketBits ||
		len(call.req.AccessScopes) != 1 || call.req.AccessScopes[0].End != call.req.AccessScopes[0].Start+1 {
		t.Fatalf("exact write access = %+v", call)
	}
	mapper := distribution.NewNativeMapper(1)
	point, err := mapper.PointFor([]distribution.Scalar{distribution.NewString("scoped-key")})
	if err != nil {
		t.Fatal(err)
	}
	bucket, _ := distribution.VirtualBucketForPoint(point, mapper.VirtualBucketBits())
	if call.req.AccessScopes[0].Start != uint32(bucket) {
		t.Fatalf("write bucket = %d, want %d", call.req.AccessScopes[0].Start, bucket)
	}

	prepared, err := snapshot.Prepare(context.Background(), `SELECT n FROM messages ORDER BY n`)
	if err != nil {
		t.Fatal(err)
	}
	readBound, err := prepared.Bind(nil)
	if err != nil {
		t.Fatal(err)
	}
	read := Query{SQL: `SELECT n FROM messages ORDER BY n`, Class: ClassBatch}
	plan, err := executor.routeContext(
		context.Background(), snapshot, &read, readBound, executor.profileFor(ClassBatch),
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.calls) != 2 {
		t.Fatalf("scatter calls = %d", len(plan.calls))
	}
	for i := range plan.calls {
		if plan.calls[i].req.BucketBits != distribution.DefaultVirtualBucketBits ||
			len(plan.calls[i].req.AccessScopes) != 1 {
			t.Fatalf("scatter call %d access = %+v", i, plan.calls[i].req.AccessScopes)
		}
		interval, ok := readBound.manifest.ShardBucketInterval(
			i, distribution.DefaultVirtualBucketBits,
		)
		if !ok || plan.calls[i].req.AccessScopes[0].Start != interval.Start ||
			plan.calls[i].req.AccessScopes[0].End != interval.End {
			t.Fatalf("scatter call %d scope = %+v, want %+v", i, plan.calls[i].req.AccessScopes, interval)
		}
	}
}

var (
	benchmarkIntentBits   uint8
	benchmarkIntentScopes []distributedtxn.IntentScope
)

func BenchmarkExactWriteAccessScopes(b *testing.B) {
	snapshot := testSnapshot(b, 1)
	params := []shardservice.Param{
		shardservice.StringParam("scoped-key"), shardservice.NumberParam("1"),
	}
	prepared, err := snapshot.Prepare(
		context.Background(), `INSERT INTO messages (tenant_id, n) VALUES (?, ?)`,
	)
	if err != nil {
		b.Fatal(err)
	}
	args, err := queryRuntimeArgs(params)
	if err != nil {
		b.Fatal(err)
	}
	bound, err := prepared.BindWrite(args)
	if err != nil {
		b.Fatal(err)
	}
	executor := NewExecutor(NewClient(nil), NewCatalogHolder(snapshot), Options{})
	targets, err := executor.insertTargets(
		bound, distribution.NewNativeMapperWithBucketBits(bound.spec.Arity, bound.spec.EffectiveBucketBits()),
	)
	if err != nil || len(targets) != 1 {
		b.Fatalf("targets = %+v, %v", targets, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		benchmarkIntentBits, benchmarkIntentScopes = writeAccessScopes(bound, targets[0])
	}
}

func TestCoalesceIntentScopesCoveringRangeBoundAndOptimality(t *testing.T) {
	// Small example verifying optimal gap preservation.
	small := []distributedtxn.IntentScope{
		{Start: 30, End: 31},
		{Start: 0, End: 1},
		{Start: 12, End: 13},
		{Start: 2, End: 3},
		{Start: 10, End: 11},
	}
	gotSmall := coalesceIntentScopesToBound(coalesceIntentScopes(append([]distributedtxn.IntentScope(nil), small...)), 3)
	wantSmall := []distributedtxn.IntentScope{
		{Start: 0, End: 3},
		{Start: 10, End: 13},
		{Start: 30, End: 31},
	}
	if len(gotSmall) != len(wantSmall) {
		t.Fatalf("small covering scopes = %+v, want %+v", gotSmall, wantSmall)
	}
	for i := range wantSmall {
		if gotSmall[i] != wantSmall[i] {
			t.Fatalf("small covering scope[%d] = %+v, want %+v", i, gotSmall[i], wantSmall[i])
		}
	}

	// Over-limit 256-mutation multi-relation workload (> MaxIntentScopes disjoint buckets).
	const total = distributedtxn.MaxIntentScopes*2 + 17
	raw := make([]distributedtxn.IntentScope, total)
	for i := range total {
		// Non-uniform spacing so some gaps are wide and some are narrow.
		bucket := uint32(i * 3)
		if i%10 == 0 {
			bucket += 100
		}
		raw[total-1-i] = distributedtxn.IntentScope{Start: bucket, End: bucket + 1}
	}
	input := append([]distributedtxn.IntentScope(nil), raw...)
	coalesced := coalesceIntentScopes(input)
	if len(coalesced) != distributedtxn.MaxIntentScopes {
		t.Fatalf("coalesced len = %d, want %d", len(coalesced), distributedtxn.MaxIntentScopes)
	}
	if !distributedtxn.ValidateIntentScopes(coalesced, 16) {
		t.Fatalf("coalesced scopes failed canonical validation: %+v", coalesced[:min(8, len(coalesced))])
	}
	// Every original bucket must be covered by some output scope, and output
	// bounds must stay within [minStart, maxEnd).
	minStart, maxEnd := uint32(^uint32(0)), uint32(0)
	for _, s := range raw {
		if s.Start < minStart {
			minStart = s.Start
		}
		if s.End > maxEnd {
			maxEnd = s.End
		}
		covered := false
		for _, c := range coalesced {
			if c.Start <= s.Start && s.End <= c.End {
				covered = true
				break
			}
		}
		if !covered {
			t.Fatalf("input scope %+v not covered by coalesced ranges", s)
		}
	}
	if coalesced[0].Start != minStart || coalesced[len(coalesced)-1].End != maxEnd {
		t.Fatalf("covering bounds = [%d,%d), want [%d,%d)",
			coalesced[0].Start, coalesced[len(coalesced)-1].End, minStart, maxEnd)
	}

	// Verify 0 heap allocations on warm scratch slice.
	scratch := make([]distributedtxn.IntentScope, len(raw))
	allocs := testing.AllocsPerRun(20, func() {
		copy(scratch, raw)
		res := coalesceIntentScopes(scratch)
		if len(res) != distributedtxn.MaxIntentScopes {
			t.Fatalf("unexpected len %d", len(res))
		}
	})
	if allocs != 0 {
		t.Fatalf("coalesceIntentScopes covering-range allocs = %.2f, want 0", allocs)
	}
}
