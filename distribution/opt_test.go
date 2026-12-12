package distribution

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
)

func TestResolveRangeIntoAndDestinationSetIntoParity(t *testing.T) {
	for _, shardCount := range []int{1, 8, 64, 512} {
		m := manifestFromBounds(t, evenlySpacedBounds(shardCount)...)
		probes := []KeyRange{
			{Start: pt(0), End: maxKeyEnd},
			{Start: pt(0), End: kend(1)},
			{Start: pt(math.MaxUint64), End: maxKeyEnd},
			{Start: pt(1 << 60), End: kend(3 << 60)},
			{Start: pt(1 << 62), End: kend((1 << 62) + (1 << 58))},
		}
		var scratch []ShardID
		for _, r := range probes {
			want, wantOK := m.ResolveRange(r)
			got, gotOK := m.ResolveRangeInto(r, scratch[:0])
			if gotOK != wantOK || !slices.Equal(got, want) {
				t.Fatalf("shards=%d range=%+v ResolveRangeInto=%v,%v want %v,%v", shardCount, r, got, gotOK, want, wantOK)
			}
			scratch = got
		}
		// Malformed range must fail closed.
		if got, ok := m.ResolveRangeInto(KeyRange{Start: pt(10), End: kend(10)}, scratch[:0]); ok || len(got) != 0 {
			t.Fatalf("expected invalid range failure, got %v,%v", got, ok)
		}

		// DestinationSetInto parity including >32 touched shards (stack spill) and deduplication.
		ds := DestinationSet{
			Points: []KeyspacePoint{pt(math.MaxUint64), pt(0), pt(1 << 61), pt(0)},
			Ranges: []KeyRange{
				{Start: pt(1 << 60), End: kend(3 << 60)},
				{Start: pt(2 << 60), End: kend(4 << 60)},
			},
		}
		wantDS, err := m.ResolveDestinationSet(ds)
		if err != nil {
			t.Fatalf("ResolveDestinationSet: %v", err)
		}
		gotDS, err := m.ResolveDestinationSetInto(ds, scratch[:0])
		if err != nil || !slices.Equal(gotDS, wantDS) {
			t.Fatalf("shards=%d ResolveDestinationSetInto=%v,%v want %v", shardCount, gotDS, err, wantDS)
		}
		// Malformed range inside DestinationSet must fail closed.
		badDS := DestinationSet{Ranges: []KeyRange{{Start: pt(5), End: kend(3)}}}
		if _, err := m.ResolveDestinationSetInto(badDS, scratch[:0]); err == nil {
			t.Fatal("expected error for invalid DestinationSet range")
		}
	}
}

func TestDestinationSetNormalizeIntoAndConstraintDomainInto(t *testing.T) {
	ds := DestinationSet{
		Points: []KeyspacePoint{pt(500), pt(10), pt(250), pt(10), pt(200), pt(999)},
		Ranges: []KeyRange{
			{Start: pt(200), End: kend(300)},
			{Start: pt(100), End: kend(200)}, // adjacent -> merges to [100, 300)
			{Start: pt(250), End: kend(400)}, // overlapping -> merges to [100, 400)
			{Start: pt(900), End: maxKeyEnd}, // covers pt(999)
		},
	}
	origPoints := slices.Clone(ds.Points)
	origRanges := slices.Clone(ds.Ranges)

	want, err := ds.Normalize()
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	var pScratch [16]KeyspacePoint
	var rScratch [16]KeyRange
	got, err := ds.NormalizeInto(pScratch[:0], rScratch[:0])
	if err != nil {
		t.Fatalf("NormalizeInto: %v", err)
	}
	if !slices.Equal(got.Points, want.Points) || !slices.Equal(got.Ranges, want.Ranges) {
		t.Fatalf("NormalizeInto = %+v, want %+v", got, want)
	}
	// Verify receiver was not mutated.
	if !slices.Equal(ds.Points, origPoints) || !slices.Equal(ds.Ranges, origRanges) {
		t.Fatal("NormalizeInto mutated receiver")
	}

	// ConstraintBuilder.DomainInto with >16 values (exercises heapsort in sortCanonItems)
	// plus equivalent numeric spellings and duplicates.
	cb := NewConstraintBuilder()
	vals := make([]Scalar, 0, 40)
	for i := 35; i >= 0; i-- {
		vals = append(vals, mustNumber(fmt.Sprintf("%d", i)))
	}
	vals = append(vals, mustNumber("5.00"), mustNumber("5e0"), mustNumber("-0"), mustNumber("0.0"))
	if err := cb.AddMembership(vals); err != nil {
		t.Fatalf("AddMembership: %v", err)
	}
	wantDom := cb.Domain()
	var sScratch [64]Scalar
	gotDom := cb.DomainInto(sScratch[:0])
	if gotDom.Kind != wantDom.Kind || len(gotDom.Values) != len(wantDom.Values) || len(gotDom.Values) != 36 {
		t.Fatalf("DomainInto = %+v (len %d), want len 36", gotDom.Kind, len(gotDom.Values))
	}
	for i := range wantDom.Values {
		if gotDom.Values[i] != wantDom.Values[i] {
			t.Fatalf("DomainInto[%d] = %+v, want %+v", i, gotDom.Values[i], wantDom.Values[i])
		}
	}
}

func TestNativeFastPathRouterParityAndMalformedTuples(t *testing.T) {
	man := manifestFromBounds(t, evenlySpacedBounds(64)...)
	nm := NewNativeMapper(2)
	// Wrap NativeMapper in a thin custom Mapper so Router takes the generic path as an oracle.
	type wrappedMapper struct{ *NativeMapper }
	oracle := wrappedMapper{nm}

	rFast := NewRouter()
	rSlow := NewRouter()
	policy := NewRoutePolicy(AdmissionAllowScatter, RouteLimits{MaxCandidateMappings: 256, MaxTargetShards: 64})

	bigStr := strings.Repeat("tenant-large-key-", 20) // >256 bytes
	many := make([]Scalar, 24)
	for i := range many {
		many[i] = mustNumber(fmt.Sprintf("%d", 100-i))
	}

	cases := []struct {
		name string
		cons BoundConstraints
	}{
		{"single_full_key", BoundConstraints{
			{Kind: DomainFinite, Values: []Scalar{NewString("acme")}},
			{Kind: DomainFinite, Values: []Scalar{mustNumber("42.0")}},
		}},
		{"single_large_key_gt_256B", BoundConstraints{
			{Kind: DomainFinite, Values: []Scalar{NewString(bigStr)}},
			{Kind: DomainFinite, Values: []Scalar{NewString(bigStr)}},
		}},
		{"multi_in_gt_16", BoundConstraints{
			{Kind: DomainFinite, Values: []Scalar{NewString("t1"), NewString("t2"), NewString("t1")}},
			{Kind: DomainFinite, Values: many},
		}},
		{"shorter_prefix", BoundConstraints{
			{Kind: DomainFinite, Values: []Scalar{NewString("acme"), NewString("beta")}},
			{Kind: DomainUnknown},
		}},
		{"empty_domain", BoundConstraints{
			{Kind: DomainFinite, Values: []Scalar{NewString("acme")}},
			{Kind: DomainEmpty},
		}},
		{"zero_values_finite", BoundConstraints{
			{Kind: DomainFinite, Values: nil},
			{Kind: DomainFinite, Values: []Scalar{mustNumber("1")}},
		}},
		{"invalid_scalar", BoundConstraints{
			{Kind: DomainFinite, Values: []Scalar{{}}},
			{Kind: DomainFinite, Values: []Scalar{mustNumber("1")}},
		}},
	}

	var targetScratch [64]Target
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, gotErr := rFast.RouteInto(tc.cons, nm, man, policy, targetScratch[:0])
			want, wantErr := rSlow.Route(tc.cons, oracle, man, policy)
			if (gotErr != nil) != (wantErr != nil) {
				t.Fatalf("err mismatch: got %v, want %v", gotErr, wantErr)
			}
			if gotErr == nil {
				if got.Kind != want.Kind || !slices.Equal(got.Targets, want.Targets) {
					t.Fatalf("route mismatch: got (%v, %d targets) want (%v, %d targets)",
						got.Kind, len(got.Targets), want.Kind, len(want.Targets))
				}
			}
		})
	}

	// Malformed / truncated encoded tuple prefix inputs must fail closed without panicking.
	malformed := [][]byte{
		nil,
		{},
		{0x00},
		{0xff},
		{tagString},
		{tagString, 'a', 'b'},
		{tagString, 'a', 0x00},
		{tagString, 'a', 0x00, 0x01, 0x00, 0x00}, // bad escape
		{tagNumber},
		{tagNumber, 0x99},
		{tagNumber, 0x30},       // truncated exponent
		{tagNumber, 0x30, 0x81}, // truncated exponent payload
		{tagNumber, 0x30, 0x81, 0x01},
		{tagNumber, 0x30, 0x81, 0x01, 0x00}, // missing digits
	}
	for i, raw := range malformed {
		if _, _, ok := NativePointForEncodedTuplePrefix(raw, 1, DefaultVirtualBucketBits); ok {
			t.Fatalf("malformed[%d] = %x unexpectedly accepted", i, raw)
		}
	}
	// Bad arity and bucketBits bounds.
	validEnc, _ := CurrentTupleCodec.AppendScalar(nil, NewString("ok"))
	if _, _, ok := NativePointForEncodedTuplePrefix(validEnc, 0, DefaultVirtualBucketBits); ok {
		t.Fatal("arity=0 accepted")
	}
	if _, _, ok := NativePointForEncodedTuplePrefix(validEnc, KeyspaceWidth+1, DefaultVirtualBucketBits); ok {
		t.Fatal("arity=9 accepted")
	}
	if _, _, ok := NativePointForEncodedTuplePrefix(validEnc, 1, MinVirtualBucketBits-1); ok {
		t.Fatal("bucketBits below min accepted")
	}
	if _, _, ok := NativePointForEncodedTuplePrefix(validEnc, 1, MaxVirtualBucketBits+1); ok {
		t.Fatal("bucketBits above max accepted")
	}

	// DocumentPointProgram with >256B placement key must match NativeMapper.PointFor.
	prog, err := CompileDocumentPointProgram([]string{"/tenant", "/seq"}, DefaultVirtualBucketBits)
	if err != nil {
		t.Fatal(err)
	}
	longDoc := []byte(fmt.Sprintf(`{"tenant":%q,"seq":12345}`, bigStr))
	var ws DocumentPointWorkspace
	gotPt, err := prog.Point(longDoc, &ws)
	if err != nil {
		t.Fatalf("Point(longDoc): %v", err)
	}
	wantPt, err := nm.PointFor([]Scalar{NewString(bigStr), mustNumber("12345")})
	if err != nil || gotPt != wantPt {
		t.Fatalf("Point(longDoc) = %x,%v want %x", gotPt, err, wantPt)
	}
}

func BenchmarkRouteMultiKeyINInto(b *testing.B) {
	mapper := NewNativeMapper(2)
	man := manifestFromBounds(b, evenlySpacedBounds(64)...)
	cons := BoundConstraints{
		{Kind: DomainFinite, Values: []Scalar{NewString("tenant-a"), NewString("tenant-b")}},
		{Kind: DomainFinite, Values: []Scalar{
			mustNumber("10"), mustNumber("20"), mustNumber("30"), mustNumber("40"),
			mustNumber("50"), mustNumber("60"), mustNumber("70"), mustNumber("80"),
		}},
	}
	policy := NewRoutePolicy(AdmissionTargetedOnly, RouteLimits{})
	r := NewRouter()
	var targets [64]Target
	if _, err := r.RouteInto(cons, mapper, man, policy, targets[:0]); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		route, err := r.RouteInto(cons, mapper, man, policy, targets[:0])
		if err != nil {
			b.Fatal(err)
		}
		benchSinkRoute = route
	}
}

func BenchmarkResolveRangeInto_4096(b *testing.B) {
	const probes = 1024
	starts := benchProbePoints(probes)
	span := uint64(math.MaxUint64) / 8
	m := manifestFromBounds(b, evenlySpacedBounds(4096)...)
	scratch := make([]ShardID, 0, 600)
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		sv := ptVal(starts[i&(probes-1)])
		end := kend(sv + span)
		if sv+span < sv {
			end = maxKeyEnd
		}
		benchSinkShards, _ = m.ResolveRangeInto(KeyRange{Start: pt(sv), End: end}, scratch[:0])
		i++
	}
}
