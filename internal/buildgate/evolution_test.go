package buildgate

import (
	"errors"
	"testing"
)

func mustCapSet(t *testing.T, caps ...Capability) CapabilitySet {
	t.Helper()
	var set CapabilitySet
	for _, capBit := range caps {
		var ok bool
		set, ok = set.With(capBit)
		if !ok {
			t.Fatalf("capability %d out of range", capBit)
		}
	}
	return set
}

func TestCheckDiskAccess(t *testing.T) {
	baseCaps := mustCapSet(t, 0, 1, 2)
	extraCompat := mustCapSet(t, 0, 1, 2, 10, 200)
	extraROCompat := mustCapSet(t, 0, 1, 2, 70)
	extraIncompat := mustCapSet(t, 0, 1, 2, 130)

	baseManifest := FeatureManifest{
		EnvelopeVersion: FormatEnvelopeVersion,
		Compat:          baseCaps,
		ROCompat:        baseCaps,
		Incompat:        baseCaps,
		Codecs:          CodecRaw | CodecBitPacked | CodecFOR,
	}

	tests := []struct {
		name     string
		binary   FeatureManifest
		disk     FeatureManifest
		wantMode DiskAccessMode
		wantErr  error
	}{
		{
			name:     "exact match grants read-write",
			binary:   baseManifest,
			disk:     baseManifest,
			wantMode: AccessReadWrite,
		},
		{
			name: "zero features on both sides grants read-write",
			binary: FeatureManifest{
				EnvelopeVersion: FormatEnvelopeVersion,
			},
			disk: FeatureManifest{
				EnvelopeVersion: FormatEnvelopeVersion,
			},
			wantMode: AccessReadWrite,
		},
		{
			name:     "binary superset grants read-write",
			binary:   FeatureManifest{EnvelopeVersion: FormatEnvelopeVersion, Compat: extraCompat, ROCompat: extraROCompat, Incompat: extraIncompat, Codecs: AllKnownCodecs},
			disk:     baseManifest,
			wantMode: AccessReadWrite,
		},
		{
			name:     "unknown compat feature stays read-write",
			binary:   baseManifest,
			disk:     FeatureManifest{EnvelopeVersion: FormatEnvelopeVersion, Compat: extraCompat, ROCompat: baseCaps, Incompat: baseCaps, Codecs: baseManifest.Codecs},
			wantMode: AccessReadWrite,
		},
		{
			name:     "unknown ro-compat feature downgrades to read-only",
			binary:   baseManifest,
			disk:     FeatureManifest{EnvelopeVersion: FormatEnvelopeVersion, Compat: baseCaps, ROCompat: extraROCompat, Incompat: baseCaps, Codecs: baseManifest.Codecs},
			wantMode: AccessReadOnly,
		},
		{
			name:     "unknown ro-compat and compat still downgrades to read-only",
			binary:   baseManifest,
			disk:     FeatureManifest{EnvelopeVersion: FormatEnvelopeVersion, Compat: extraCompat, ROCompat: extraROCompat, Incompat: baseCaps, Codecs: baseManifest.Codecs},
			wantMode: AccessReadOnly,
		},
		{
			name:     "unknown incompat feature denies access",
			binary:   baseManifest,
			disk:     FeatureManifest{EnvelopeVersion: FormatEnvelopeVersion, Compat: baseCaps, ROCompat: baseCaps, Incompat: extraIncompat, Codecs: baseManifest.Codecs},
			wantMode: AccessDenied,
			wantErr:  ErrUnsupportedIncompatFeature,
		},
		{
			name:     "unknown codec denies access",
			binary:   baseManifest,
			disk:     FeatureManifest{EnvelopeVersion: FormatEnvelopeVersion, Compat: baseCaps, ROCompat: baseCaps, Incompat: baseCaps, Codecs: baseManifest.Codecs | CodecALP},
			wantMode: AccessDenied,
			wantErr:  ErrUnsupportedCodec,
		},
		{
			name:     "envelope version mismatch older disk denies access",
			binary:   FeatureManifest{EnvelopeVersion: FormatEnvelopeVersion + 1, Compat: extraCompat, ROCompat: extraROCompat, Incompat: extraIncompat, Codecs: AllKnownCodecs},
			disk:     baseManifest,
			wantMode: AccessDenied,
			wantErr:  ErrEnvelopeVersion,
		},
		{
			name:     "envelope version mismatch newer disk denies access",
			binary:   baseManifest,
			disk:     FeatureManifest{EnvelopeVersion: FormatEnvelopeVersion + 1, Compat: baseCaps, ROCompat: baseCaps, Incompat: baseCaps, Codecs: baseManifest.Codecs},
			wantMode: AccessDenied,
			wantErr:  ErrEnvelopeVersion,
		},
		{
			name: "precedence envelope beats incompat codec and ro-compat",
			binary: FeatureManifest{
				EnvelopeVersion: FormatEnvelopeVersion,
			},
			disk: FeatureManifest{
				EnvelopeVersion: FormatEnvelopeVersion + 2,
				ROCompat:        extraROCompat,
				Incompat:        extraIncompat,
				Codecs:          CodecFSST,
			},
			wantMode: AccessDenied,
			wantErr:  ErrEnvelopeVersion,
		},
		{
			name: "precedence incompat beats codec and ro-compat",
			binary: FeatureManifest{
				EnvelopeVersion: FormatEnvelopeVersion,
			},
			disk: FeatureManifest{
				EnvelopeVersion: FormatEnvelopeVersion,
				ROCompat:        extraROCompat,
				Incompat:        extraIncompat,
				Codecs:          CodecFSST,
			},
			wantMode: AccessDenied,
			wantErr:  ErrUnsupportedIncompatFeature,
		},
		{
			name: "precedence codec beats ro-compat",
			binary: FeatureManifest{
				EnvelopeVersion: FormatEnvelopeVersion,
			},
			disk: FeatureManifest{
				EnvelopeVersion: FormatEnvelopeVersion,
				ROCompat:        extraROCompat,
				Codecs:          CodecBtrBlocksTree,
			},
			wantMode: AccessDenied,
			wantErr:  ErrUnsupportedCodec,
		},
		{
			name: "high word ro-compat bit 255 downgrades to read-only",
			binary: FeatureManifest{
				EnvelopeVersion: FormatEnvelopeVersion,
				ROCompat:        mustCapSet(t, 63, 127, 191),
			},
			disk: FeatureManifest{
				EnvelopeVersion: FormatEnvelopeVersion,
				ROCompat:        mustCapSet(t, 63, 127, 191, 255),
			},
			wantMode: AccessReadOnly,
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			mode, err := CheckDiskAccess(tc.binary, tc.disk)
			if mode != tc.wantMode {
				t.Fatalf("mode = %v (%d), want %v (%d)", mode, mode, tc.wantMode, tc.wantMode)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestDiskAccessModeString(t *testing.T) {
	cases := []struct {
		mode DiskAccessMode
		want string
	}{
		{AccessDenied, "denied"},
		{AccessReadOnly, "read-only"},
		{AccessReadWrite, "read-write"},
		{DiskAccessMode(99), "unknown"},
	}
	for _, tc := range cases {
		if got := tc.mode.String(); got != tc.want {
			t.Errorf("DiskAccessMode(%d).String() = %q, want %q", tc.mode, got, tc.want)
		}
	}
}

func TestCodecMaskBitsAndHelpers(t *testing.T) {
	codecs := []CodecMask{
		CodecRaw,
		CodecBitPacked,
		CodecFOR,
		CodecZigZag,
		CodecDict,
		CodecFSST,
		CodecALP,
		CodecRLE,
		CodecByteSlice,
		CodecStrView16,
		CodecBtrBlocksTree,
	}

	var seen CodecMask
	for i, c := range codecs {
		if c == 0 || c&(c-1) != 0 {
			t.Fatalf("codec[%d] = %#x is not a single-bit mask", i, c)
		}
		if seen&c != 0 {
			t.Fatalf("codec[%d] = %#x overlaps an earlier bit", i, c)
		}
		seen = seen.With(c)
	}
	if seen != AllKnownCodecs {
		t.Fatalf("union of codecs = %#x, want AllKnownCodecs %#x", seen, AllKnownCodecs)
	}
	if !AllKnownCodecs.HasAll(seen) {
		t.Fatal("AllKnownCodecs should contain all defined codecs")
	}

	partial := CodecRaw.With(CodecDict).With(CodecStrView16)
	required := CodecRaw.With(CodecFSST).With(CodecStrView16)
	if partial.HasAll(required) {
		t.Fatal("partial should not satisfy CodecFSST")
	}
	if got := partial.Missing(required); got != CodecFSST {
		t.Fatalf("Missing = %#x, want CodecFSST %#x", got, CodecFSST)
	}
	if got := AllKnownCodecs.Missing(required); got != 0 {
		t.Fatalf("Missing against AllKnownCodecs = %#x, want 0", got)
	}
}

func TestCanReadWriteStripeCodec(t *testing.T) {
	supported := uint64(CodecRaw | CodecDict | CodecRLE | CodecStrView16)
	cases := []struct {
		name   string
		binary uint64
		stripe uint64
		want   bool
	}{
		{"single supported", supported, uint64(CodecDict), true},
		{"composite supported", supported, uint64(CodecRaw | CodecRLE), true},
		{"single unsupported", supported, uint64(CodecALP), false},
		{"composite partially unsupported", supported, uint64(CodecDict | CodecBtrBlocksTree), false},
		{"zero stripe mask", 0, 0, true},
		{"empty binary rejects codec", 0, uint64(CodecRaw), false},
		{"high unknown bit 63", supported, uint64(1) << 63, false},
		{"high supported bit 63", uint64(1) << 63, uint64(1) << 63, true},
	}
	for _, tc := range cases {
		if got := CanReadWriteStripeCodec(tc.binary, tc.stripe); got != tc.want {
			t.Errorf("%s: CanReadWriteStripeCodec(%#x, %#x) = %v, want %v", tc.name, tc.binary, tc.stripe, got, tc.want)
		}
	}
}

func TestRollingClusterUpgradeNegotiator(t *testing.T) {
	v1Caps := mustCapSet(t, CapabilityRaftTransport, CapabilityGatewayShardTransport)
	v2Caps := mustCapSet(t, CapabilityRaftTransport, CapabilityGatewayShardTransport, 2, 65)
	v3Caps := mustCapSet(t, CapabilityRaftTransport, CapabilityGatewayShardTransport, 2, 65, 192)

	v1 := Profile{Provided: v1Caps}
	v2 := Profile{Provided: v2Caps}
	v3 := Profile{Provided: v3Caps}

	// Empty cluster.
	if got := ClusterCommonProvided(nil); got != (CapabilitySet{}) {
		t.Fatalf("empty ClusterCommonProvided = %v, want empty", got)
	}
	if CanActivateFeature(nil, 2) {
		t.Fatal("empty cluster must not activate any feature")
	}
	if got := NextActivatableFeatures(nil, CapabilitySet{}); got != (CapabilitySet{}) {
		t.Fatalf("empty NextActivatableFeatures = %v, want empty", got)
	}

	// Single-peer cluster.
	if got := ClusterCommonProvided([]Profile{v2}); got != v2Caps {
		t.Fatalf("single peer common = %v, want %v", got, v2Caps)
	}
	if !CanActivateFeature([]Profile{v2}, 65) {
		t.Fatal("single v2 peer should activate feature 65")
	}
	if CanActivateFeature([]Profile{v2}, 192) {
		t.Fatal("single v2 peer must not activate feature 192")
	}
	if CanActivateFeature([]Profile{v2}, CapabilityCount) {
		t.Fatal("out-of-range capability must never activate")
	}

	// Step 1: 3-node v1 cluster.
	cluster := []Profile{v1, v1, v1}
	if got := NextActivatableFeatures(cluster, v1Caps); got != (CapabilitySet{}) {
		t.Fatalf("uniform v1 cluster next = %v, want empty", got)
	}

	// Step 2: 2 of 3 peers upgraded to v2; last v1 peer blocks activation.
	cluster[0] = v2
	cluster[1] = v2
	if got := ClusterCommonProvided(cluster); got != v1Caps {
		t.Fatalf("mixed v2/v2/v1 common = %v, want %v", got, v1Caps)
	}
	if CanActivateFeature(cluster, 2) || CanActivateFeature(cluster, 65) {
		t.Fatal("mixed v2/v2/v1 cluster must block v2 feature activation")
	}
	if got := NextActivatableFeatures(cluster, v1Caps); got != (CapabilitySet{}) {
		t.Fatalf("mixed v2/v2/v1 next = %v, want empty", got)
	}

	// Step 3: last peer upgrades to v2; v2 features become activatable.
	cluster[2] = v2
	if got := ClusterCommonProvided(cluster); got != v2Caps {
		t.Fatalf("uniform v2 common = %v, want %v", got, v2Caps)
	}
	if !CanActivateFeature(cluster, 2) || !CanActivateFeature(cluster, 65) {
		t.Fatal("uniform v2 cluster should allow v2 feature activation")
	}
	wantV2Delta := mustCapSet(t, 2, 65)
	if got := NextActivatableFeatures(cluster, v1Caps); got != wantV2Delta {
		t.Fatalf("uniform v2 next = %v, want %v", got, wantV2Delta)
	}
	if got := NextActivatableFeatures(cluster, v2Caps); got != (CapabilitySet{}) {
		t.Fatalf("after activation next = %v, want empty", got)
	}

	// Multi-version cluster with v3 peer still bounded by v2 peers.
	cluster[0] = v3
	if CanActivateFeature(cluster, 192) {
		t.Fatal("v3/v2/v2 cluster must block feature 192")
	}
	if got := NextActivatableFeatures(cluster, v2Caps); got != (CapabilitySet{}) {
		t.Fatalf("v3/v2/v2 next = %v, want empty", got)
	}

	// Disjoint peer forces early exit to empty set.
	disjoint := []Profile{v2, {Provided: mustCapSet(t, 200)}, v3}
	if got := ClusterCommonProvided(disjoint); got != (CapabilitySet{}) {
		t.Fatalf("disjoint cluster common = %v, want empty", got)
	}
}

func TestEvolutionZeroAllocs(t *testing.T) {
	capsA := mustCapSet(t, 0, 1, 2, 65)
	capsB := mustCapSet(t, 0, 1, 2, 65, 130)
	bin := FeatureManifest{
		EnvelopeVersion: FormatEnvelopeVersion,
		Compat:          capsB,
		ROCompat:        capsB,
		Incompat:        capsB,
		Codecs:          AllKnownCodecs,
	}
	diskRW := FeatureManifest{
		EnvelopeVersion: FormatEnvelopeVersion,
		Compat:          capsB,
		ROCompat:        capsA,
		Incompat:        capsA,
		Codecs:          CodecRaw | CodecFSST,
	}
	diskRO := FeatureManifest{
		EnvelopeVersion: FormatEnvelopeVersion,
		ROCompat:        mustCapSet(t, 250),
	}
	diskDenied := FeatureManifest{
		EnvelopeVersion: FormatEnvelopeVersion,
		Incompat:        mustCapSet(t, 251),
	}
	peers := []Profile{
		{Provided: capsB},
		{Provided: capsA},
		{Provided: capsB},
	}

	check := func(name string, fn func()) {
		t.Helper()
		allocs := testing.AllocsPerRun(100, fn)
		if allocs != 0 {
			t.Errorf("%s allocated %v allocs/run, want 0", name, allocs)
		}
	}

	var mode DiskAccessMode
	var err error
	var ok bool
	var set CapabilitySet

	check("CheckDiskAccess(RW)", func() {
		mode, err = CheckDiskAccess(bin, diskRW)
	})
	check("CheckDiskAccess(RO)", func() {
		mode, err = CheckDiskAccess(bin, diskRO)
	})
	check("CheckDiskAccess(Denied)", func() {
		mode, err = CheckDiskAccess(bin, diskDenied)
	})
	check("CanReadWriteStripeCodec", func() {
		ok = CanReadWriteStripeCodec(uint64(AllKnownCodecs), uint64(CodecDict|CodecALP))
	})
	check("ClusterCommonProvided", func() {
		set = ClusterCommonProvided(peers)
	})
	check("CanActivateFeature", func() {
		ok = CanActivateFeature(peers, 65)
	})
	check("NextActivatableFeatures", func() {
		set = NextActivatableFeatures(peers, mustCapSet(t, 0, 1))
	})

	_, _, _, _ = mode, err, ok, set
}
