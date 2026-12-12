package clusterversion

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/buildgate"
)

func TestNegotiatePrefaceStrictAndMixedMinor(t *testing.T) {
	baseProfile := buildgate.CurrentProfile()
	v10Profile := baseProfile
	v10Profile.WireGrammar[0] ^= 0x01
	v10Profile.DiskGrammar[0] ^= 0x02

	nodeV11 := PeerPrefaceEndpoint{
		NodeID:  "node-v11",
		BuildID: "vibedb-1.1",
		Profile: baseProfile,
		Version: NodeVersion{MinSupported: V1_0, MaxSupported: V1_1, BinaryVersion: V1_1},
	}
	nodeV10 := PeerPrefaceEndpoint{
		NodeID:  "node-v10",
		BuildID: "vibedb-1.0",
		Profile: v10Profile,
		Version: NodeVersion{MinSupported: V1_0, MaxSupported: V1_0, BinaryVersion: V1_0},
	}

	// 1. Exact digest match succeeds in strict mode (allowMixedMinor=false).
	res, err := NegotiatePreface(nodeV11, nodeV11, V1_1, false)
	if err != nil || !res.Compatible || !res.ExactDigestMatch || res.MixedMinorBridged {
		t.Fatalf("exact strict match = (%+v, %v)", res, err)
	}

	// 2. Different wire/disk digest rejected in strict mode with clear mismatch code.
	res, err = NegotiatePreface(nodeV11, nodeV10, V1_0, false)
	if !errors.Is(err, buildgate.ErrWireGrammar) || res.Compatible || res.MismatchCode != "wire_grammar_mismatch" {
		t.Fatalf("strict differing wire = (%+v, %v), want ErrWireGrammar", res, err)
	}

	diskOnlyDiff := nodeV10
	diskOnlyDiff.Profile.WireGrammar = baseProfile.WireGrammar
	res, err = NegotiatePreface(nodeV11, diskOnlyDiff, V1_0, false)
	if !errors.Is(err, buildgate.ErrDiskGrammar) || res.Compatible || res.MismatchCode != "disk_grammar_mismatch" {
		t.Fatalf("strict differing disk = (%+v, %v), want ErrDiskGrammar", res, err)
	}

	// 3. Opt-in mixed-minor bridge admits adjacent 1.0 <-> 1.1 when active=1.0.
	res, err = NegotiatePreface(nodeV11, nodeV10, V1_0, true)
	if err != nil || !res.Compatible || res.ExactDigestMatch || !res.MixedMinorBridged {
		t.Fatalf("mixed minor bridge = (%+v, %v)", res, err)
	}
	if res.NegotiatedWindow.MinCommon != V1_0 || res.NegotiatedWindow.MaxCommon != V1_0 {
		t.Fatalf("unexpected mixed negotiated window: %+v", res.NegotiatedWindow)
	}

	// 4. After cluster finalizes active=1.1, stale v1.0 peer is FENCED even with allowMixedMinor=true!
	res, err = NegotiatePreface(nodeV11, nodeV10, V1_1, true)
	if !errors.Is(err, ErrVersionDowngrade) || !errors.Is(err, ErrPeerOutOfWindow) || res.Compatible || res.MismatchCode != "version_downgrade_fenced" {
		t.Fatalf("stale v1.0 after finalize = (%+v, %v), want downgrade fence", res, err)
	}

	// 5. Missing required capability is rejected even with allowMixedMinor=true.
	missingCap := nodeV10
	missingCap.Profile.Provided, _ = missingCap.Profile.Provided.With(200)
	missingCap.Profile.Required, _ = missingCap.Profile.Required.With(200)
	res, err = NegotiatePreface(nodeV11, missingCap, V1_0, true)
	if !errors.Is(err, buildgate.ErrRequiredCapabilities) || res.Compatible || res.MismatchCode != "missing_required_capabilities" {
		t.Fatalf("missing capability in mixed bridge = (%+v, %v)", res, err)
	}

	// 6. Skipped minor (1.0 <-> 1.2) fails closed even with allowMixedMinor=true.
	nodeV12 := PeerPrefaceEndpoint{
		NodeID:  "node-v12",
		Profile: v10Profile,
		Version: NodeVersion{MinSupported: V1_0, MaxSupported: Version{1, 2}, BinaryVersion: Version{1, 2}},
	}
	res, err = NegotiatePreface(nodeV10, nodeV12, V1_0, true)
	if !errors.Is(err, ErrVersionSkip) || res.Compatible {
		t.Fatalf("version skip 1.0<->1.2 = (%+v, %v), want ErrVersionSkip", res, err)
	}

	// 7. TrustedPeerGrammars policy rejects unlisted digests and admits pinned digests.
	roguePolicy := VersionWindowPolicy{
		ActiveVersion:   V1_0,
		AllowMixedMinor: true,
		TrustedPeerGrammars: []TrustedGrammarWindow{
			{Version: V1_0, WireGrammar: baseProfile.WireGrammar, DiskGrammar: baseProfile.DiskGrammar},
		},
	}
	res, err = NegotiatePrefaceWithPolicy(nodeV11, nodeV10, roguePolicy)
	if !errors.Is(err, buildgate.ErrUntrustedGrammarBridge) || res.Compatible || res.MismatchCode != "untrusted_peer_grammar" {
		t.Fatalf("untrusted grammar in policy = (%+v, %v)", res, err)
	}

	trustedPolicy := VersionWindowPolicy{
		ActiveVersion:   V1_0,
		AllowMixedMinor: true,
		TrustedPeerGrammars: []TrustedGrammarWindow{
			{Version: V1_0, WireGrammar: v10Profile.WireGrammar, DiskGrammar: v10Profile.DiskGrammar},
		},
	}
	res, err = NegotiatePrefaceWithPolicy(nodeV11, nodeV10, trustedPolicy)
	if err != nil || !res.Compatible || !res.MixedMinorBridged {
		t.Fatalf("trusted grammar policy = (%+v, %v)", res, err)
	}
}
