package buildgate

import (
	"errors"
	"strings"
	"testing"
)

func TestGrammarIDHexRoundTripAndValidation(t *testing.T) {
	id := CurrentProfile().WireGrammar
	hexStr := id.Hex()
	if len(hexStr) != len(GrammarID{})*2 {
		t.Fatalf("Hex length = %d, want %d", len(hexStr), len(GrammarID{})*2)
	}
	parsed, err := ParseGrammarID(hexStr)
	if err != nil || parsed != id {
		t.Fatalf("ParseGrammarID(%q) = (%v, %v), want %v", hexStr, parsed, err, id)
	}

	for _, bad := range []string{
		"",
		"deadbeef",
		strings.Repeat("0", 32),
		strings.ToUpper(hexStr),
		strings.Repeat("z", 32),
	} {
		if _, err := ParseGrammarID(bad); !errors.Is(err, ErrInvalidProfile) {
			t.Fatalf("ParseGrammarID(%q) = %v, want ErrInvalidProfile", bad, err)
		}
	}
}

func TestDiagnoseCompatibility(t *testing.T) {
	local := testProfile()
	remote := local
	remote.Provided = testCapabilities(0, 64, 200)
	remote.Required = testCapabilities(0)

	diag, err := DiagnoseCompatibility(local, remote)
	if err != nil || !diag.Compatible || diag.Mode != ModeStrictExact || !diag.ExactWireMatch || !diag.ExactDiskMatch {
		t.Fatalf("exact match diag = (%+v, %v)", diag, err)
	}
	if !diag.AgreedCapabilities.Has(0) || !diag.AgreedCapabilities.Has(64) {
		t.Fatalf("agreed capabilities missing expected bits: %+v", diag.AgreedCapabilities)
	}

	wireDiff := remote
	wireDiff.WireGrammar = testGrammar(99)
	diag, err = DiagnoseCompatibility(local, wireDiff)
	if !errors.Is(err, ErrWireGrammar) || diag.Compatible || diag.ExactWireMatch || !diag.ExactDiskMatch {
		t.Fatalf("wire mismatch diag = (%+v, %v)", diag, err)
	}

	diskDiff := remote
	diskDiff.DiskGrammar = testGrammar(88)
	diag, err = DiagnoseCompatibility(local, diskDiff)
	if !errors.Is(err, ErrDiskGrammar) || diag.Compatible || !diag.ExactWireMatch || diag.ExactDiskMatch {
		t.Fatalf("disk mismatch diag = (%+v, %v)", diag, err)
	}

	capDiff := remote
	capDiff.Required = testCapabilities(200)
	diag, err = DiagnoseCompatibility(local, capDiff)
	if !errors.Is(err, ErrRequiredCapabilities) || diag.Compatible || !diag.MissingByLocal.Has(200) {
		t.Fatalf("capability mismatch diag = (%+v, %v)", diag, err)
	}
}

func TestCheckCompatibilityWithBridge(t *testing.T) {
	local := testProfile()
	remote := local
	remote.WireGrammar = testGrammar(77)
	remote.DiskGrammar = testGrammar(88)

	// Default zero policy enforces strict exact match.
	if diag, err := CheckCompatibilityWithBridge(local, remote, GrammarBridgePolicy{}); !errors.Is(err, ErrWireGrammar) || diag.Compatible {
		t.Fatalf("zero policy accepted differing grammar: (%+v, %v)", diag, err)
	}

	// Opt-in bridge without allowlist succeeds when required capabilities are satisfied.
	diag, err := CheckCompatibilityWithBridge(local, remote, GrammarBridgePolicy{AllowMixedMinor: true})
	if err != nil || !diag.Compatible || diag.Mode != ModeTrustedGrammarBridge {
		t.Fatalf("open bridge failed: (%+v, %v)", diag, err)
	}

	// Opt-in bridge MUST still reject missing required capabilities.
	missingCap := remote
	missingCap.Provided, _ = missingCap.Provided.With(200)
	missingCap.Required, _ = missingCap.Required.With(200)
	if diag, err := CheckCompatibilityWithBridge(local, missingCap, GrammarBridgePolicy{AllowMixedMinor: true}); !errors.Is(err, ErrRequiredCapabilities) || diag.Compatible {
		t.Fatalf("bridge bypassed required capability: (%+v, %v)", diag, err)
	}

	// Opt-in bridge with TrustedGrammars allowlist rejects unlisted grammars.
	wrongTrusted := GrammarBridgePolicy{
		AllowMixedMinor: true,
		TrustedGrammars: []TrustedGrammarPair{
			{WireGrammar: testGrammar(11), DiskGrammar: testGrammar(22)},
		},
	}
	if diag, err := CheckCompatibilityWithBridge(local, remote, wrongTrusted); !errors.Is(err, ErrUntrustedGrammarBridge) || diag.Compatible {
		t.Fatalf("unlisted grammar admitted: (%+v, %v)", diag, err)
	}

	// Listed trusted grammar pair succeeds.
	rightTrusted := GrammarBridgePolicy{
		AllowMixedMinor: true,
		TrustedGrammars: []TrustedGrammarPair{
			{WireGrammar: remote.WireGrammar, DiskGrammar: remote.DiskGrammar},
		},
	}
	diag, err = CheckCompatibilityWithBridge(local, remote, rightTrusted)
	if err != nil || !diag.Compatible || diag.Mode != ModeTrustedGrammarBridge {
		t.Fatalf("trusted grammar rejected: (%+v, %v)", diag, err)
	}
}
