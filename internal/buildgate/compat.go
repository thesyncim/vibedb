package buildgate

import (
	"encoding/hex"
	"errors"
	"fmt"
)

// ErrUntrustedGrammarBridge is returned when opt-in mixed-minor grammar bridge
// negotiation encounters a remote grammar pair that is not in the caller's
// explicitly trusted bridge set.
var ErrUntrustedGrammarBridge = errors.New("buildgate: remote grammar not admitted by bridge policy")

// Hex formats id as a canonical 32-character lowercase hexadecimal string.
func (id GrammarID) Hex() string {
	return hex.EncodeToString(id[:])
}

// ParseGrammarID parses a 32-character canonical lowercase hexadecimal
// GrammarID and rejects zero or non-canonical encodings.
func ParseGrammarID(raw string) (GrammarID, error) {
	if len(raw) != len(GrammarID{})*2 {
		return GrammarID{}, fmt.Errorf("%w: invalid grammar hex length %d", ErrInvalidProfile, len(raw))
	}
	var id GrammarID
	if _, err := hex.Decode(id[:], []byte(raw)); err != nil {
		return GrammarID{}, fmt.Errorf("%w: invalid grammar hex: %v", ErrInvalidProfile, err)
	}
	if !id.Valid() || id.Hex() != raw {
		return GrammarID{}, fmt.Errorf("%w: non-canonical or zero grammar id", ErrInvalidProfile)
	}
	return id, nil
}

// CompatibilityMode describes how a peer compatibility check succeeded or failed.
type CompatibilityMode string

const (
	ModeStrictExact          CompatibilityMode = "strict_exact"
	ModeTrustedGrammarBridge CompatibilityMode = "trusted_grammar_bridge"
)

// CompatibilityDiagnostic reports structured mismatch details for peer
// compatibility checks without altering the zero-allocation CheckCompatibility
// fast path.
type CompatibilityDiagnostic struct {
	Compatible         bool
	Mode               CompatibilityMode
	ExactWireMatch     bool
	ExactDiskMatch     bool
	LocalWireGrammar   GrammarID
	RemoteWireGrammar  GrammarID
	LocalDiskGrammar   GrammarID
	RemoteDiskGrammar  GrammarID
	AgreedCapabilities CapabilitySet
	MissingByLocal     CapabilitySet
	MissingByRemote    CapabilitySet
	Reason             string
}

// TrustedGrammarPair authorizes one exact remote (WireGrammar, DiskGrammar)
// pair during an opt-in mixed-minor rolling upgrade bridge.
type TrustedGrammarPair struct {
	WireGrammar GrammarID
	DiskGrammar GrammarID
}

// Valid reports whether both grammar identities are non-zero.
func (p TrustedGrammarPair) Valid() bool {
	return p.WireGrammar.Valid() && p.DiskGrammar.Valid()
}

// GrammarBridgePolicy configures opt-in mixed-minor grammar admission.
// Its zero value enforces strict exact-digest matching identical to
// CheckCompatibility.
type GrammarBridgePolicy struct {
	AllowMixedMinor bool
	TrustedGrammars []TrustedGrammarPair
}

func missingCapabilities(provided, required CapabilitySet) (missing CapabilitySet) {
	for i := range provided {
		missing[i] = required[i] &^ provided[i]
	}
	return missing
}

func (set CapabilitySet) empty() bool {
	for _, w := range set {
		if w != 0 {
			return false
		}
	}
	return true
}

// DiagnoseCompatibility runs the strict exact-digest CheckCompatibility check
// and returns a structured CompatibilityDiagnostic explaining any mismatch.
func DiagnoseCompatibility(local, remote Profile) (CompatibilityDiagnostic, error) {
	diag := CompatibilityDiagnostic{
		Mode:              ModeStrictExact,
		ExactWireMatch:    local.WireGrammar == remote.WireGrammar,
		ExactDiskMatch:    local.DiskGrammar == remote.DiskGrammar,
		LocalWireGrammar:  local.WireGrammar,
		RemoteWireGrammar: remote.WireGrammar,
		LocalDiskGrammar:  local.DiskGrammar,
		RemoteDiskGrammar: remote.DiskGrammar,
		MissingByLocal:    missingCapabilities(local.Provided, remote.Required),
		MissingByRemote:   missingCapabilities(remote.Provided, local.Required),
	}
	if !local.Valid() {
		diag.Reason = "local buildgate profile is invalid"
		return diag, ErrInvalidProfile
	}
	if !remote.Valid() {
		diag.Reason = "remote buildgate profile is invalid"
		return diag, ErrInvalidProfile
	}
	if !diag.ExactWireMatch {
		diag.Reason = fmt.Sprintf("wire grammar mismatch: local=%s remote=%s",
			local.WireGrammar.Hex(), remote.WireGrammar.Hex())
		return diag, ErrWireGrammar
	}
	if !diag.ExactDiskMatch {
		diag.Reason = fmt.Sprintf("disk grammar mismatch: local=%s remote=%s",
			local.DiskGrammar.Hex(), remote.DiskGrammar.Hex())
		return diag, ErrDiskGrammar
	}
	if !diag.MissingByRemote.empty() || !diag.MissingByLocal.empty() {
		diag.Reason = "required capabilities not mutually satisfied"
		return diag, ErrRequiredCapabilities
	}
	diag.Compatible = true
	diag.AgreedCapabilities = local.Provided.Intersect(remote.Provided)
	diag.Reason = "exact grammar and capability match"
	return diag, nil
}

// CheckCompatibilityWithBridge evaluates peer compatibility under an opt-in
// GrammarBridgePolicy. When policy.AllowMixedMinor is false, it is strictly
// equivalent to DiagnoseCompatibility (fail-closed exact match). When true:
//   - Exact grammar matches still succeed immediately in ModeStrictExact.
//   - Differing grammars require mutual satisfaction of Required capabilities
//     AND (when TrustedGrammars is non-empty) an explicit match on
//     (remote.WireGrammar, remote.DiskGrammar).
func CheckCompatibilityWithBridge(local, remote Profile, policy GrammarBridgePolicy) (CompatibilityDiagnostic, error) {
	diag, err := DiagnoseCompatibility(local, remote)
	if err == nil || !policy.AllowMixedMinor {
		return diag, err
	}
	if errors.Is(err, ErrInvalidProfile) || errors.Is(err, ErrRequiredCapabilities) {
		return diag, err
	}
	// Grammar differed; verify mutual required capabilities before bridging.
	if !diag.MissingByRemote.empty() || !diag.MissingByLocal.empty() {
		diag.Reason = "required capabilities not mutually satisfied under mixed-minor bridge"
		return diag, ErrRequiredCapabilities
	}
	if len(policy.TrustedGrammars) > 0 {
		admitted := false
		for _, pair := range policy.TrustedGrammars {
			if pair.Valid() && pair.WireGrammar == remote.WireGrammar && pair.DiskGrammar == remote.DiskGrammar {
				admitted = true
				break
			}
		}
		if !admitted {
			diag.Mode = ModeTrustedGrammarBridge
			diag.Reason = fmt.Sprintf("remote grammar wire=%s disk=%s not in trusted bridge set",
				remote.WireGrammar.Hex(), remote.DiskGrammar.Hex())
			return diag, ErrUntrustedGrammarBridge
		}
	}
	diag.Compatible = true
	diag.Mode = ModeTrustedGrammarBridge
	diag.AgreedCapabilities = local.Provided.Intersect(remote.Provided)
	diag.Reason = "admitted via opt-in mixed-minor grammar bridge"
	return diag, nil
}
