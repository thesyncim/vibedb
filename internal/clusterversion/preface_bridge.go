package clusterversion

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/buildgate"
)

// PeerPrefaceEndpoint pairs a node's buildgate Profile (exact wire/disk
// grammar digests and capabilities) with its clusterversion NodeVersion window.
type PeerPrefaceEndpoint struct {
	NodeID  string            `json:"node_id,omitempty"`
	BuildID string            `json:"build_id,omitempty"`
	Profile buildgate.Profile `json:"profile"`
	Version NodeVersion       `json:"version"`
}

// TrustedGrammarWindow binds one expected peer binary Version to its exact
// expected (WireGrammar, DiskGrammar) digests during a mixed-minor upgrade.
type TrustedGrammarWindow struct {
	Version     Version             `json:"version"`
	WireGrammar buildgate.GrammarID `json:"wire_grammar"`
	DiskGrammar buildgate.GrammarID `json:"disk_grammar"`
}

// VersionWindowPolicy configures how NegotiatePrefaceWithPolicy evaluates a
// peer preface against the cluster's ActiveVersion.
//
// When AllowMixedMinor is false (the strict default), exact buildgate wire and
// disk grammar equality is required in addition to version-window validation.
// When AllowMixedMinor is true, peers within an adjacent same-major N <-> N+1
// minor window that both support ActiveVersion and mutually satisfy required
// capabilities may bridge across differing grammar digests (optionally pinned
// to TrustedPeerGrammars).
type VersionWindowPolicy struct {
	ActiveVersion       Version                `json:"active_version"`
	AllowMixedMinor     bool                   `json:"allow_mixed_minor"`
	TrustedPeerGrammars []TrustedGrammarWindow `json:"trusted_peer_grammars,omitempty"`
}

// PrefaceNegotiationResult captures the structured outcome and mismatch
// diagnostics of NegotiatePreface / NegotiatePrefaceWithPolicy.
type PrefaceNegotiationResult struct {
	Compatible         bool                              `json:"compatible"`
	ExactDigestMatch   bool                              `json:"exact_digest_match"`
	MixedMinorBridged  bool                              `json:"mixed_minor_bridged"`
	ActiveVersion      Version                           `json:"active_version"`
	NegotiatedWindow   NegotiatedWindow                  `json:"negotiated_window"`
	AgreedCapabilities buildgate.CapabilitySet           `json:"agreed_capabilities"`
	Diagnostic         buildgate.CompatibilityDiagnostic `json:"diagnostic"`
	MismatchCode       string                            `json:"mismatch_code,omitempty"`
	MismatchDetail     string                            `json:"mismatch_detail,omitempty"`
}

// NegotiatePreface validates a local/remote peer preface handshake against
// activeVersion. When allowMixedMinor is false, strict exact buildgate grammar
// equality is enforced. When allowMixedMinor is true, adjacent same-major
// N <-> N+1 minor binaries that both support activeVersion and satisfy mutual
// required capabilities are admitted with structured bridge diagnostics.
func NegotiatePreface(
	local, remote PeerPrefaceEndpoint,
	activeVersion Version,
	allowMixedMinor bool,
) (PrefaceNegotiationResult, error) {
	return NegotiatePrefaceWithPolicy(local, remote, VersionWindowPolicy{
		ActiveVersion:   activeVersion,
		AllowMixedMinor: allowMixedMinor,
	})
}

// NegotiatePrefaceWithPolicy evaluates a local/remote peer preface handshake
// under an explicit VersionWindowPolicy.
func NegotiatePrefaceWithPolicy(
	local, remote PeerPrefaceEndpoint,
	policy VersionWindowPolicy,
) (PrefaceNegotiationResult, error) {
	res := PrefaceNegotiationResult{
		ActiveVersion: policy.ActiveVersion,
	}
	if !policy.ActiveVersion.Valid() {
		res.MismatchCode = "invalid_active_version"
		res.MismatchDetail = "active cluster version is zero or invalid"
		return res, fmt.Errorf("%w: %s", ErrInvalidVersion, res.MismatchDetail)
	}
	if !local.Version.Valid() {
		res.MismatchCode = "invalid_local_version"
		res.MismatchDetail = "local node version window is invalid"
		return res, fmt.Errorf("%w: %s", ErrInvalidVersion, res.MismatchDetail)
	}
	if !remote.Version.Valid() {
		res.MismatchCode = "invalid_remote_version"
		res.MismatchDetail = "remote node version window is invalid"
		return res, fmt.Errorf("%w: %s", ErrInvalidVersion, res.MismatchDetail)
	}

	// Enforce version-window membership and downgrade fencing for both sides.
	if err := checkEndpointSupportsActive("local", local.Version, policy.ActiveVersion, &res); err != nil {
		return res, err
	}
	if err := checkEndpointSupportsActive("remote", remote.Version, policy.ActiveVersion, &res); err != nil {
		return res, err
	}

	win, err := Negotiate([]NodeVersion{local.Version, remote.Version})
	if err != nil {
		res.MismatchCode = "disjoint_version_window"
		res.MismatchDetail = err.Error()
		return res, err
	}
	res.NegotiatedWindow = win
	if policy.ActiveVersion.Compare(win.MinCommon) < 0 || policy.ActiveVersion.Compare(win.MaxCommon) > 0 {
		res.MismatchCode = "active_outside_common_window"
		res.MismatchDetail = fmt.Sprintf("active %s outside negotiated window [%s, %s]",
			policy.ActiveVersion, win.MinCommon, win.MaxCommon)
		return res, fmt.Errorf("%w: %s", ErrPeerOutOfWindow, res.MismatchDetail)
	}

	// First evaluate strict exact buildgate compatibility.
	strictDiag, strictErr := buildgate.DiagnoseCompatibility(local.Profile, remote.Profile)
	res.Diagnostic = strictDiag
	if strictErr == nil {
		res.Compatible = true
		res.ExactDigestMatch = true
		res.AgreedCapabilities = strictDiag.AgreedCapabilities
		return res, nil
	}

	// Invalid profiles and missing required capabilities always fail closed.
	if errors.Is(strictErr, buildgate.ErrInvalidProfile) {
		res.MismatchCode = "invalid_buildgate_profile"
		res.MismatchDetail = strictDiag.Reason
		return res, strictErr
	}
	if errors.Is(strictErr, buildgate.ErrRequiredCapabilities) {
		res.MismatchCode = "missing_required_capabilities"
		res.MismatchDetail = strictDiag.Reason
		return res, strictErr
	}

	// Grammar digests differed. Strict mode fails closed immediately.
	if !policy.AllowMixedMinor {
		if errors.Is(strictErr, buildgate.ErrWireGrammar) {
			res.MismatchCode = "wire_grammar_mismatch"
		} else {
			res.MismatchCode = "disk_grammar_mismatch"
		}
		res.MismatchDetail = strictDiag.Reason
		return res, strictErr
	}

	// Mixed-minor bridge only permits same-major, adjacent minor (|delta| <= 1).
	if !sameMajorAdjacentMinor(local.Version.BinaryVersion, remote.Version.BinaryVersion) {
		res.MismatchCode = "mixed_minor_window_exceeded"
		res.MismatchDetail = fmt.Sprintf("binaries local=%s remote=%s are not within same-major N<->N+1 minor window",
			local.Version.BinaryVersion, remote.Version.BinaryVersion)
		return res, fmt.Errorf("%w: %s", ErrVersionSkip, res.MismatchDetail)
	}

	// Build optional trusted grammar allowlist filtered for remote's binary version.
	bridgePolicy := buildgate.GrammarBridgePolicy{AllowMixedMinor: true}
	if len(policy.TrustedPeerGrammars) > 0 {
		matchedAnyForVersion := false
		for _, tg := range policy.TrustedPeerGrammars {
			if tg.Version == remote.Version.BinaryVersion {
				matchedAnyForVersion = true
				bridgePolicy.TrustedGrammars = append(bridgePolicy.TrustedGrammars, buildgate.TrustedGrammarPair{
					WireGrammar: tg.WireGrammar,
					DiskGrammar: tg.DiskGrammar,
				})
			}
		}
		if !matchedAnyForVersion {
			res.MismatchCode = "untrusted_peer_grammar"
			res.MismatchDetail = fmt.Sprintf("no trusted grammar entry registered for peer binary version %s",
				remote.Version.BinaryVersion)
			return res, fmt.Errorf("%w: %s", buildgate.ErrUntrustedGrammarBridge, res.MismatchDetail)
		}
	}

	bridgeDiag, bridgeErr := buildgate.CheckCompatibilityWithBridge(local.Profile, remote.Profile, bridgePolicy)
	res.Diagnostic = bridgeDiag
	if bridgeErr != nil {
		switch {
		case errors.Is(bridgeErr, buildgate.ErrRequiredCapabilities):
			res.MismatchCode = "missing_required_capabilities"
		case errors.Is(bridgeErr, buildgate.ErrUntrustedGrammarBridge):
			res.MismatchCode = "untrusted_peer_grammar"
		default:
			res.MismatchCode = "bridge_rejected"
		}
		res.MismatchDetail = bridgeDiag.Reason
		return res, bridgeErr
	}

	res.Compatible = true
	res.MixedMinorBridged = true
	res.AgreedCapabilities = bridgeDiag.AgreedCapabilities
	return res, nil
}

func checkEndpointSupportsActive(side string, nv NodeVersion, active Version, res *PrefaceNegotiationResult) error {
	if nv.MaxSupported.Compare(active) < 0 {
		res.MismatchCode = "version_downgrade_fenced"
		res.MismatchDetail = fmt.Sprintf("%s max version %s is fenced below active cluster version %s",
			side, nv.MaxSupported, active)
		return fmt.Errorf("%w: %w: %s", ErrPeerOutOfWindow, ErrVersionDowngrade, res.MismatchDetail)
	}
	if nv.MinSupported.Compare(active) > 0 {
		res.MismatchCode = "peer_out_of_window"
		res.MismatchDetail = fmt.Sprintf("%s min version %s exceeds active cluster version %s",
			side, nv.MinSupported, active)
		return fmt.Errorf("%w: %s", ErrPeerOutOfWindow, res.MismatchDetail)
	}
	if !IsAdjacentUpgradeStep(active, nv.BinaryVersion) {
		res.MismatchCode = "version_skip_rejected"
		res.MismatchDetail = fmt.Sprintf("%s binary %s skips beyond N+1 from active %s",
			side, nv.BinaryVersion, active)
		return fmt.Errorf("%w: %s", ErrVersionSkip, res.MismatchDetail)
	}
	return nil
}

func sameMajorAdjacentMinor(a, b Version) bool {
	if a.Major != b.Major {
		return false
	}
	if a.Minor >= b.Minor {
		return a.Minor-b.Minor <= 1
	}
	return b.Minor-a.Minor <= 1
}
