package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/buildgate"
	"github.com/thesyncim/vibedb/internal/clusterversion"
	"github.com/thesyncim/vibedb/internal/gatewayruntime"
)

type livePeerVersionReport struct {
	WireGrammarDigest string `json:"wire_grammar_digest,omitempty"`
	DiskGrammarDigest string `json:"disk_grammar_digest,omitempty"`
	Endpoint          string `json:"endpoint"`
	NodeID            string `json:"node_id,omitempty"`
	MinVersion        string `json:"min_version,omitempty"`
	MaxVersion        string `json:"max_version,omitempty"`
	BinaryVersion     string `json:"binary_version,omitempty"`
	ActiveVersion     string `json:"active_version,omitempty"`
	TargetVersion     string `json:"target_version,omitempty"`
	Phase             string `json:"phase,omitempty"`
	BuildID           string `json:"build_id,omitempty"`
	State             string `json:"state"`
	Error             string `json:"error,omitempty"`
}

type clusterVersionReport struct {
	WireGrammarDigest string                  `json:"wire_grammar_digest,omitempty"`
	DiskGrammarDigest string                  `json:"disk_grammar_digest,omitempty"`
	Current           string                  `json:"current"`
	MinSupported      string                  `json:"min_supported"`
	MaxSupported      string                  `json:"max_supported"`
	Features          []string                `json:"features"`
	ActiveVersion     string                  `json:"active_version,omitempty"`
	TargetVersion     string                  `json:"target_version,omitempty"`
	Phase             string                  `json:"phase,omitempty"`
	Compatible        *bool                   `json:"compatible,omitempty"`
	NegotiatedMin     string                  `json:"negotiated_min,omitempty"`
	NegotiatedMax     string                  `json:"negotiated_max,omitempty"`
	NegotiatedBinary  string                  `json:"negotiated_min_binary,omitempty"`
	Peers             []livePeerVersionReport `json:"peers,omitempty"`
	Error             string                  `json:"error,omitempty"`
}

func runClusterVersion(args []string) int {
	return runClusterVersionTo(args, os.Stdout, os.Stderr)
}

func runClusterVersionTo(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("cluster version", flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "emit machine-readable JSON output")
	checkPeers := fs.String("check-peers", "", "comma-separated peer versions (e.g. 1.0,1.1 or 1.0..1.1) to validate rolling-upgrade compatibility with this binary")
	endpointsFlag := fs.String("endpoints", "", "comma-separated live admin/observability HTTP(S) endpoints to probe")
	activeFlag := fs.String("active", "", "optional current cluster active version (e.g. 1.0) to validate against the negotiated window")
	timeout := fs.Duration("timeout", 10*time.Second, "request timeout when probing live --endpoints")
	caCert := fs.String("ca-cert", "", "optional PEM CA certificate for HTTPS --endpoints")
	clientCert := fs.String("client-cert", "", "optional PEM client certificate for mTLS --endpoints")
	clientKey := fs.String("client-key", "", "optional PEM client key for mTLS --endpoints")
	if !parseCommandFlags(stderr, fs, "cluster version", args) {
		return 2
	}

	local := clusterversion.LocalNodeVersion()
	profile := buildgate.CurrentProfile()
	report := clusterVersionReport{
		WireGrammarDigest: profile.WireGrammar.Hex(), DiskGrammarDigest: profile.DiskGrammar.Hex(),
		Current:      local.BinaryVersion.String(),
		MinSupported: local.MinSupported.String(),
		MaxSupported: local.MaxSupported.String(),
		Features:     enabledFeatureNames(local.BinaryVersion),
	}

	exitCode := 0
	fail := func(err error) {
		compat := false
		report.Compatible = &compat
		report.Error = err.Error()
		exitCode = 1
	}
	// --check-peers names peer windows that must run alongside this binary;
	// with --endpoints they must also fit the live cluster.
	var candidates []clusterversion.NodeVersion
	var candidateNames []string
	if strings.TrimSpace(*checkPeers) != "" || strings.TrimSpace(*endpointsFlag) != "" {
		candidates = []clusterversion.NodeVersion{local}
		candidateNames = []string{"this binary " + local.BinaryVersion.String()}
		for _, tok := range strings.Split(*checkPeers, ",") {
			tok = strings.TrimSpace(tok)
			if tok == "" {
				continue
			}
			nv, err := parsePeerVersionSpec(tok)
			if err != nil {
				fail(err)
				break
			}
			candidates = append(candidates, nv)
			candidateNames = append(candidateNames, "check-peers "+tok)
		}
	}
	endpoints := parseCSVEndpoints(*endpointsFlag)
	switch {
	case exitCode != 0:
	case len(endpoints) > 0:
		exitCode = probeLiveEndpointsVersion(endpoints, *activeFlag, candidates, candidateNames, *timeout, *caCert, *clientCert, *clientKey, &report)
	case candidates != nil:
		win, err := clusterversion.Negotiate(candidates)
		if err != nil {
			fail(err)
			break
		}
		if strings.TrimSpace(*activeFlag) != "" {
			active, perr := clusterversion.ParseVersion(strings.TrimSpace(*activeFlag))
			if perr != nil {
				fail(perr)
				break
			}
			if verr := clusterversion.ValidateAdvance(active, active, candidates); verr != nil {
				fail(verr)
				break
			}
		}
		compat := true
		report.Compatible = &compat
		report.NegotiatedMin = win.MinCommon.String()
		report.NegotiatedMax = win.MaxCommon.String()
		report.NegotiatedBinary = win.MinBinary.String()
	}

	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(report)
		return exitCode
	}

	fmt.Fprintf(stdout, "current:       %s\n", report.Current)
	fmt.Fprintf(stdout, "min_supported: %s\n", report.MinSupported)
	fmt.Fprintf(stdout, "max_supported: %s\n", report.MaxSupported)
	fmt.Fprintf(stdout, "features:      %s\n", strings.Join(report.Features, ", "))
	if report.ActiveVersion != "" {
		fmt.Fprintf(stdout, "active:        %s\n", report.ActiveVersion)
	}
	if report.TargetVersion != "" {
		fmt.Fprintf(stdout, "target:        %s\n", report.TargetVersion)
	}
	if report.Phase != "" {
		fmt.Fprintf(stdout, "phase:         %s\n", report.Phase)
	}
	for _, peer := range report.Peers {
		if peer.Error != "" {
			fmt.Fprintf(stdout, "peer:          %s state=%s error=%s\n", peer.Endpoint, peer.State, peer.Error)
		} else {
			fmt.Fprintf(stdout, "peer:          %s node=%s window=%s..%s binary=%s active=%s state=%s\n",
				peer.Endpoint, peer.NodeID, peer.MinVersion, peer.MaxVersion, peer.BinaryVersion, peer.ActiveVersion, peer.State)
		}
	}
	if report.Compatible != nil {
		if *report.Compatible {
			fmt.Fprintf(stdout, "compatible:    true (common window %s..%s, min binary %s)\n",
				report.NegotiatedMin, report.NegotiatedMax, report.NegotiatedBinary)
		} else {
			fmt.Fprintf(stderr, "compatible:    false (%s)\n", report.Error)
		}
	}
	return exitCode
}

func probeLiveEndpointsVersion(
	endpoints []string,
	activeFlag string,
	candidates []clusterversion.NodeVersion,
	candidateNames []string,
	timeout time.Duration,
	caCert, clientCert, clientKey string,
	report *clusterVersionReport,
) int {
	tlsCfg, err := loadUpgradeClientTLS(caCert, clientCert, clientKey)
	if err != nil {
		compat := false
		report.Compatible = &compat
		report.Error = err.Error()
		return 1
	}
	client := gatewayruntime.NewUpgradeAdminClient(tlsCfg, timeout)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	peers := make([]livePeerVersionReport, 0, len(endpoints))
	nodeReports := make([]clusterversion.NodeVersionReport, 0, len(endpoints))
	var observedActive clusterversion.Version
	var observedMaxGen uint64
	var probeErrs []string

	for _, ep := range endpoints {
		st, perr := client.Status(ctx, ep)
		if perr != nil {
			peers = append(peers, livePeerVersionReport{
				Endpoint: ep,
				State:    string(clusterversion.NodeStateUnreachable),
				Error:    perr.Error(),
			})
			probeErrs = append(probeErrs, fmt.Sprintf("%s: %v", ep, perr))
			continue
		}
		pr := livePeerVersionReport{
			WireGrammarDigest: st.LocalNode.WireGrammarDigest, DiskGrammarDigest: st.LocalNode.DiskGrammarDigest,
			Endpoint:      ep,
			NodeID:        st.LocalNode.NodeID,
			MinVersion:    st.LocalNode.MinVersion.String(),
			MaxVersion:    st.LocalNode.MaxVersion.String(),
			BinaryVersion: st.LocalNode.BinaryVersion.String(),
			ActiveVersion: st.State.ActiveVersion.String(),
			Phase:         string(st.State.Phase),
			BuildID:       st.LocalNode.BuildID,
			State:         string(st.LocalNode.State),
		}
		if st.State.TargetVersion != nil && st.State.TargetVersion.Valid() {
			pr.TargetVersion = st.State.TargetVersion.String()
		}
		// The production preface requires exact grammar IDs even when
		// version windows overlap. A missing ID cannot establish a match.
		if pr.DiskGrammarDigest != report.DiskGrammarDigest || pr.WireGrammarDigest != report.WireGrammarDigest {
			pr.Error = fmt.Sprintf("incompatible build grammar (disk %q, wire %q), this binary requires disk %q, wire %q", pr.DiskGrammarDigest, pr.WireGrammarDigest, report.DiskGrammarDigest, report.WireGrammarDigest)
			probeErrs = append(probeErrs, ep+": "+pr.Error)
		}
		peers = append(peers, pr)
		nodeReports = append(nodeReports, st.LocalNode)

		if st.State.Generation >= observedMaxGen && st.State.ActiveVersion.Valid() {
			observedMaxGen = st.State.Generation
			observedActive = st.State.ActiveVersion
			report.ActiveVersion = st.State.ActiveVersion.String()
			report.Phase = string(st.State.Phase)
			if st.State.TargetVersion != nil && st.State.TargetVersion.Valid() {
				report.TargetVersion = st.State.TargetVersion.String()
			} else {
				report.TargetVersion = ""
			}
		}
	}
	sort.Slice(peers, func(i, j int) bool { return peers[i].Endpoint < peers[j].Endpoint })
	report.Peers = peers

	if len(probeErrs) > 0 {
		compat := false
		report.Compatible = &compat
		report.Error = strings.Join(probeErrs, "; ")
		return 1
	}

	activeToValidate := observedActive
	if strings.TrimSpace(activeFlag) != "" {
		parsed, perr := clusterversion.ParseVersion(strings.TrimSpace(activeFlag))
		if perr != nil {
			compat := false
			report.Compatible = &compat
			report.Error = perr.Error()
			return 1
		}
		activeToValidate = parsed
		report.ActiveVersion = parsed.String()
	}

	for i, nv := range candidates {
		nodeReports = append(nodeReports, clusterversion.NodeVersionReport{
			NodeID:        candidateNames[i],
			MinVersion:    nv.MinSupported,
			MaxVersion:    nv.MaxSupported,
			BinaryVersion: nv.BinaryVersion,
			State:         clusterversion.NodeStateReady,
		})
	}
	win, verr := clusterversion.ValidateMixedVersionCluster(activeToValidate, nodeReports)
	if verr != nil {
		compat := false
		report.Compatible = &compat
		report.Error = verr.Error()
		return 1
	}

	compat := true
	report.Compatible = &compat
	report.NegotiatedMin = win.MinCommon.String()
	report.NegotiatedMax = win.MaxCommon.String()
	report.NegotiatedBinary = win.MinBinary.String()
	return 0
}

func parsePeerVersionSpec(spec string) (clusterversion.NodeVersion, error) {
	if minStr, maxStr, ok := strings.Cut(spec, ".."); ok {
		minV, err := clusterversion.ParseVersion(strings.TrimSpace(minStr))
		if err != nil {
			return clusterversion.NodeVersion{}, err
		}
		maxV, err := clusterversion.ParseVersion(strings.TrimSpace(maxStr))
		if err != nil {
			return clusterversion.NodeVersion{}, err
		}
		nv := clusterversion.NodeVersion{
			MinSupported:  minV,
			MaxSupported:  maxV,
			BinaryVersion: maxV,
		}
		if !nv.Valid() {
			return clusterversion.NodeVersion{}, fmt.Errorf("%w: invalid peer window %q", clusterversion.ErrInvalidVersion, spec)
		}
		return nv, nil
	}
	v, err := clusterversion.ParseVersion(spec)
	if err != nil {
		return clusterversion.NodeVersion{}, err
	}
	return clusterversion.NodeVersion{
		MinSupported:  v,
		MaxSupported:  v,
		BinaryVersion: v,
	}, nil
}

func enabledFeatureNames(active clusterversion.Version) []string {
	return clusterversion.EnabledFeatureNames(active)
}
