package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/clusterversion"
	"github.com/thesyncim/vibedb/internal/gatewayruntime"
)

func runClusterUpgrade(args []string) int {
	return runClusterUpgradeTo(args, os.Stdout, os.Stderr)
}

func runClusterUpgradeTo(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		clusterUpgradeUsage(stderr)
		return 2
	}
	sub := args[0]
	rest := args[1:]

	fs := flag.NewFlagSet("cluster upgrade "+sub, flag.ContinueOnError)
	fs.SetOutput(stderr)
	endpointsFlag := fs.String("endpoints", "", "comma-separated admin/observability HTTP(S) endpoints (first is coordinator)")
	targetFlag := fs.String("target", "", "target cluster version (major.minor) for plan/prepare")
	startedBy := fs.String("started-by", "", "operator or controller identity for prepare")
	phaseFlag := fs.String("phase", "", "optional target phase (rolling|verifying) for advance")
	reason := fs.String("reason", "", "abort reason for abort")
	asJSON := fs.Bool("json", false, "emit machine-readable JSON output")
	timeout := fs.Duration("timeout", 15*time.Second, "HTTP request timeout")
	caCert := fs.String("ca-cert", "", "optional PEM CA certificate for HTTPS endpoints")
	clientCert := fs.String("client-cert", "", "optional PEM client certificate for mTLS endpoints")
	clientKey := fs.String("client-key", "", "optional PEM client key for mTLS endpoints")

	if err := fs.Parse(rest); err != nil {
		return 2
	}
	endpoints := parseCSVEndpoints(*endpointsFlag)
	if len(endpoints) == 0 {
		fmt.Fprintln(stderr, "cluster upgrade: --endpoints is required")
		clusterUpgradeUsage(stderr)
		return 2
	}
	tlsCfg, err := loadUpgradeClientTLS(*caCert, *clientCert, *clientKey)
	if err != nil {
		fmt.Fprintf(stderr, "cluster upgrade %s: %v\n", sub, err)
		return 1
	}
	client := gatewayruntime.NewUpgradeAdminClient(tlsCfg, *timeout)
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	coordEndpoint := endpoints[0]

	switch sub {
	case "status":
		resp, err := client.Status(ctx, coordEndpoint)
		if err != nil {
			fmt.Fprintf(stderr, "cluster upgrade status: %v\n", err)
			return 1
		}
		if *asJSON {
			return writeUpgradeCLIJSON(stdout, resp)
		}
		printUpgradeStatus(stdout, resp)
		return 0

	case "plan":
		if strings.TrimSpace(*targetFlag) == "" {
			fmt.Fprintln(stderr, "cluster upgrade plan: --target is required")
			return 2
		}
		resp, err := client.Plan(ctx, coordEndpoint, gatewayruntime.UpgradePlanRequest{
			TargetVersion: strings.TrimSpace(*targetFlag),
			Endpoints:     endpoints,
		})
		if err != nil {
			fmt.Fprintf(stderr, "cluster upgrade plan: %v\n", err)
			return 1
		}
		if *asJSON {
			return writeUpgradeCLIJSON(stdout, resp)
		}
		printUpgradePlan(stdout, resp)
		return 0

	case "prepare":
		if strings.TrimSpace(*targetFlag) == "" {
			fmt.Fprintln(stderr, "cluster upgrade prepare: --target is required")
			return 2
		}
		state, err := client.Prepare(ctx, coordEndpoint, gatewayruntime.UpgradePrepareRequest{
			TargetVersion: strings.TrimSpace(*targetFlag),
			StartedBy:     strings.TrimSpace(*startedBy),
			Endpoints:     endpoints,
		})
		if err != nil {
			fmt.Fprintf(stderr, "cluster upgrade prepare: %v\n", err)
			return 1
		}
		if *asJSON {
			return writeUpgradeCLIJSON(stdout, state)
		}
		printUpgradeState(stdout, "prepare", state)
		return 0

	case "advance":
		state, err := client.Advance(ctx, coordEndpoint, gatewayruntime.UpgradeAdvanceRequest{
			Phase:     clusterversion.UpgradePhase(strings.TrimSpace(*phaseFlag)),
			Endpoints: endpoints,
		})
		if err != nil {
			fmt.Fprintf(stderr, "cluster upgrade advance: %v\n", err)
			return 1
		}
		if *asJSON {
			return writeUpgradeCLIJSON(stdout, state)
		}
		printUpgradeState(stdout, "advance", state)
		return 0

	case "finalize":
		state, err := client.Finalize(ctx, coordEndpoint, gatewayruntime.UpgradeFinalizeRequest{
			Endpoints: endpoints,
		})
		if err != nil {
			fmt.Fprintf(stderr, "cluster upgrade finalize: %v\n", err)
			return 1
		}
		if *asJSON {
			return writeUpgradeCLIJSON(stdout, state)
		}
		printUpgradeState(stdout, "finalize", state)
		return 0

	case "abort":
		state, err := client.Abort(ctx, coordEndpoint, gatewayruntime.UpgradeAbortRequest{
			Reason: strings.TrimSpace(*reason),
		})
		if err != nil {
			fmt.Fprintf(stderr, "cluster upgrade abort: %v\n", err)
			return 1
		}
		if *asJSON {
			return writeUpgradeCLIJSON(stdout, state)
		}
		printUpgradeState(stdout, "abort", state)
		return 0

	default:
		fmt.Fprintf(stderr, "cluster upgrade: unknown subcommand %q\n", sub)
		clusterUpgradeUsage(stderr)
		return 2
	}
}

func clusterUpgradeUsage(w io.Writer) {
	fmt.Fprintln(w, "usage: vibedb cluster upgrade (status|plan|prepare|advance|finalize|abort) --endpoints <url1,url2,...> [--target <major.minor>] [--phase rolling|verifying] [--started-by <id>] [--reason <text>] [--json] [--timeout 15s] [--ca-cert <pem>] [--client-cert <pem>] [--client-key <pem>]")
}

func parseCSVEndpoints(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func loadUpgradeClientTLS(caCertPath, clientCertPath, clientKeyPath string) (*tls.Config, error) {
	if caCertPath == "" && clientCertPath == "" && clientKeyPath == "" {
		return nil, nil
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS13}
	if caCertPath != "" {
		pemBytes, err := os.ReadFile(caCertPath)
		if err != nil {
			return nil, fmt.Errorf("read ca-cert %q: %w", caCertPath, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("parse ca-cert %q: no valid PEM certificates", caCertPath)
		}
		cfg.RootCAs = pool
	}
	if clientCertPath != "" || clientKeyPath != "" {
		if clientCertPath == "" || clientKeyPath == "" {
			return nil, fmt.Errorf("--client-cert and --client-key must both be specified")
		}
		cert, err := tls.LoadX509KeyPair(clientCertPath, clientKeyPath)
		if err != nil {
			return nil, fmt.Errorf("load client keypair: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

func writeUpgradeCLIJSON(w io.Writer, payload any) int {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	if err := enc.Encode(payload); err != nil {
		return 1
	}
	return 0
}

func printUpgradeStatus(w io.Writer, resp gatewayruntime.UpgradeStatusResponse) {
	fmt.Fprintf(w, "generation:     %d\n", resp.State.Generation)
	fmt.Fprintf(w, "phase:          %s\n", resp.State.Phase)
	fmt.Fprintf(w, "active_version: %s\n", resp.State.ActiveVersion)
	if resp.State.TargetVersion != nil {
		fmt.Fprintf(w, "target_version: %s\n", *resp.State.TargetVersion)
	}
	fmt.Fprintf(w, "local_node:     %s window=%s..%s binary=%s state=%s\n",
		resp.LocalNode.NodeID, resp.LocalNode.MinVersion, resp.LocalNode.MaxVersion,
		resp.LocalNode.BinaryVersion, resp.LocalNode.State)
	fmt.Fprintf(w, "compatible:     %t", resp.Compatible)
	if resp.NegotiatedMin != "" && resp.NegotiatedMax != "" {
		fmt.Fprintf(w, " (common %s..%s)", resp.NegotiatedMin, resp.NegotiatedMax)
	}
	if resp.CompatibilityError != "" {
		fmt.Fprintf(w, " (%s)", resp.CompatibilityError)
	}
	fmt.Fprintln(w)
	fmt.Fprintf(w, "features:       %s\n", strings.Join(resp.EnabledFeatures, ", "))
	printPeerMap(w, resp.State.NodeVersions)
	if len(resp.PendingSteps) > 0 {
		fmt.Fprintf(w, "pending_steps:  %d\n", len(resp.PendingSteps))
		for _, step := range resp.PendingSteps {
			fmt.Fprintf(w, "  %d. %s node=%s %s\n", step.Order, step.Action, step.NodeID, step.Reason)
		}
	}
}

func printUpgradePlan(w io.Writer, resp gatewayruntime.UpgradePlanResponse) {
	fmt.Fprintf(w, "safe:           %t\n", resp.Plan.Safe)
	fmt.Fprintf(w, "active_version: %s\n", resp.Plan.ActiveVersion)
	fmt.Fprintf(w, "target_version: %s\n", resp.Plan.TargetVersion)
	fmt.Fprintf(w, "common_window:  %s..%s\n", resp.NegotiatedMin, resp.NegotiatedMax)
	fmt.Fprintf(w, "node_order:     %s\n", strings.Join(resp.Plan.NodeOrder, " -> "))
	if len(resp.Plan.NodesAlreadyAtTarget) > 0 {
		fmt.Fprintf(w, "already_target: %s\n", strings.Join(resp.Plan.NodesAlreadyAtTarget, ", "))
	}
	fmt.Fprintln(w, "steps:")
	for _, step := range resp.Plan.Steps {
		fmt.Fprintf(w, "  %d. [%s] node=%s %s\n", step.Order, step.Action, step.NodeID, step.Reason)
	}
}

func printUpgradeState(w io.Writer, op string, state clusterversion.ClusterUpgradeState) {
	fmt.Fprintf(w, "op:             %s\n", op)
	fmt.Fprintf(w, "generation:     %d\n", state.Generation)
	fmt.Fprintf(w, "phase:          %s\n", state.Phase)
	fmt.Fprintf(w, "active_version: %s\n", state.ActiveVersion)
	if state.TargetVersion != nil {
		fmt.Fprintf(w, "target_version: %s\n", *state.TargetVersion)
	}
	if state.StartedBy != "" {
		fmt.Fprintf(w, "started_by:     %s\n", state.StartedBy)
	}
	if state.AbortReason != "" {
		fmt.Fprintf(w, "abort_reason:   %s\n", state.AbortReason)
	}
	printPeerMap(w, state.NodeVersions)
}

func printPeerMap(w io.Writer, peers map[string]clusterversion.NodeVersionReport) {
	if len(peers) == 0 {
		return
	}
	ids := make([]string, 0, len(peers))
	for id := range peers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		p := peers[id]
		fmt.Fprintf(w, "node:           %s window=%s..%s binary=%s state=%s\n",
			p.NodeID, p.MinVersion, p.MaxVersion, p.BinaryVersion, p.State)
	}
}
