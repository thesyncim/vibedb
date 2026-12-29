//go:build !norepl

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/clusterversion"
	"github.com/thesyncim/vibedb/internal/gatewayruntime"
)

func TestClusterVersionCLILiveEndpoints(t *testing.T) {
	ctx := t.Context()
	store := gatewayruntime.NewMemoryUpgradeStateStore()
	v10 := clusterversion.NodeVersion{MinSupported: clusterversion.V1_0, MaxSupported: clusterversion.V1_0, BinaryVersion: clusterversion.V1_0}
	v11 := clusterversion.NodeVersion{MinSupported: clusterversion.V1_0, MaxSupported: clusterversion.V1_1, BinaryVersion: clusterversion.V1_1}

	c1, err := gatewayruntime.NewUpgradeCoordinator(ctx, gatewayruntime.UpgradeCoordinatorConfig{
		NodeID:        "n1",
		LocalVersion:  v10,
		InitialActive: clusterversion.V1_0,
		Store:         store,
	})
	if err != nil {
		t.Fatal(err)
	}
	c2, err := gatewayruntime.NewUpgradeCoordinator(ctx, gatewayruntime.UpgradeCoordinatorConfig{
		NodeID:        "n2",
		LocalVersion:  v11,
		InitialActive: clusterversion.V1_0,
		Store:         store,
	})
	if err != nil {
		t.Fatal(err)
	}
	srv1 := httptest.NewServer(gatewayruntime.NewObservabilityHandler(gatewayruntime.ObservabilitySource{UpgradeCoordinator: c1}))
	defer srv1.Close()
	srv2 := httptest.NewServer(gatewayruntime.NewObservabilityHandler(gatewayruntime.ObservabilitySource{UpgradeCoordinator: c2}))
	defer srv2.Close()

	var out, errBuf bytes.Buffer
	eps := srv1.URL + "," + srv2.URL
	if code := runClusterVersionTo([]string{"--json", "--endpoints", eps}, &out, &errBuf); code != 0 {
		t.Fatalf("live --endpoints JSON = %d, stdout=%q stderr=%q", code, out.String(), errBuf.String())
	}
	var report clusterVersionReport
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal live report: %v", err)
	}
	if report.Compatible == nil || !*report.Compatible || report.ActiveVersion != "1.0" || report.NegotiatedMax != "1.0" || len(report.Peers) != 2 {
		t.Fatalf("unexpected live report: %+v", report)
	}

	// Text output also succeeds and prints peer lines.
	out.Reset()
	errBuf.Reset()
	if code := runClusterVersionTo([]string{"--endpoints", eps}, &out, &errBuf); code != 0 {
		t.Fatalf("live --endpoints text = %d, stderr=%q", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "compatible:    true") || !strings.Contains(out.String(), "node=n1") || !strings.Contains(out.String(), "node=n2") {
		t.Fatalf("unexpected text output:\n%s", out.String())
	}

	// Validating against --active 1.1 while n1 is still on 1.0 must fail closed (exit 1).
	out.Reset()
	errBuf.Reset()
	if code := runClusterVersionTo([]string{"--endpoints", eps, "--active", "1.1"}, &out, &errBuf); code != 1 {
		t.Fatalf("incompatible --active 1.1 = %d, want 1", code)
	}
	if !strings.Contains(errBuf.String(), "compatible:    false") {
		t.Fatalf("expected failure message on stderr, got %q", errBuf.String())
	}
}

func TestClusterUpgradeCLIEndToEnd(t *testing.T) {
	ctx := t.Context()
	store := gatewayruntime.NewMemoryUpgradeStateStore()
	v10 := clusterversion.NodeVersion{MinSupported: clusterversion.V1_0, MaxSupported: clusterversion.V1_0, BinaryVersion: clusterversion.V1_0}
	v11 := clusterversion.NodeVersion{MinSupported: clusterversion.V1_0, MaxSupported: clusterversion.V1_1, BinaryVersion: clusterversion.V1_1}

	type cliNode struct {
		id      string
		mu      sync.RWMutex
		handler http.Handler
		server  *httptest.Server
	}

	nodes := make([]*cliNode, 3)
	eps := make([]string, 3)

	setNodeVersion := func(n *cliNode, ver clusterversion.NodeVersion) {
		c, err := gatewayruntime.NewUpgradeCoordinator(ctx, gatewayruntime.UpgradeCoordinatorConfig{
			NodeID:        n.id,
			Endpoint:      n.server.URL,
			LocalVersion:  ver,
			InitialActive: clusterversion.V1_0,
			Store:         store,
		})
		if err != nil {
			t.Fatalf("boot %s: %v", n.id, err)
		}
		h := gatewayruntime.NewObservabilityHandler(gatewayruntime.ObservabilitySource{UpgradeCoordinator: c})
		n.mu.Lock()
		n.handler = h
		n.mu.Unlock()
	}

	for i := 0; i < 3; i++ {
		n := &cliNode{id: fmt.Sprintf("node-%d", i+1)}
		n.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n.mu.RLock()
			h := n.handler
			n.mu.RUnlock()
			h.ServeHTTP(w, r)
		}))
		t.Cleanup(n.server.Close)
		setNodeVersion(n, v10)
		nodes[i] = n
		eps[i] = n.server.URL
	}
	csv := strings.Join(eps, ",")

	// 1. status
	var out, errBuf bytes.Buffer
	if code := runClusterUpgradeTo([]string{"status", "--endpoints", csv, "--json"}, &out, &errBuf); code != 0 {
		t.Fatalf("status = %d, stderr=%q", code, errBuf.String())
	}
	var statusResp gatewayruntime.UpgradeStatusResponse
	if err := json.Unmarshal(out.Bytes(), &statusResp); err != nil || statusResp.State.ActiveVersion != clusterversion.V1_0 {
		t.Fatalf("status JSON = %+v err=%v", statusResp, err)
	}

	// 2. plan
	out.Reset()
	errBuf.Reset()
	if code := runClusterUpgradeTo([]string{"plan", "--endpoints", csv, "--target", "1.1", "--json"}, &out, &errBuf); code != 0 {
		t.Fatalf("plan = %d, stderr=%q", code, errBuf.String())
	}
	var planResp gatewayruntime.UpgradePlanResponse
	if err := json.Unmarshal(out.Bytes(), &planResp); err != nil || !planResp.Plan.Safe || len(planResp.Plan.NodeOrder) != 3 {
		t.Fatalf("plan JSON = %+v err=%v", planResp, err)
	}

	// 3. prepare + abort -> idle
	out.Reset()
	errBuf.Reset()
	if code := runClusterUpgradeTo([]string{"prepare", "--endpoints", csv, "--target", "1.1", "--started-by", "cli-test"}, &out, &errBuf); code != 0 {
		t.Fatalf("prepare = %d, stderr=%q", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "phase:          preparing") {
		t.Fatalf("unexpected prepare output:\n%s", out.String())
	}
	out.Reset()
	errBuf.Reset()
	if code := runClusterUpgradeTo([]string{"abort", "--endpoints", csv, "--reason", "drill", "--json"}, &out, &errBuf); code != 0 {
		t.Fatalf("abort = %d, stderr=%q", code, errBuf.String())
	}
	var abortedState clusterversion.ClusterUpgradeState
	if err := json.Unmarshal(out.Bytes(), &abortedState); err != nil || abortedState.Phase != clusterversion.PhaseIdle {
		t.Fatalf("abort JSON = %+v err=%v", abortedState, err)
	}

	// 4. Full prepare -> advance -> upgrade all 3 nodes -> finalize!
	out.Reset()
	errBuf.Reset()
	if code := runClusterUpgradeTo([]string{"prepare", "--endpoints", csv, "--target", "1.1"}, &out, &errBuf); code != 0 {
		t.Fatalf("re-prepare = %d, stderr=%q", code, errBuf.String())
	}
	out.Reset()
	errBuf.Reset()
	if code := runClusterUpgradeTo([]string{"advance", "--endpoints", csv}, &out, &errBuf); code != 0 {
		t.Fatalf("advance = %d, stderr=%q", code, errBuf.String())
	}
	// Finalize before upgrading nodes must fail with exit 1.
	out.Reset()
	errBuf.Reset()
	if code := runClusterUpgradeTo([]string{"finalize", "--endpoints", csv}, &out, &errBuf); code != 1 {
		t.Fatalf("early finalize = %d, want 1", code)
	}
	// Upgrade all 3 nodes to v1.1.
	for _, n := range nodes {
		setNodeVersion(n, v11)
	}
	out.Reset()
	errBuf.Reset()
	if code := runClusterUpgradeTo([]string{"finalize", "--endpoints", csv, "--json"}, &out, &errBuf); code != 0 {
		t.Fatalf("finalize = %d, stderr=%q", code, errBuf.String())
	}
	var finalState clusterversion.ClusterUpgradeState
	if err := json.Unmarshal(out.Bytes(), &finalState); err != nil || finalState.Phase != clusterversion.PhaseFinalized || finalState.ActiveVersion != clusterversion.V1_1 {
		t.Fatalf("finalize JSON = %+v err=%v", finalState, err)
	}
}

// TestClusterVersionCLILiveEndpointsWithCheckPeers composes --check-peers with
// --endpoints: the listed peer windows (and this binary) must fit the live
// cluster's active version alongside its reachable nodes.
func TestClusterVersionCLILiveEndpointsWithCheckPeers(t *testing.T) {
	ctx := t.Context()
	store := gatewayruntime.NewMemoryUpgradeStateStore()
	v10 := clusterversion.NodeVersion{MinSupported: clusterversion.V1_0, MaxSupported: clusterversion.V1_0, BinaryVersion: clusterversion.V1_0}
	c, err := gatewayruntime.NewUpgradeCoordinator(ctx, gatewayruntime.UpgradeCoordinatorConfig{
		NodeID:        "n1",
		LocalVersion:  v10,
		InitialActive: clusterversion.V1_0,
		Store:         store,
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(gatewayruntime.NewObservabilityHandler(gatewayruntime.ObservabilitySource{UpgradeCoordinator: c}))
	defer srv.Close()

	var out, errBuf bytes.Buffer
	if code := runClusterVersionTo([]string{"--endpoints", srv.URL, "--check-peers", "2.0"}, &out, &errBuf); code != 1 {
		t.Fatalf("--check-peers 2.0 against an active 1.0 cluster = %d, want 1 (stdout=%q stderr=%q)", code, out.String(), errBuf.String())
	}
	if !strings.Contains(errBuf.String(), "compatible:    false") || !strings.Contains(errBuf.String(), "2.0") {
		t.Fatalf("expected the 2.0 peer named in the failure, got %q", errBuf.String())
	}

	out.Reset()
	errBuf.Reset()
	if code := runClusterVersionTo([]string{"--json", "--endpoints", srv.URL, "--check-peers", "1.0..1.1"}, &out, &errBuf); code != 0 {
		t.Fatalf("--check-peers 1.0..1.1 = %d, stdout=%q stderr=%q", code, out.String(), errBuf.String())
	}
	var report clusterVersionReport
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.Compatible == nil || !*report.Compatible || len(report.Peers) != 1 || report.NegotiatedMax != "1.0" {
		t.Fatalf("unexpected composed report: %+v", report)
	}

	out.Reset()
	errBuf.Reset()
	if code := runClusterVersionTo([]string{"--endpoints", srv.URL, "--check-peers", "x.y"}, &out, &errBuf); code != 1 {
		t.Fatalf("malformed --check-peers = %d, want 1", code)
	}
}
