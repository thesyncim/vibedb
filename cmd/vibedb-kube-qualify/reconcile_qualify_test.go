package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/kubeoperator"
	"github.com/thesyncim/vibejson"
)

func TestQualifyIndexReindexesMovedMember(t *testing.T) {
	var rc qualifyRuntimeCluster
	for _, name := range []string{"c", "a", "b"} {
		rc.members.put(qualifyMember{PodName: name, Healthy: true})
	}
	if removed, ok := rc.members.delete("a"); !ok || removed.PodName != "a" {
		t.Fatal("failed to remove middle member")
	}
	if _, ok := rc.members.get("a"); ok {
		t.Fatal("deleted member is still indexed")
	}
	if moved, ok := rc.members.get("b"); !ok || moved.PodName != "b" {
		t.Fatal("failed to reindex the moved member")
	}
	rc.members.put(qualifyMember{PodName: "b", Healthy: false})
	members, healthy := rc.sortedHealthsLocked()
	if len(members) != 2 || members[0].PodName != "b" || members[1].PodName != "c" || healthy != 1 {
		t.Fatalf("members = %+v, healthy = %d", members, healthy)
	}
}

func TestQualifyKubeResourceRoutes(t *testing.T) {
	k := &qualifyKubeServer{services: make(map[kubeoperator.NamespacedName]*kubeoperator.Service)}
	const base = "/api/v1/namespaces/test"
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{http.MethodGet, base, http.StatusNotFound},
		{http.MethodPatch, base + "/services/other", http.StatusNotFound},
		{http.MethodPost, base + "/services", http.StatusCreated},
		{http.MethodPatch, base + "/services/other", http.StatusNotFound},
		{http.MethodPatch, base + "/services/gateway", http.StatusOK},
	} {
		body := bytes.NewBufferString(`{"metadata":{"name":"gateway"}}`)
		w := httptest.NewRecorder()
		k.serveHTTP(w, httptest.NewRequest(tc.method, tc.path, body))
		if w.Code != tc.status {
			t.Fatalf("%s %s returned %d, want %d", tc.method, tc.path, w.Code, tc.status)
		}
	}
	key := kubeoperator.NamespacedName{Namespace: "test", Name: "gateway"}
	if svc := k.services[key]; len(k.services) != 1 || svc == nil || svc.Metadata.ResourceVersion == "" {
		t.Fatalf("unexpected stored services: %+v", k.services)
	}
}

func TestReconcileQualifySelfContainedFullLifecycle(t *testing.T) {
	var out bytes.Buffer
	err := runReconcileQualify([]string{
		"-namespace=vibedb-ci",
		"-cluster=ci-rf3",
		"-timeout=30s",
	}, &out)
	if err != nil {
		t.Fatalf("runReconcileQualify self-contained: %v", err)
	}

	var ev reconcileQualificationEvidence
	if err := vibejson.Unmarshal(bytes.TrimSpace(out.Bytes()), &ev); err != nil {
		t.Fatalf("unmarshal evidence %q: %v", out.String(), err)
	}
	if ev.Format != 1 || ev.Mode != "self-contained" || ev.Namespace != "vibedb-ci" || ev.Cluster != "ci-rf3" {
		t.Fatalf("unexpected evidence header: %+v", ev)
	}
	if !ev.CRDManifestValid || !ev.OperatorManifestValid || !ev.PDBEnforcementVerified ||
		!ev.LeaderTransferredFirst || !ev.RaftCatchUpGated || !ev.MixedVersionGatedOff ||
		!ev.DowngradeFenced || !ev.ScaleLifecycleVerified || !ev.FinalizerTeardownVerified {
		t.Fatalf("missing required qualification proofs: %+v", ev)
	}
	if ev.ShardPDBMinAvailable != 2 || ev.GatewayPDBMinAvailable != 1 {
		t.Fatalf("unexpected PDB minAvailable: shard=%d gw=%d", ev.ShardPDBMinAvailable, ev.GatewayPDBMinAvailable)
	}
	if ev.InitialActiveVersion != "1.0" || ev.FinalActiveVersion != "1.1" {
		t.Fatalf("unexpected active version transition: %q -> %q", ev.InitialActiveVersion, ev.FinalActiveVersion)
	}
	wantOrder := []string{"ci-rf3-shards-2", "ci-rf3-shards-1", "ci-rf3-shards-0"}
	if !slices.Equal(ev.ShardRollOrder, wantOrder) {
		t.Fatalf("ShardRollOrder = %v, want %v", ev.ShardRollOrder, wantOrder)
	}
}

func TestReconcileQualifyLiveKubeconfigMode(t *testing.T) {
	// Stand up a mock live Kubernetes API server serving the VibeDBCluster CRD
	// and a Running RF3 cluster to verify the live kind-cluster qualification path.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/apis/vibedb.io/v1alpha1/namespaces/vibedb-kind/vibedbclusters":
			_ = json.NewEncoder(w).Encode(kubeoperator.VibeDBClusterList{
				TypeMeta: kubeoperator.TypeMeta{APIVersion: kubeoperator.CRDAPIVersion, Kind: "VibeDBClusterList"},
				Items: []kubeoperator.VibeDBCluster{
					{
						Metadata: kubeoperator.ObjectMeta{Name: "kind-db", Namespace: "vibedb-kind"},
						Spec: kubeoperator.VibeDBClusterSpec{
							Image:    "ghcr.io/thesyncim/vibedb:v1.1.0",
							Shards:   kubeoperator.ShardPoolSpec{Replicas: 3},
							Gateways: kubeoperator.GatewayPoolSpec{Replicas: 2},
						},
						Status: kubeoperator.VibeDBClusterStatus{
							Phase:         kubeoperator.PhaseRunning,
							ReadyShards:   3,
							ReadyGateways: 2,
							Conditions: []kubeoperator.Condition{
								{Type: kubeoperator.ConditionQuorumHealthy, Status: kubeoperator.ConditionTrue},
								{Type: kubeoperator.ConditionReady, Status: kubeoperator.ConditionTrue},
							},
						},
					},
				},
			})
		case "/apis/apps/v1/namespaces/vibedb-kind/statefulsets/kind-db-shards":
			replicas := int32(3)
			_ = json.NewEncoder(w).Encode(kubeoperator.StatefulSet{
				TypeMeta: kubeoperator.TypeMeta{APIVersion: "apps/v1", Kind: "StatefulSet"},
				Metadata: kubeoperator.ObjectMeta{Name: "kind-db-shards", Namespace: "vibedb-kind"},
				Spec: kubeoperator.StatefulSetSpec{
					Replicas:       &replicas,
					UpdateStrategy: kubeoperator.StatefulSetUpdateStrategy{Type: "OnDelete"},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	kcPath := filepath.Join(t.TempDir(), "kubeconfig.json")
	kubeconfigJSON := `{"apiVersion":"v1","kind":"Config","current-context":"kind","clusters":[{"name":"kind","cluster":{"server":"` + srv.URL + `"}}],"contexts":[{"name":"kind","context":{"cluster":"kind","user":"u"}}],"users":[{"name":"u","user":{"token":"test-token"}}]}`
	if err := os.WriteFile(kcPath, []byte(kubeconfigJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	err := runReconcileQualify([]string{
		"-kubeconfig=" + kcPath,
		"-require-live-cluster",
		"-namespace=vibedb-kind",
		"-cluster=kind-db",
		"-timeout=30s",
	}, &out)
	if err != nil {
		t.Fatalf("runReconcileQualify live kubeconfig mode: %v", err)
	}
	var ev reconcileQualificationEvidence
	if err := vibejson.Unmarshal(bytes.TrimSpace(out.Bytes()), &ev); err != nil {
		t.Fatalf("unmarshal live evidence: %v", err)
	}
	if ev.Mode != "live-kind" || !ev.LiveCRDVerified || !ev.LiveClusterVerified || !ev.CRDManifestValid || !ev.OperatorManifestValid {
		t.Fatalf("unexpected live evidence: %+v", ev)
	}
}

func TestReconcileQualifyRejectsBadFlagsAndInvalidManifest(t *testing.T) {
	badFlagCases := [][]string{
		{"-namespace=INVALID"},
		{"-in-cluster", "-kubeconfig=/tmp/kc"},
		{"-require-live-cluster"},
		{"-initial-image=vibedb:v1.1.0", "-target-image=vibedb:v1.0.0"},
		{"-initial-image=vibedb:v1.0.0", "-target-image=vibedb:v1.2.0"},
		{"-timeout=10m"},
	}
	for _, args := range badFlagCases {
		if _, err := parseReconcileQualifyOptions(args); err == nil {
			t.Fatalf("accepted invalid reconcile-qualify flags %v", args)
		}
	}

	badCRD := filepath.Join(t.TempDir(), "bad-crd.yaml")
	if err := os.WriteFile(badCRD, []byte("kind: NotACRD\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := runReconcileQualify([]string{"-crd-manifest=" + badCRD}, &out); err == nil {
		t.Fatal("accepted invalid CRD manifest")
	}
}
