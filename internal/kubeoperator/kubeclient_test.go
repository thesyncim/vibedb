package kubeoperator

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLoadInClusterConfigAndTLSClient(t *testing.T) {
	var seenAuth atomic.Value
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenAuth.Store(r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(&VibeDBClusterList{
			TypeMeta: TypeMeta{APIVersion: CRDAPIVersion, Kind: "VibeDBClusterList"},
			Metadata: ListMeta{ResourceVersion: "42"},
		})
	}))
	defer srv.Close()

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	tmpDir := t.TempDir()
	tokenPath := filepath.Join(tmpDir, "token")
	caPath := filepath.Join(tmpDir, "ca.crt")
	if err := os.WriteFile(tokenPath, []byte("sa-secret-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(caPath, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := loadInClusterConfigFrom(u.Hostname(), u.Port(), tokenPath, caPath)
	if err != nil {
		t.Fatalf("loadInClusterConfigFrom: %v", err)
	}
	client, err := NewHTTPKubeClient(cfg)
	if err != nil {
		t.Fatalf("NewHTTPKubeClient: %v", err)
	}
	list, err := client.ListClusters(t.Context(), "default")
	if err != nil {
		t.Fatalf("ListClusters: %v", err)
	}
	if list.Metadata.ResourceVersion != "42" {
		t.Fatalf("unexpected RV %q", list.Metadata.ResourceVersion)
	}
	if got := seenAuth.Load(); got != "Bearer sa-secret-token" {
		t.Fatalf("unexpected Authorization header: %v", got)
	}
}

func TestLoadKubeconfigYAMLAndJSON(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer yaml-token" && r.Header.Get("Authorization") != "Bearer json-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(&VibeDBClusterList{
			Metadata: ListMeta{ResourceVersion: "7"},
		})
	}))
	defer srv.Close()

	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	caB64 := base64.StdEncoding.EncodeToString(caPEM)

	yamlCfg := fmt.Sprintf(`apiVersion: v1
kind: Config
# comment line
current-context: prod-ctx
clusters:
  - name: other-cluster
    cluster:
      server: https://127.0.0.1:1
  - name: prod-cluster
    cluster:
      server: "%s"
      certificate-authority-data: %s
contexts:
  - name: other-ctx
    context:
      cluster: other-cluster
      user: other-user
  - name: prod-ctx
    context:
      cluster: prod-cluster
      user: prod-user
users:
  - name: prod-user
    user:
      token: 'yaml-token'
`, srv.URL, caB64)

	tmpDir := t.TempDir()
	yamlPath := filepath.Join(tmpDir, "kubeconfig.yaml")
	if err := os.WriteFile(yamlPath, []byte(yamlCfg), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadKubeconfig(yamlPath)
	if err != nil {
		t.Fatalf("LoadKubeconfig YAML: %v", err)
	}
	client, err := NewHTTPKubeClient(cfg)
	if err != nil {
		t.Fatalf("NewHTTPKubeClient YAML: %v", err)
	}
	if list, err := client.ListClusters(t.Context(), "vibedb"); err != nil || list.Metadata.ResourceVersion != "7" {
		t.Fatalf("ListClusters via YAML kubeconfig: list=%+v err=%v", list, err)
	}

	// JSON kubeconfig via KUBECONFIG env var.
	jsonDoc := map[string]any{
		"current-context": "json-ctx",
		"clusters": []map[string]any{
			{
				"name": "json-cluster",
				"cluster": map[string]any{
					"server":                     srv.URL,
					"certificate-authority-data": caB64,
				},
			},
		},
		"contexts": []map[string]any{
			{"name": "json-ctx", "context": map[string]any{"cluster": "json-cluster", "user": "json-user"}},
		},
		"users": []map[string]any{
			{"name": "json-user", "user": map[string]any{"token": "json-token"}},
		},
	}
	rawJSON, _ := json.Marshal(jsonDoc)
	jsonPath := filepath.Join(tmpDir, "kubeconfig.json")
	if err := os.WriteFile(jsonPath, rawJSON, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KUBECONFIG", jsonPath)
	cfg2, err := LoadKubeconfig("")
	if err != nil {
		t.Fatalf("LoadKubeconfig JSON via env: %v", err)
	}
	client2, err := NewHTTPKubeClient(cfg2)
	if err != nil {
		t.Fatalf("NewHTTPKubeClient JSON: %v", err)
	}
	if _, err := client2.ListClusters(t.Context(), ""); err != nil {
		t.Fatalf("ListClusters via JSON kubeconfig: %v", err)
	}
}

func TestHTTPKubeClientWatchStreamingAndApplyPatching(t *testing.T) {
	var (
		mu              sync.Mutex
		stsExists       bool
		sawVCTInCreate  bool
		sawVCTInPatch   bool
		deletedGraceSec string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/vibedbclusters") && r.URL.Query().Get("watch") == "true":
			flusher, _ := w.(http.Flusher)
			enc := json.NewEncoder(w)
			_ = enc.Encode(map[string]any{
				"type": "ADDED",
				"object": VibeDBCluster{
					Metadata: ObjectMeta{Name: "c1", Namespace: "ns1", ResourceVersion: "10"},
					Spec:     VibeDBClusterSpec{Image: "vibedb:v1"},
				},
			})
			flusher.Flush()
			_ = enc.Encode(map[string]any{
				"type": "BOOKMARK",
				"object": VibeDBCluster{
					Metadata: ObjectMeta{ResourceVersion: "11"},
				},
			})
			flusher.Flush()
			_ = enc.Encode(map[string]any{
				"type": "ERROR",
				"object": K8sStatus{
					Status:  "Failure",
					Reason:  "Expired",
					Code:    http.StatusGone,
					Message: "too old resource version",
				},
			})
			flusher.Flush()
			return

		case strings.Contains(r.URL.Path, "/statefulsets"):
			var sts StatefulSet
			_ = json.NewDecoder(r.Body).Decode(&sts)
			mu.Lock()
			defer mu.Unlock()
			if r.Method == http.MethodPatch {
				if !stsExists {
					w.WriteHeader(http.StatusNotFound)
					_ = json.NewEncoder(w).Encode(K8sStatus{Reason: "NotFound", Code: 404})
					return
				}
				sawVCTInPatch = len(sts.Spec.VolumeClaimTemplates) > 0
				_ = json.NewEncoder(w).Encode(&sts)
				return
			}
			if r.Method == http.MethodPost {
				stsExists = true
				sawVCTInCreate = len(sts.Spec.VolumeClaimTemplates) > 0
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(&sts)
				return
			}

		case strings.Contains(r.URL.Path, "/pods/") && r.Method == http.MethodDelete:
			mu.Lock()
			deletedGraceSec = r.URL.Query().Get("gracePeriodSeconds")
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	client, err := NewHTTPKubeClient(KubeClientConfig{BaseURL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}

	// Verify WatchClusters decodes ADDED, BOOKMARK, and 410 Gone ERROR.
	evCh, err := client.WatchClusters(t.Context(), "ns1", "9")
	if err != nil {
		t.Fatalf("WatchClusters: %v", err)
	}
	var got []WatchEvent
	for ev := range evCh {
		got = append(got, ev)
	}
	if len(got) != 3 {
		t.Fatalf("expected 3 watch events, got %d", len(got))
	}
	if got[0].Type != WatchAdded || got[0].Cluster == nil || got[0].Cluster.Metadata.Name != "c1" {
		t.Fatalf("unexpected event 0: %+v", got[0])
	}
	if got[1].Type != WatchBookmark || got[1].Cluster == nil || got[1].Cluster.Metadata.ResourceVersion != "11" {
		t.Fatalf("unexpected event 1: %+v", got[1])
	}
	if got[2].Type != WatchError || !IsGone(got[2].Err) {
		t.Fatalf("expected 410 Gone error event, got %+v", got[2])
	}

	// Verify ApplyStatefulSet sends VolumeClaimTemplates on CREATE and omits them on PATCH.
	sts := &StatefulSet{
		Metadata: ObjectMeta{Name: "c1-shards", Namespace: "ns1"},
		Spec: StatefulSetSpec{
			Replicas: int32Ptr(3),
			VolumeClaimTemplates: []PersistentVolumeClaimTemplate{
				{Metadata: ObjectMeta{Name: "data"}},
			},
		},
	}
	if _, err := client.ApplyStatefulSet(t.Context(), sts); err != nil {
		t.Fatalf("ApplyStatefulSet create: %v", err)
	}
	if _, err := client.ApplyStatefulSet(t.Context(), sts); err != nil {
		t.Fatalf("ApplyStatefulSet patch: %v", err)
	}
	mu.Lock()
	if !sawVCTInCreate || sawVCTInPatch {
		t.Fatalf("expected VCT in create (true) and omitted in patch (false), got create=%t patch=%t", sawVCTInCreate, sawVCTInPatch)
	}
	mu.Unlock()

	if err := client.DeletePod(t.Context(), "ns1", "c1-shards-2", int64Ptr(45)); err != nil {
		t.Fatalf("DeletePod: %v", err)
	}
	mu.Lock()
	if deletedGraceSec != "45" {
		t.Fatalf("expected gracePeriodSeconds=45, got %q", deletedGraceSec)
	}
	mu.Unlock()
}

func TestHTTPClusterAdminClientAllEndpoints(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	var called []string
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		called = append(called, r.Method+" "+r.URL.Path)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/admin/quorum":
			_ = json.NewEncoder(w).Encode(ClusterQuorumStatus{
				QuorumHealthy: true,
				LeaderPod:     "demo-shards-0",
				TotalVoters:   3,
				HealthyVoters: 3,
				ActiveVersion: "v1.2.3",
			})
		case "/v1/admin/pods/demo-shards-1/health":
			_ = json.NewEncoder(w).Encode(ShardMemberHealth{
				PodName:  "demo-shards-1",
				Role:     ShardRoleFollower,
				Healthy:  true,
				CaughtUp: true,
			})
		case "/v1/admin/pods/demo-shards-0/transfer-and-drain",
			"/v1/admin/nodes/join",
			"/v1/admin/nodes/drain-and-remove":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/v1/admin/backups/status":
			_ = json.NewEncoder(w).Encode(BackupStatus{
				Healthy:        true,
				LastBackupTime: &now,
				LastBackupURI:  "s3://vibedb-backups/snap-1",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	admin := NewHTTPClusterAdminClient(HTTPClusterAdminConfig{
		EndpointResolver: func(*VibeDBCluster) string { return srv.URL },
		BearerToken:      "admin-secret",
	})
	cl := &VibeDBCluster{Metadata: ObjectMeta{Name: "demo", Namespace: "vibedb"}}

	q, err := admin.GetQuorumStatus(t.Context(), cl)
	if err != nil || !q.QuorumHealthy || q.LeaderPod != "demo-shards-0" {
		t.Fatalf("GetQuorumStatus: %+v err=%v", q, err)
	}
	h, err := admin.GetPodHealth(t.Context(), cl, "demo-shards-1")
	if err != nil || !h.CaughtUp || h.Role != ShardRoleFollower {
		t.Fatalf("GetPodHealth: %+v err=%v", h, err)
	}
	if err := admin.TransferLeadershipAndDrain(t.Context(), cl, "demo-shards-0", 30*time.Second); err != nil {
		t.Fatalf("TransferLeadershipAndDrain: %v", err)
	}
	if err := admin.JoinNode(t.Context(), cl, "demo-shards-3"); err != nil {
		t.Fatalf("JoinNode: %v", err)
	}
	if err := admin.DrainAndRemoveNode(t.Context(), cl, "demo-shards-3", 30*time.Second); err != nil {
		t.Fatalf("DrainAndRemoveNode: %v", err)
	}
	bs, err := admin.VerifyBackup(t.Context(), cl)
	if err != nil || !bs.Healthy || bs.LastBackupTime == nil || !bs.LastBackupTime.Equal(now) {
		t.Fatalf("VerifyBackup: %+v err=%v", bs, err)
	}
	if len(called) != 6 {
		t.Fatalf("expected 6 admin RPCs, got %v", called)
	}
}

func TestWorkQueueDeduplicationBackoffAndShutdown(t *testing.T) {
	q := NewWorkQueue(5*time.Millisecond, 20*time.Millisecond)
	defer q.ShutDown()

	k := NamespacedName{Namespace: "ns", Name: "db"}
	q.Add(k)
	q.Add(k) // deduplicated
	if q.Len() != 1 {
		t.Fatalf("expected deduplicated queue len 1, got %d", q.Len())
	}

	got, ok := q.Get(t.Context())
	if !ok || got != k {
		t.Fatalf("Get: got=%v ok=%v", got, ok)
	}
	// Adding while processing marks dirty and re-enqueues on Done.
	q.Add(k)
	if q.Len() != 0 {
		t.Fatalf("key should not re-enter queue while still processing")
	}
	q.Done(k)
	if q.Len() != 1 {
		t.Fatalf("expected dirty key re-enqueued after Done, len=%d", q.Len())
	}
	got, ok = q.Get(t.Context())
	if !ok || got != k {
		t.Fatalf("second Get failed")
	}
	q.Done(k)

	// Exponential backoff & Forget.
	d1 := q.AddRateLimited(k)
	d2 := q.AddRateLimited(k)
	d3 := q.AddRateLimited(k)
	if d1 != 5*time.Millisecond || d2 != 10*time.Millisecond || d3 != 20*time.Millisecond {
		t.Fatalf("unexpected backoff sequence: %v, %v, %v", d1, d2, d3)
	}
	if q.NumRequeues(k) != 3 {
		t.Fatalf("expected 3 requeues, got %d", q.NumRequeues(k))
	}
	q.Forget(k)
	if q.NumRequeues(k) != 0 {
		t.Fatalf("expected 0 requeues after Forget")
	}

	// Consume delayed item and verify clean ShutDown unblocks Get.
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	got, ok = q.Get(ctx)
	if !ok || got != k {
		t.Fatalf("expected delayed item after backoff, got=%v ok=%v", got, ok)
	}
	q.Done(k)

	q.ShutDown()
	if _, ok := q.Get(t.Context()); ok {
		t.Fatal("Get must return ok=false after ShutDown")
	}
}
