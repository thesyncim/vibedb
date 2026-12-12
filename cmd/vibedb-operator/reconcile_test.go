package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/kubeoperator"
)

func TestParseReconcileOptions(t *testing.T) {
	opts, err := parseReconcileOptions([]string{
		"--namespace=prod",
		"--resync-period=15s",
		"--metrics-addr=127.0.0.1:9090",
		"--kubeconfig=/tmp/kube.yaml",
		"--leader-elect=true",
		"--workers=4",
	})
	if err != nil {
		t.Fatalf("parseReconcileOptions: %v", err)
	}
	if opts.namespace != "prod" || opts.resyncPeriod != 15*time.Second ||
		opts.metricsAddr != "127.0.0.1:9090" || opts.kubeconfig != "/tmp/kube.yaml" ||
		!opts.leaderElect || opts.workers != 4 {
		t.Fatalf("unexpected parsed options: %+v", opts)
	}

	for _, bad := range [][]string{
		{"--in-cluster", "--kubeconfig=/tmp/kube.yaml"},
		{"--resync-period=0s"},
		{"--workers=0"},
		{"--admin-scheme=ftp"},
		{"--admin-port=0"},
		{"unexpected-positional"},
	} {
		if _, err := parseReconcileOptions(bad); err == nil {
			t.Fatalf("expected error for args %v", bad)
		}
	}
}

func TestRunReconcileWithKubeconfigAndGracefulShutdown(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/vibedbclusters") {
			if r.URL.Query().Get("watch") == "true" {
				flusher, _ := w.(http.Flusher)
				w.WriteHeader(http.StatusOK)
				flusher.Flush()
				<-r.Context().Done()
				return
			}
			_ = json.NewEncoder(w).Encode(kubeoperator.VibeDBClusterList{
				Metadata: kubeoperator.ListMeta{ResourceVersion: "1"},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	kubeconfigPath := filepath.Join(t.TempDir(), "kubeconfig")
	kubeconfigYAML := fmt.Sprintf(`apiVersion: v1
kind: Config
current-context: test
clusters:
  - name: test
    cluster:
      server: %s
contexts:
  - name: test
    context:
      cluster: test
      user: test
users:
  - name: test
    user:
      token: test-token
`, srv.URL)
	if err := os.WriteFile(kubeconfigPath, []byte(kubeconfigYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()

	err := runReconcile(ctx, reconcileOptions{
		namespace:    "vibedb",
		resyncPeriod: time.Hour,
		metricsAddr:  "127.0.0.1:0",
		kubeconfig:   kubeconfigPath,
		workers:      1,
		adminScheme:  "http",
		adminPort:    7401,
	})
	if err != nil {
		t.Fatalf("runReconcile failed: %v", err)
	}
}
