package kubeoperator

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func testValidConfig() Config {
	return Config{
		Namespace:         "vibedb-test",
		Image:             "ghcr.io/thesyncim/vibedb:v0.1.0",
		ShardNodeIDs:      [9]string{"00000000000000000000000000000001", "00000000000000000000000000000002", "00000000000000000000000000000003", "00000000000000000000000000000004", "00000000000000000000000000000005", "00000000000000000000000000000006", "00000000000000000000000000000007", "00000000000000000000000000000008", "00000000000000000000000000000009"},
		ManifestConfigMap: "vibedb-manifest",
		TLSSecret:         "vibedb-tls",
		GatewayConfigMap:  "vibedb-gw-config",
		GatewayTLSSecret:  "vibedb-gw-tls",
		StorageClass:      "standard",
		ShardStorage:      "10Gi",
		GatewayStorage:    "2Gi",
	}
}

func legacyPromEscape(v string) string {
	return strings.ReplaceAll(strings.ReplaceAll(v, "\n", ""), "\r", "")
}

func TestOperatorMetricsPrometheusParity(t *testing.T) {
	m := NewOperatorMetrics()
	m.ObserveReconcile("ns-a", "cluster-1", "success", 42*time.Millisecond, nil)
	m.ObserveReconcile("ns\nb", "cl\"us\\ter\r2", "error", 1500*time.Millisecond, fmt.Errorf("boom"))
	m.SetClusterPhase("ns-a", "cluster-1", PhaseRunning)
	m.SetClusterPhase("ns\nb", "cl\"us\\ter\r2", PhaseDegraded)
	m.IncWatchReconnect()

	got := m.RenderPrometheus()
	appended := m.AppendPrometheus(make([]byte, 0, 128))
	if !bytes.Equal(got, appended) {
		t.Fatalf("AppendPrometheus mismatch:\ngot:\n%s\nwant:\n%s", appended, got)
	}
	if !bytes.Contains(got, []byte(`namespace="nsb",cluster="cl\"us\\ter2"`)) {
		t.Fatalf("escaped label mismatch:\n%s", got)
	}
	if !bytes.Contains(got, []byte("vibedb_operator_watch_reconnects_total 1\n")) {
		t.Fatalf("watch reconnect count missing:\n%s", got)
	}

	// Ensure watchReconnects invalidates the cached snapshot without touching m.mu.
	m.IncWatchReconnect()
	got2 := m.RenderPrometheus()
	if !bytes.Contains(got2, []byte("vibedb_operator_watch_reconnects_total 2\n")) {
		t.Fatalf("watch reconnect cache invalidation failed:\n%s", got2)
	}

	// Ensure legacy escaping matches for tricky characters.
	for _, sample := range []string{"plain", "with\nline", "with\r\ncrlf", `quote"and\slash`, "unicode-αβ"} {
		want := fmt.Sprintf("%q", legacyPromEscape(sample))
		gotQ := string(appendPromQuoted(nil, sample))
		if gotQ != want {
			t.Fatalf("appendPromQuoted(%q) = %q, want %q", sample, gotQ, want)
		}
	}

	// Ensure callers mutating RenderPrometheus output cannot corrupt cached state.
	got2[0] = 'X'
	if m.RenderPrometheus()[0] != '#' {
		t.Fatal("RenderPrometheus returned aliased cached buffer")
	}

	m.ClearCluster("ns\nb", "cl\"us\\ter\r2")
	got3 := m.RenderPrometheus()
	if bytes.Contains(got3, []byte(`vibedb_operator_cluster_phase{namespace="nsb"`)) {
		t.Fatalf("ClearCluster did not invalidate snapshot:\n%s", got3)
	}
}

func TestWorkQueueRingBufferNoGrowth(t *testing.T) {
	q := NewWorkQueue(10*time.Millisecond, time.Second)
	defer q.ShutDown()
	ctx := context.Background()
	for i := range 5000 {
		key := NamespacedName{Namespace: "default", Name: fmt.Sprintf("c-%d", i%4)}
		q.Add(key)
		got, ok := q.Get(ctx)
		if !ok || got != key {
			t.Fatalf("Get(%d) = (%v, %v), want (%v, true)", i, got, ok, key)
		}
		q.Done(key)
	}
	if cap(q.queue) > 32 {
		t.Fatalf("WorkQueue backing slice grew to cap=%d, want <=32", cap(q.queue))
	}
	if q.Len() != 0 {
		t.Fatalf("WorkQueue Len=%d, want 0", q.Len())
	}
}

func TestKubeOperatorZeroAllocs(t *testing.T) {
	c := NewController(nil, NewReconciler(nil, nil, nil), ControllerConfig{})
	addr := "127.0.0.1:9090"
	c.boundAddr.Store(&addr)

	hc, err := NewHTTPKubeClient(KubeClientConfig{
		BaseURL:     "https://127.0.0.1:6443",
		BearerToken: "static-token-value",
		HTTPClient:  &http.Client{},
	})
	if err != nil {
		t.Fatal(err)
	}

	m := NewOperatorMetrics()
	m.ObserveReconcile("default", "alpha", "success", 25*time.Millisecond, nil)
	m.SetClusterPhase("default", "alpha", PhaseRunning)
	_ = m.cachedPrometheus()
	buf := make([]byte, 0, 4096)

	q := NewWorkQueue(10*time.Millisecond, time.Second)
	defer q.ShutDown()
	key := NamespacedName{Namespace: "default", Name: "alpha"}
	ctx := context.Background()
	// Warm map/ring slots.
	q.Add(key)
	_, _ = q.Get(ctx)
	q.Done(key)

	cfg := testValidConfig()
	var strSink string
	var bufSink []byte

	tests := []struct {
		name string
		fn   func()
	}{
		{"bound_metrics_addr", func() { strSink = c.BoundMetricsAddr() }},
		{"current_auth_header", func() { strSink = hc.currentAuthHeader() }},
		{"metrics_cached_prom", func() { bufSink = m.cachedPrometheus() }},
		{"metrics_append_prom", func() { buf = m.AppendPrometheus(buf) }},
		{"metrics_observe_existing", func() { m.ObserveReconcile("default", "alpha", "success", 25*time.Millisecond, nil) }},
		{"workqueue_add_get_done", func() {
			q.Add(key)
			_, _ = q.Get(ctx)
			q.Done(key)
		}},
		{"config_validate", func() {
			if err := cfg.validate(); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(500, tc.fn)
			if allocs != 0 {
				t.Fatalf("%s allocs = %.2f, want 0", tc.name, allocs)
			}
		})
	}
	_ = strSink
	_ = bufSink
}

func BenchmarkControllerBoundMetricsAddr(b *testing.B) {
	c := NewController(nil, NewReconciler(nil, nil, nil), ControllerConfig{})
	reqAddr := "127.0.0.1:9090"
	// Set via Run-equivalent initialization if on new or direct field.
	_ = reqAddr
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		var s string
		for pb.Next() {
			s = c.BoundMetricsAddr()
		}
		_ = s
	})
}

type discardResponseWriter struct {
	header http.Header
	code   int
}

func (d *discardResponseWriter) Header() http.Header         { return d.header }
func (d *discardResponseWriter) WriteHeader(statusCode int)  { d.code = statusCode }
func (d *discardResponseWriter) Write(p []byte) (int, error) { return len(p), nil }

func BenchmarkMetricsHandlerScrape(b *testing.B) {
	m := NewOperatorMetrics()
	for i := range 16 {
		ns := fmt.Sprintf("ns-%d", i/4)
		name := fmt.Sprintf("cluster-%02d", i)
		m.ObserveReconcile(ns, name, "success", time.Duration(i+1)*10*time.Millisecond, nil)
		if i%3 == 0 {
			m.ObserveReconcile(ns, name, "error", time.Duration(i+1)*20*time.Millisecond, fmt.Errorf("err"))
		}
		m.SetClusterPhase(ns, name, PhaseRunning)
	}
	handler := m.Handler()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		w := &discardResponseWriter{header: make(http.Header, 4)}
		for pb.Next() {
			handler.ServeHTTP(w, req)
		}
	})
}

func BenchmarkMetricsRenderDirty(b *testing.B) {
	m := NewOperatorMetrics()
	for i := range 16 {
		ns := fmt.Sprintf("ns-%d", i/4)
		name := fmt.Sprintf("cluster-%02d", i)
		m.ObserveReconcile(ns, name, "success", time.Duration(i+1)*10*time.Millisecond, nil)
		if i%3 == 0 {
			m.ObserveReconcile(ns, name, "error", time.Duration(i+1)*20*time.Millisecond, fmt.Errorf("err"))
		}
		m.SetClusterPhase(ns, name, PhaseRunning)
	}
	b.ReportAllocs()
	var sink []byte
	for b.Loop() {
		m.IncWatchReconnect()
		sink = m.RenderPrometheus()
	}
	_ = sink
}

func BenchmarkConfigValidate(b *testing.B) {
	cfg := testValidConfig()
	b.ReportAllocs()
	for b.Loop() {
		if err := cfg.validate(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkWorkQueueAddGetDone(b *testing.B) {
	q := NewWorkQueue(10*time.Millisecond, time.Second)
	defer q.ShutDown()
	ctx := context.Background()
	key := NamespacedName{Namespace: "default", Name: "alpha"}
	b.ReportAllocs()
	for b.Loop() {
		q.Add(key)
		_, _ = q.Get(ctx)
		q.Done(key)
	}
}
