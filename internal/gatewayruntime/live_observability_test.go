package gatewayruntime

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb-ext/statstatements"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/telemetry"
)

func TestLiveObservabilityZeroAllocWhenDisabled(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")

	rt, err := Open(context.Background(), Config{
		CatalogPath:      runtimeLifecycleCatalog(t),
		DevStaticCatalog: true,
		DevPlaintext:     true,
		Listener:         newBlockingRuntimeListener(),
		Observability: ObservabilityConfig{
			NodeName:       "gw-noop",
			DisableOTLPEnv: true,
		},
		Logf: func(string, ...any) {},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = rt.Close() })

	if rt.Tracer() == nil {
		t.Fatal("expected non-nil noop tracer")
	}
	if rt.Tracer().Enabled() {
		t.Fatal("expected tracer to be disabled when OTLPEndpoint is empty")
	}
	if rt.Observability().OTLPExporter() != nil {
		t.Fatal("expected nil OTLPExporter when OTLPEndpoint is empty")
	}

	baseCtx := context.Background()
	allocs := testing.AllocsPerRun(1000, func() {
		ctx, span := rt.StartQuerySpan(baseCtx, "sql.select")
		if span.IsRecording() {
			t.Fatal("noop span must not record")
		}
		if ctx != baseCtx {
			t.Fatal("noop StartQuerySpan must return input ctx unchanged")
		}
		span.End()
	})
	if allocs != 0 {
		t.Fatalf("StartQuerySpan when disabled allocated %v allocs/op, want 0", allocs)
	}

	// Verify nil-receiver safety is also 0-alloc.
	var nilRT *Runtime
	nilAllocs := testing.AllocsPerRun(1000, func() {
		_, span := nilRT.StartQuerySpan(baseCtx, "sql.select")
		span.End()
	})
	if nilAllocs != 0 {
		t.Fatalf("nil Runtime StartQuerySpan allocated %v allocs/op, want 0", nilAllocs)
	}
}

func TestLiveObservabilityTwoPeerClusterFanOutOTLPExportAndMetrics(t *testing.T) {
	if !observabilityClusterAggregationEnabled {
		t.Skip("cluster aggregation is disabled in noext builds")
	}
	// Capture OTLP/HTTP JSON trace payloads in a live test collector.
	type otlpAnyVal struct {
		StringValue *string `json:"stringValue,omitempty"`
	}
	type otlpKV struct {
		Key   string     `json:"key"`
		Value otlpAnyVal `json:"value"`
	}
	type otlpSpanDoc struct {
		Name string `json:"name"`
	}
	type otlpReqDoc struct {
		ResourceSpans []struct {
			Resource struct {
				Attributes []otlpKV `json:"attributes"`
			} `json:"resource"`
			ScopeSpans []struct {
				Spans []otlpSpanDoc `json:"spans"`
			} `json:"scopeSpans"`
		} `json:"resourceSpans"`
	}

	var collectorMu sync.Mutex
	var receivedSpans []string
	var receivedServices []string
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var doc otlpReqDoc
		if err := json.Unmarshal(body, &doc); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		collectorMu.Lock()
		for _, rs := range doc.ResourceSpans {
			for _, attr := range rs.Resource.Attributes {
				if attr.Key == "service.name" && attr.Value.StringValue != nil {
					receivedServices = append(receivedServices, *attr.Value.StringValue)
				}
			}
			for _, ss := range rs.ScopeSpans {
				for _, sp := range ss.Spans {
					receivedSpans = append(receivedSpans, sp.Name)
				}
			}
		}
		collectorMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	catalogPath := runtimeLifecycleCatalog(t)

	// Start peer gateway 2 with live observability HTTP server (tracing disabled).
	gw2, err := Open(context.Background(), Config{
		CatalogPath:              catalogPath,
		DevStaticCatalog:         true,
		DevPlaintext:             true,
		Listener:                 newBlockingRuntimeListener(),
		MetricsHTTPListenAddress: "127.0.0.1:0",
		Observability: ObservabilityConfig{
			NodeName:          "gw-2",
			DisableOTLPEnv:    true,
			StatStatementsMax: 128,
		},
		Logf: func(string, ...any) {},
	})
	if err != nil {
		t.Fatalf("Open gw2: %v", err)
	}
	gw2ServeDone := make(chan error, 1)
	go func() { gw2ServeDone <- gw2.Serve(context.Background()) }()
	t.Cleanup(func() {
		_ = gw2.Drain(context.Background())
		<-gw2ServeDone
		_ = gw2.Close()
	})
	awaitRuntimeSignal(t, gw2.Ready(), "gw2 ready")
	if gw2.ObservabilityListener() == nil {
		t.Fatal("gw2 observability listener was not started")
	}
	gw2BaseURL := "http://" + gw2.ObservabilityListener().Addr().String()

	gw2.RecordQueryStat("prod", "app", "SELECT * FROM users WHERE id = 99", 40*time.Millisecond, 2, nil)
	gw2.RecordQueryStat("prod", "app", "UPDATE ledger SET bal = 50 WHERE id = 7", 12*time.Millisecond, 1, errors.New("serialization failure"))
	gw2.ActivityTracker().Upsert(statstatements.ActivityEntry{
		PID:       2001,
		User:      "batch",
		State:     "idle in transaction",
		Query:     "BEGIN; UPDATE ledger ...",
		TxAgeMs:   12_000,
		WaitEvent: "ClientRead",
	})

	// Start primary gateway 1 with OTLP tracing enabled + peer fan-out to gw2.
	gw1, err := Open(context.Background(), Config{
		CatalogPath:              catalogPath,
		DevStaticCatalog:         true,
		DevPlaintext:             true,
		Listener:                 newBlockingRuntimeListener(),
		MetricsHTTPListenAddress: "127.0.0.1:0",
		Observability: ObservabilityConfig{
			NodeName:                   "gw-1",
			OTLPEndpoint:               collector.URL + "/v1/traces",
			OTLPServiceName:            "vibedb-gateway-live-test",
			OTLPSampleRatio:            1.0,
			OTLPSampleRatioSet:         true,
			OTLPMaxQueueSize:           128,
			OTLPBatchSize:              4,
			OTLPFlushInterval:          15 * time.Millisecond,
			StatStatementsMax:          128,
			PeerObservabilityEndpoints: []string{gw2BaseURL},
		},
		Logf: func(string, ...any) {},
	})
	if err != nil {
		t.Fatalf("Open gw1: %v", err)
	}
	gw1ServeDone := make(chan error, 1)
	go func() { gw1ServeDone <- gw1.Serve(context.Background()) }()
	awaitRuntimeSignal(t, gw1.Ready(), "gw1 ready")
	if gw1.ObservabilityListener() == nil {
		t.Fatal("gw1 observability listener was not started")
	}
	gw1BaseURL := "http://" + gw1.ObservabilityListener().Addr().String()

	// Record local statements, activity, and a custom query span on gw1.
	_, qSpan := gw1.StartQuerySpan(context.Background(), "gateway.sql.query",
		telemetry.WithSpanKind(telemetry.SpanKindServer),
		telemetry.WithAttributes(telemetry.AttrString("db.system", "postgresql")),
	)
	if !qSpan.IsRecording() {
		t.Fatal("expected recording span when OTLP endpoint is configured")
	}
	gw1.RecordQueryStat("prod", "app", "SELECT * FROM users WHERE id = 1", 10*time.Millisecond, 1, nil)
	gw1.RecordQueryStat("prod", "app", "SELECT * FROM users WHERE id = 2", 20*time.Millisecond, 1, nil)
	qSpan.SetStatus(telemetry.StatusOK, "")
	qSpan.End()

	gw1.ActivityTracker().Upsert(statstatements.ActivityEntry{
		PID:     1001,
		User:    "app",
		State:   "active",
		Query:   "SELECT * FROM orders",
		TxAgeMs: 250,
	})

	client := &http.Client{Timeout: 3 * time.Second}

	// 1. /healthz and /readyz on gw1.
	for _, path := range []string{"/healthz", "/readyz"} {
		resp, err := client.Get(gw1BaseURL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", path, resp.StatusCode)
		}
	}

	// 2. Cluster-wide /debug/v1/stat_statements?cluster=true across gw1 + gw2.
	resp, err := client.Get(gw1BaseURL + "/debug/v1/stat_statements?cluster=true&sort=calls&limit=10")
	if err != nil {
		t.Fatalf("GET cluster stat_statements: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("cluster stat_statements HTTP %d: %s", resp.StatusCode, string(body))
	}
	var stResp StatStatementsHTTPResponse
	if err := json.Unmarshal(body, &stResp); err != nil {
		t.Fatalf("unmarshal stat_statements: %v\n%s", err, string(body))
	}
	if !stResp.Cluster || stResp.Count != 2 || len(stResp.NodeErrors) != 0 {
		t.Fatalf("unexpected cluster stat_statements: %+v", stResp)
	}
	if stResp.Statements[0].Calls != 3 || stResp.Statements[0].TotalExecTimeNs != int64(70*time.Millisecond) {
		t.Fatalf("merged top statement mismatch: %+v", stResp.Statements[0])
	}
	if len(stResp.Statements[0].Nodes) != 2 || stResp.Statements[0].Nodes[0] != "gw-1" || stResp.Statements[0].Nodes[1] != "gw-2" {
		t.Fatalf("merged nodes = %v, want [gw-1 gw-2]", stResp.Statements[0].Nodes)
	}

	// 3. Cluster-wide /debug/v1/stat_activity?cluster=true across gw1 + gw2.
	resp, err = client.Get(gw1BaseURL + "/debug/v1/stat_activity?cluster=true")
	if err != nil {
		t.Fatalf("GET cluster stat_activity: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("cluster stat_activity HTTP %d: %s", resp.StatusCode, string(body))
	}
	var actResp StatActivityHTTPResponse
	if err := json.Unmarshal(body, &actResp); err != nil {
		t.Fatalf("unmarshal stat_activity: %v\n%s", err, string(body))
	}
	if !actResp.Cluster || actResp.Count != 2 || actResp.Activity[0].PID != 2001 || actResp.Activity[0].Node != "gw-2" {
		t.Fatalf("unexpected cluster stat_activity: %+v", actResp)
	}

	// 4. Flush OTLP spans and verify /metrics exports vibedb_stat_statements_* and vibedb_otel_*.
	flushCtx, cancelFlush := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelFlush()
	if err := gw1.Observability().OTLPExporter().ForceFlush(flushCtx); err != nil {
		t.Fatalf("OTLP ForceFlush: %v", err)
	}

	resp, err = client.Get(gw1BaseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	metricsBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics HTTP %d", resp.StatusCode)
	}
	metricsBody := string(metricsBytes)
	for _, want := range []string{
		"vibedb_stat_statements_tracked 1\n",
		"vibedb_stat_statements_calls_total 2\n",
		"vibedb_stat_statements_errors_total 0\n",
		"vibedb_stat_statements_exec_duration_seconds_count 2\n",
		"vibedb_otel_spans_enqueued_total ",
		"vibedb_otel_spans_exported_total ",
		"vibedb_otel_spans_dropped_total 0\n",
		"vibedb_otel_export_errors_total 0\n",
		"vibedb_otel_queue_capacity 128\n",
	} {
		if !strings.Contains(metricsBody, want) {
			t.Fatalf("/metrics missing %q\nbody:\n%s", want, metricsBody)
		}
	}

	// 5. Cluster-wide reset clears both gateways.
	resp, err = client.Post(gw1BaseURL+"/debug/v1/stat_statements/reset?cluster=true", "application/json", nil)
	if err != nil {
		t.Fatalf("POST cluster reset: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST cluster reset HTTP %d", resp.StatusCode)
	}
	if len(gw1.StatStatements().Snapshot(statstatements.SnapshotOptions{})) != 0 ||
		len(gw2.StatStatements().Snapshot(statstatements.SnapshotOptions{})) != 0 {
		t.Fatal("expected both gateways to clear statement registries after cluster reset")
	}

	// 6. Clean drain & close flushes remaining OTLP spans and stops the exporter cleanly.
	if err := gw1.Drain(context.Background()); err != nil {
		t.Fatalf("gw1 Drain: %v", err)
	}
	<-gw1ServeDone
	if err := gw1.Close(); err != nil {
		t.Fatalf("gw1 Close: %v", err)
	}

	collectorMu.Lock()
	defer collectorMu.Unlock()
	if len(receivedSpans) == 0 {
		t.Fatal("OTLP collector received 0 spans")
	}
	foundQuerySpan := false
	foundHTTPSpan := false
	for _, name := range receivedSpans {
		if name == "gateway.sql.query" {
			foundQuerySpan = true
		}
		if strings.Contains(name, "/debug/v1/stat_statements") {
			foundHTTPSpan = true
		}
	}
	if !foundQuerySpan {
		t.Fatalf("OTLP collector missing gateway.sql.query span; got %v", receivedSpans)
	}
	if !foundHTTPSpan {
		t.Fatalf("OTLP collector missing HTTP middleware span; got %v", receivedSpans)
	}
	foundService := false
	for _, svc := range receivedServices {
		if svc == "vibedb-gateway-live-test" {
			foundService = true
			break
		}
	}
	if !foundService {
		t.Fatalf("OTLP collector missing service.name=vibedb-gateway-live-test; got %v", receivedServices)
	}
}

func TestLiveObservabilityDiskGuardMetricsExport(t *testing.T) {
	const total = uint64(100) << 30 // 100 GiB
	var avail = uint64(50) << 30    // 50% used -> Normal
	var probeMu sync.Mutex

	dg := resourceguard.NewDiskSpaceGuard(resourceguard.DiskSpaceOptions{
		Paths:              []string{"/var/lib/vibedb/data"},
		HardReserveBytes:   256 << 20,
		SoftReserveBytes:   512 << 20,
		HardReservePercent: 8,  // 92% used
		SoftReservePercent: 15, // 85% used
		DisableHysteresis:  true,
		Probe: func(string) (resourceguard.DiskStat, error) {
			probeMu.Lock()
			a := avail
			probeMu.Unlock()
			return resourceguard.DiskStat{TotalBytes: total, AvailableBytes: a, FreeBytes: a}, nil
		},
	})
	guard := resourceguard.New(resourceguard.Options{DiskGuard: dg})

	rt, err := Open(context.Background(), Config{
		CatalogPath:              runtimeLifecycleCatalog(t),
		DevStaticCatalog:         true,
		DevPlaintext:             true,
		Listener:                 newBlockingRuntimeListener(),
		MetricsHTTPListenAddress: "127.0.0.1:0",
		ResourceGuard:            guard,
		Observability:            ObservabilityConfig{NodeName: "gw-disk", DisableOTLPEnv: true},
		Logf:                     func(string, ...any) {},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- rt.Serve(context.Background()) }()
	t.Cleanup(func() {
		_ = rt.Drain(context.Background())
		<-serveDone
		_ = rt.Close()
	})
	awaitRuntimeSignal(t, rt.Ready(), "gw-disk ready")

	metricsURL := "http://" + rt.ObservabilityListener().Addr().String() + "/metrics"
	scrape := func() string {
		t.Helper()
		resp, err := http.Get(metricsURL)
		if err != nil {
			t.Fatalf("GET /metrics: %v", err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return string(b)
	}

	// Normal tier (50% used).
	body := scrape()
	for _, want := range []string{
		"vibedb_disk_guard_tier 0\n",
		fmt.Sprintf("vibedb_disk_guard_free_bytes %d\n", uint64(50)<<30),
		"vibedb_disk_guard_used_ratio 0.500000\n",
		`vibedb_disk_guard_rejections_total{class="user"} 0`,
		`vibedb_disk_guard_rejections_total{class="bulk"} 0`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("normal /metrics missing %q\n%s", want, body)
		}
	}

	// Transition to HardReserve (95% used -> 5 GiB free) and trigger one user rejection.
	probeMu.Lock()
	avail = uint64(5) << 30
	probeMu.Unlock()
	dg.Refresh()
	if err := guard.AdmitWrite(); !errors.Is(err, resourceguard.ErrDiskHardReserve) {
		t.Fatalf("AdmitWrite in HardReserve = %v, want ErrDiskHardReserve", err)
	}
	if err := guard.AdmitWriteClass(resourceguard.WriteClassCritical); err != nil {
		t.Fatalf("AdmitWriteClass(Critical) in HardReserve = %v, want nil", err)
	}

	body = scrape()
	for _, want := range []string{
		"vibedb_disk_guard_tier 2\n",
		fmt.Sprintf("vibedb_disk_guard_free_bytes %d\n", uint64(5)<<30),
		"vibedb_disk_guard_used_ratio 0.950000\n",
		`vibedb_disk_guard_rejections_total{class="user"} 1`,
		`vibedb_resource_watermark_tripped{kind="disk"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("hard_reserve /metrics missing %q\n%s", want, body)
		}
	}
}

func TestLiveObservabilityFlagsAndEnvResolution(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4318")
	t.Setenv("OTEL_SERVICE_NAME", "custom-env-gw")
	t.Setenv("OTEL_TRACES_SAMPLER_ARG", "0.25")

	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	flags := RegisterObservabilityFlags(fs, "vibedb-gateway")
	if err := fs.Parse([]string{
		"--stat-statements-max=250",
		"--peer-observability-endpoint=http://127.0.0.1:9101/",
		"--peer-observability-endpoint=http://127.0.0.1:9102,http://127.0.0.1:9101",
	}); err != nil {
		t.Fatalf("Parse: %v", err)
	}
	cfg, err := flags.Config()
	if err != nil {
		t.Fatalf("Config: %v", err)
	}
	if cfg.OTLPServiceName != "custom-env-gw" {
		t.Fatalf("OTLPServiceName = %q, want custom-env-gw", cfg.OTLPServiceName)
	}
	if cfg.OTLPSampleRatio != 0.25 || !cfg.OTLPSampleRatioSet {
		t.Fatalf("OTLPSampleRatio = %v (set=%v), want 0.25 (set=true)", cfg.OTLPSampleRatio, cfg.OTLPSampleRatioSet)
	}
	if cfg.StatStatementsMax != 250 {
		t.Fatalf("StatStatementsMax = %d, want 250", cfg.StatStatementsMax)
	}
	if len(cfg.PeerObservabilityEndpoints) != 2 ||
		cfg.PeerObservabilityEndpoints[0] != "http://127.0.0.1:9101" ||
		cfg.PeerObservabilityEndpoints[1] != "http://127.0.0.1:9102" {
		t.Fatalf("PeerObservabilityEndpoints = %v", cfg.PeerObservabilityEndpoints)
	}

	obs, err := NewLiveObservability(cfg)
	if err != nil {
		t.Fatalf("NewLiveObservability: %v", err)
	}
	defer func() { _ = obs.Shutdown(context.Background()) }()
	if !obs.TracingEnabled() || obs.OTLPExporter().Endpoint() != "http://127.0.0.1:4318/v1/traces" {
		t.Fatalf("expected OTLP endpoint http://127.0.0.1:4318/v1/traces, got enabled=%v ep=%q",
			obs.TracingEnabled(), obs.OTLPExporter().Endpoint())
	}

	// Explicit invalid flags fail validation.
	for _, badArgs := range [][]string{
		{"--otel-sample-ratio=-0.1"},
		{"--otel-sample-ratio=1.5"},
		{"--stat-statements-max=-5"},
	} {
		badFS := flag.NewFlagSet("bad", flag.ContinueOnError)
		badFS.SetOutput(io.Discard)
		badFlags := RegisterObservabilityFlags(badFS, "vibedb-gateway")
		if err := badFS.Parse(badArgs); err != nil {
			t.Fatalf("unexpected parse err for %v: %v", badArgs, err)
		}
		if _, err := badFlags.Config(); err == nil {
			t.Fatalf("expected validation error for args %v", badArgs)
		}
	}
}
