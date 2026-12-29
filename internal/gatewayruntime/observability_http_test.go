package gatewayruntime

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb-ext/statstatements"
	"github.com/thesyncim/vibedb/internal/telemetry"
)

func TestObservabilityHTTPStatStatementsActivityResetAndPrometheus(t *testing.T) {
	if !observabilityClusterAggregationEnabled {
		t.Skip("cluster aggregation is disabled in noext builds")
	}
	// Set up an OTLP mock collector and exporter to verify OTel metrics in /metrics.
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	otlpExp, err := telemetry.NewOTLPExporter(telemetry.OTLPConfig{
		Endpoint:      collector.URL + "/v1/traces",
		ServiceName:   "vibedb-gateway-test",
		MaxQueueSize:  64,
		BatchSize:     8,
		FlushInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = otlpExp.Shutdown(ctx)
	}()

	tracer := telemetry.NewTracer(telemetry.TracerConfig{
		Sampler:  telemetry.AlwaysSample(),
		Exporter: otlpExp,
	})

	// Peer gateway 2.
	reg2 := statstatements.NewRegistry(128)
	reg2.RecordQuery("prod", "app", "SELECT * FROM users WHERE id = 99", 40*time.Millisecond, 2, nil)
	reg2.RecordQuery("prod", "app", "UPDATE ledger SET bal = 10 WHERE id = 5", 5*time.Millisecond, 1, errors.New("serialization failure"))

	act2 := statstatements.NewActivityTracker("gw-2")
	act2.Upsert(statstatements.ActivityEntry{
		PID: 2001, User: "batch", State: "idle in transaction", Query: "BEGIN; UPDATE ledger ...", TxAgeMs: 12_000, WaitEvent: "ClientRead",
	})

	peer2 := httptest.NewServer(NewDebugObservabilityHandler(DebugObservabilityConfig{
		NodeName:   "gw-2",
		Statements: reg2,
		Activity:   act2,
	}))
	defer peer2.Close()

	// Primary gateway 1 composed via NewFullObservabilityHandler.
	reg1 := statstatements.NewRegistry(128)
	reg1.RecordQuery("prod", "app", "SELECT * FROM users WHERE id = 1", 10*time.Millisecond, 1, nil)
	reg1.RecordQuery("prod", "app", "SELECT * FROM users WHERE id = 2", 20*time.Millisecond, 1, nil)

	act1 := statstatements.NewActivityTracker("gw-1")
	act1.Upsert(statstatements.ActivityEntry{
		PID: 1001, User: "app", State: "active", Query: "SELECT * FROM orders", TxAgeMs: 150,
	})

	handler := NewFullObservabilityHandler(
		ObservabilitySource{
			Alive: func() bool { return true },
			Ready: func() (bool, string) { return true, "" },
		},
		DebugObservabilityConfig{
			NodeName:     "gw-1",
			Statements:   reg1,
			Activity:     act1,
			PeerGateways: []string{peer2.URL},
			Tracer:       tracer,
			OTLPExporter: otlpExp,
		},
	)

	// 1. Local GET /debug/v1/stat_statements
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/v1/stat_statements?sort=total_time&limit=10", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("local stat_statements HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var localResp StatStatementsHTTPResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &localResp); err != nil {
		t.Fatal(err)
	}
	if localResp.Cluster || localResp.Count != 1 || localResp.Statements[0].Calls != 2 {
		t.Fatalf("unexpected local stat_statements response: %+v", localResp)
	}

	// 2. Cluster-wide GET /debug/v1/stat_statements?cluster=true&sort=calls
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/v1/stat_statements?cluster=true&sort=calls&limit=50", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("cluster stat_statements HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var clusterResp StatStatementsHTTPResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &clusterResp); err != nil {
		t.Fatal(err)
	}
	if !clusterResp.Cluster || clusterResp.Count != 2 {
		t.Fatalf("unexpected cluster stat_statements count: %+v", clusterResp)
	}
	// Merged SELECT * FROM users WHERE id = $1 has 3 calls (2 on gw-1 + 1 on gw-2).
	if clusterResp.Statements[0].Calls != 3 || clusterResp.Statements[0].TotalExecTimeNs != int64(70*time.Millisecond) {
		t.Fatalf("merged top statement mismatch: %+v", clusterResp.Statements[0])
	}
	if len(clusterResp.Statements[0].Nodes) != 2 {
		t.Fatalf("expected 2 merged nodes, got %v", clusterResp.Statements[0].Nodes)
	}

	// 3. Invalid sort / limit / method rejection.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/v1/stat_statements?sort=bogus", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid sort HTTP %d, want 400", rec.Code)
	}
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/v1/stat_statements?limit=-1", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid limit HTTP %d, want 400", rec.Code)
	}
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/v1/stat_statements/reset", nil))
	if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != http.MethodPost {
		t.Fatalf("GET reset HTTP %d Allow=%q, want 405 POST", rec.Code, rec.Header().Get("Allow"))
	}

	// 4. Cluster-wide GET /debug/v1/stat_activity?cluster=true
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/v1/stat_activity?cluster=true", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("cluster stat_activity HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var actResp StatActivityHTTPResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &actResp); err != nil {
		t.Fatal(err)
	}
	if !actResp.Cluster || actResp.Count != 2 || actResp.Activity[0].PID != 2001 || actResp.Activity[0].Node != "gw-2" {
		t.Fatalf("unexpected cluster stat_activity: %+v", actResp)
	}

	// Filter activity by min_age_ms.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/v1/stat_activity?cluster=true&min_age_ms=5000", nil))
	var filteredAct StatActivityHTTPResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &filteredAct); err != nil {
		t.Fatal(err)
	}
	if filteredAct.Count != 1 || filteredAct.Activity[0].PID != 2001 {
		t.Fatalf("filtered activity = %+v", filteredAct)
	}

	// 5. Prometheus /metrics exports statement latency/error AND OTel counters.
	flushCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = otlpExp.ForceFlush(flushCtx)

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics HTTP %d", rec.Code)
	}
	metricsBody := rec.Body.String()
	for _, want := range []string{
		"# TYPE vibedb_stat_statements_tracked gauge\nvibedb_stat_statements_tracked 1\n",
		"# TYPE vibedb_stat_statements_calls_total counter\nvibedb_stat_statements_calls_total 2\n",
		"# TYPE vibedb_stat_statements_errors_total counter\nvibedb_stat_statements_errors_total 0\n",
		"# TYPE vibedb_stat_statements_exec_duration_seconds histogram\n",
		"vibedb_stat_statements_exec_duration_seconds_count 2\n",
		"# TYPE vibedb_otel_spans_enqueued_total counter\n",
		"# TYPE vibedb_otel_spans_dropped_total counter\n",
		"# TYPE vibedb_otel_spans_exported_total counter\n",
		"# TYPE vibedb_otel_export_errors_total counter\n",
		"vibedb_otel_queue_capacity 64\n",
	} {
		if !strings.Contains(metricsBody, want) {
			t.Fatalf("/metrics missing %q\nfull body:\n%s", want, metricsBody)
		}
	}

	// 6. POST /debug/v1/stat_statements/reset?cluster=true clears both gateways.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/debug/v1/stat_statements/reset?cluster=true", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST reset HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var resetResp StatStatementsResetHTTPResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resetResp); err != nil {
		t.Fatal(err)
	}
	if !resetResp.Reset || !resetResp.Cluster || len(resetResp.NodeErrors) != 0 {
		t.Fatalf("unexpected reset response: %+v", resetResp)
	}
	if len(reg1.Snapshot(statstatements.SnapshotOptions{})) != 0 || len(reg2.Snapshot(statstatements.SnapshotOptions{})) != 0 {
		t.Fatal("expected both local and peer statement registries to be empty after cluster reset")
	}
}
