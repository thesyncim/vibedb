package gatewayruntime

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/controllerlease"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/pgwire"
)

func TestObservabilityExportsHotShardUnsplittableMetrics(t *testing.T) {
	metrics := new(gatewayControllerMetrics)
	metrics.observeHotShardUnsplittable(2, 5)
	// A rebuilt controller reports from zero; the process counter keeps
	// everything already reported while the gauge follows the latest cut.
	metrics.observeHotShardUnsplittable(1, 3)
	rec := httptest.NewRecorder()
	NewObservabilityHandler(ObservabilitySource{
		Controller: func() *gatewayControllerMetrics { return metrics },
	}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		"# TYPE vibedb_hot_shard_unsplittable_sources gauge",
		"vibedb_hot_shard_unsplittable_sources 1\n",
		"# TYPE vibedb_hot_shard_unsplittable_windows_total counter",
		"vibedb_hot_shard_unsplittable_windows_total 8\n",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q\nfull body:\n%s", want, body)
		}
	}
}

func TestObservabilityExportsReplicaReadServingMetrics(t *testing.T) {
	rec := httptest.NewRecorder()
	NewObservabilityHandler(ObservabilitySource{
		ReadServing: func() gateway.ReplicatedReadServingSnapshot {
			return gateway.ReplicatedReadServingSnapshot{StaleFollowerClosed: 7, StaleLeaderClosed: 2,
				StaleLeaderFallback: 3, FollowerServedFollower: 5, FollowerServedLeader: 1,
				StaleProbeHedges: 9, StaleProbeHedgeWins: 4, FollowerProbeHedges: 8, FollowerProbeHedgeWins: 6,
				LeaderHedges:    gateway.LeaderCallCounters{Barrier: 3, Read: 2, Proposal: 1},
				LeaderHedgeWins: gateway.LeaderCallCounters{Barrier: 2, Proposal: 1},
				LeaderAborts:    gateway.LeaderCallCounters{Barrier: 2}}
		},
	}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		"# TYPE vibedb_gateway_stale_reads_total counter\n",
		"vibedb_gateway_stale_reads_total{served=\"follower_closed\"} 7\n",
		"vibedb_gateway_stale_reads_total{served=\"leader_closed\"} 2\n",
		"vibedb_gateway_stale_reads_total{served=\"leader_fallback\"} 3\n",
		"# TYPE vibedb_gateway_follower_reads_total counter\n",
		"vibedb_gateway_follower_reads_total{served=\"follower\"} 5\n",
		"vibedb_gateway_follower_reads_total{served=\"leader\"} 1\n",
		"# TYPE vibedb_gateway_replica_probe_hedges_total counter\n",
		"vibedb_gateway_replica_probe_hedges_total{policy=\"stale\"} 9\n",
		"vibedb_gateway_replica_probe_hedges_total{policy=\"follower\"} 8\n",
		"# TYPE vibedb_gateway_replica_probe_hedge_wins_total counter\n",
		"vibedb_gateway_replica_probe_hedge_wins_total{policy=\"stale\"} 4\n",
		"vibedb_gateway_replica_probe_hedge_wins_total{policy=\"follower\"} 6\n",
		"# TYPE vibedb_gateway_leader_request_hedges_total counter\n",
		"vibedb_gateway_leader_request_hedges_total{class=\"barrier\"} 3\n",
		"vibedb_gateway_leader_request_hedges_total{class=\"read\"} 2\n",
		"vibedb_gateway_leader_request_hedges_total{class=\"proposal\"} 1\n",
		"vibedb_gateway_leader_request_hedge_wins_total{class=\"barrier\"} 2\n",
		"vibedb_gateway_leader_request_hedge_wins_total{class=\"proposal\"} 1\n",
		"# TYPE vibedb_gateway_leader_request_aborts_total counter\n",
		"vibedb_gateway_leader_request_aborts_total{class=\"barrier\"} 2\n",
		"vibedb_gateway_leader_request_aborts_total{class=\"read\"} 0\n",
		"vibedb_gateway_leader_request_aborts_total{class=\"proposal\"} 0\n",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q\nfull body:\n%s", want, body)
		}
	}
}

func TestObservabilityHandlerHealthzReadyzAndMethodEnforcement(t *testing.T) {
	alive := true
	ready := true
	reason := ""
	h := NewObservabilityHandler(ObservabilitySource{
		Alive: func() bool { return alive },
		Ready: func() (bool, string) { return ready, reason },
		Metrics: func() gateway.MetricsSnapshot {
			return gateway.MetricsSnapshot{
				RouteSingle:   12,
				RouteTargeted: 3,
				ShardsFanned:  18,
				ReadLatency: gateway.LatencyHistogramSnapshot{
					Count: 3,
					SumUS: 1750,
					Buckets: [gateway.LatencyBucketCount]uint64{
						1, // <=50us
						0, // <=100us
						1, // <=250us
						0, // <=500us
						0, // <=1000us
						1, // <=2500us
					},
				},
				WriteLatency: gateway.LatencyHistogramSnapshot{
					Count: 1,
					SumUS: 6000000,
					Buckets: [gateway.LatencyBucketCount]uint64{
						0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
						1, // +Inf (>5s)
					},
				},
			}
		},
	})

	// 1. /healthz 200 OK
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != `{"status":"ok"}` {
		t.Fatalf("/healthz = %d %q", rec.Code, rec.Body.String())
	}

	// 2. /readyz 200 OK while ready, then 503 during drain while /healthz stays 200.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != `{"status":"ready"}` {
		t.Fatalf("/readyz = %d %q", rec.Code, rec.Body.String())
	}
	ready = false
	reason = "draining"
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), `"draining"`) {
		t.Fatalf("/readyz draining = %d %q", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/healthz during drain = %d, want 200", rec.Code)
	}

	// 3. /healthz returns 503 once closing.
	alive = false
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("/healthz closing = %d, want 503", rec.Code)
	}

	// 4. POST rejected with 405 Method Not Allowed.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/metrics", nil))
	if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != "GET, HEAD" {
		t.Fatalf("POST /metrics = %d Allow=%q", rec.Code, rec.Header().Get("Allow"))
	}

	// 5. /metrics emits valid cumulative Prometheus exposition format.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Fatalf("Content-Type = %q", ct)
	}
	body := rec.Body.String()
	for _, want := range []string{
		`vibedb_gateway_route_total{kind="single"} 12`,
		`vibedb_gateway_route_total{kind="targeted"} 3`,
		`vibedb_gateway_shards_fanned_total 18`,
		`# TYPE vibedb_gateway_read_duration_seconds histogram`,
		`vibedb_gateway_read_duration_seconds_bucket{le="0.00005"} 1`,
		`vibedb_gateway_read_duration_seconds_bucket{le="0.0001"} 1`,
		`vibedb_gateway_read_duration_seconds_bucket{le="0.00025"} 2`,
		`vibedb_gateway_read_duration_seconds_bucket{le="0.0025"} 3`,
		`vibedb_gateway_read_duration_seconds_bucket{le="+Inf"} 3`,
		`vibedb_gateway_read_duration_seconds_sum 0.00175`,
		`vibedb_gateway_read_duration_seconds_count 3`,
		`vibedb_gateway_write_duration_seconds_bucket{le="5"} 0`,
		`vibedb_gateway_write_duration_seconds_bucket{le="+Inf"} 1`,
		`vibedb_gateway_write_duration_seconds_sum 6`,
		`vibedb_gateway_write_duration_seconds_count 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q\nfull body:\n%s", want, body)
		}
	}

	// 6. Non-loopback plaintext observability address is rejected.
	if _, _, _, err := startGatewayObservabilityHTTP(t.Context(), "0.0.0.0:9090", nil, h, func(string, ...any) {}); err == nil {
		t.Fatal("expected non-loopback plaintext observability HTTP to be rejected")
	}

	// 7. Cluster version info & controller lease gauges are emitted in /metrics.
	h2 := NewObservabilityHandler(ObservabilitySource{
		ControllerLease: func() controllerlease.Status {
			return controllerlease.Status{Holder: "frontend-1", Epoch: 4, Leader: true}
		},
	})
	rec = httptest.NewRecorder()
	h2.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics (version+lease) = %d", rec.Code)
	}
	body2 := rec.Body.String()
	for _, want := range []string{
		`vibedb_controller_lease_leader{holder="frontend-1"} 1`,
		`vibedb_controller_lease_epoch{holder="frontend-1"} 4`,
		`vibedb_controller_lease_candidate{holder="frontend-1"} 1`,
		`vibedb_cluster_binary_version_info{current="1.1",min_supported="1.0",max_supported="1.1"} 1`,
	} {
		if !strings.Contains(body2, want) {
			t.Fatalf("/metrics missing %q\nfull body:\n%s", want, body2)
		}
	}
	if strings.Contains(body2, "vibedb_cluster_active_version_info") {
		t.Fatalf("/metrics exports an active cluster version no runtime component negotiates:\n%s", body2)
	}

	// 8. ResourceGuard watermarks and rejection counters are exported on /metrics.
	hRG := NewObservabilityHandler(ObservabilitySource{
		ResourceGuard: func() resourceguard.Snapshot {
			return resourceguard.Snapshot{
				MemoryBytes:      512 << 20,
				MemorySource:     resourceguard.MemorySourceResidentAnon,
				MaxMemoryBytes:   1 << 30,
				FreeDiskBytes:    10 << 30,
				MinFreeDiskBytes: 2 << 30,
				MemoryTripped:    false,
				DiskTripped:      true,
				MemoryRejections: 3,
				DiskRejections:   7,
			}
		},
	})
	rec = httptest.NewRecorder()
	hRG.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics (resourceguard) = %d", rec.Code)
	}
	rgBody := rec.Body.String()
	for _, want := range []string{
		`vibedb_resource_memory_bytes 536870912`,
		`vibedb_resource_memory_sample_source{source="rss_anon"} 1`,
		`vibedb_resource_memory_limit_bytes 1073741824`,
		`vibedb_resource_disk_free_bytes 10737418240`,
		`vibedb_resource_disk_min_free_bytes 2147483648`,
		`vibedb_resource_watermark_tripped{kind="memory"} 0`,
		`vibedb_resource_watermark_tripped{kind="disk"} 1`,
		`vibedb_resource_admission_rejections_total{kind="memory"} 3`,
		`vibedb_resource_admission_rejections_total{kind="disk"} 7`,
	} {
		if !strings.Contains(rgBody, want) {
			t.Fatalf("/metrics missing %q\nfull body:\n%s", want, rgBody)
		}
	}
	// Process descriptor and off-heap gauges are sampled on every scrape,
	// independent of whether a guard is configured.
	rec = httptest.NewRecorder()
	NewObservabilityHandler(ObservabilitySource{}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	processBody := rec.Body.String()
	processGauges := []string{"vibedb_resource_offheap_mapped_bytes "}
	if _, ok := resourceguard.OpenFDCount(); ok {
		processGauges = append(processGauges, "vibedb_process_open_fds ")
	}
	if _, ok := resourceguard.FDSoftLimit(); ok {
		processGauges = append(processGauges, "vibedb_process_fd_limit ")
	}
	for _, want := range processGauges {
		if !strings.Contains(processBody, want) {
			t.Fatalf("/metrics missing %q\nfull body:\n%s", want, processBody)
		}
	}

	// 9. PGWire live session & pg_stat_statements metrics are exported on /metrics.
	hPG := NewObservabilityHandler(ObservabilitySource{
		PGWire: func() pgwire.MetricsSnapshot {
			return pgwire.MetricsSnapshot{
				SessionsActive:          2,
				SessionsIdle:            5,
				SessionsIdleInTx:        1,
				SessionsIdleInTxAborted: 0,
				StatementsTracked:       14,
				StatementCallsTotal:     420,
				StatementRowsTotal:      1200,
				StatementExecNanosTotal: 2_500_000_000,
			}
		},
	})
	rec = httptest.NewRecorder()
	hPG.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics (pgwire) = %d", rec.Code)
	}
	pgBody := rec.Body.String()
	for _, want := range []string{
		`vibedb_pgwire_sessions{state="active"} 2`,
		`vibedb_pgwire_sessions{state="idle"} 5`,
		`vibedb_pgwire_sessions{state="idle_in_transaction"} 1`,
		`vibedb_pgwire_statements_tracked 14`,
		`vibedb_pgwire_statement_calls_total 420`,
		`vibedb_pgwire_statement_rows_total 1200`,
		`vibedb_pgwire_statement_exec_seconds_total 2.5`,
	} {
		if !strings.Contains(pgBody, want) {
			t.Fatalf("/metrics missing %q\nfull body:\n%s", want, pgBody)
		}
	}

	// 10. Interactive distributed transaction coordinator metrics are exported on /metrics.
	hTxn := NewObservabilityHandler(ObservabilitySource{
		InteractiveTxn: func() InteractiveTxnMetricsSnapshot {
			return InteractiveTxnMetricsSnapshot{
				Active: 3,
				Begun:  91,
				Reaped: 4,
			}
		},
	})
	rec = httptest.NewRecorder()
	hTxn.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics (interactive txn) = %d", rec.Code)
	}
	txnBody := rec.Body.String()
	for _, want := range []string{
		`vibedb_distributed_txn_active 3`,
		`vibedb_distributed_txn_begun_total 91`,
		`vibedb_distributed_txn_reaped_total 4`,
	} {
		if !strings.Contains(txnBody, want) {
			t.Fatalf("/metrics missing %q\nfull body:\n%s", want, txnBody)
		}
	}
}
