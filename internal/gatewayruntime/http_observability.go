package gatewayruntime

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clusterversion"
	"github.com/thesyncim/vibedb/internal/controllerlease"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rebalance"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
	"github.com/thesyncim/vibedb/pgwire"
)

const (
	observabilityReadHeaderTimeout = 5 * time.Second
	observabilityReadTimeout       = 10 * time.Second
	observabilityWriteTimeout      = 10 * time.Second
	observabilityIdleTimeout       = 30 * time.Second
	observabilityMaxHeaderBytes    = 8 << 10
	observabilityShutdownTimeout   = 5 * time.Second
)

// InteractiveTxnMetricsSnapshot reports live interactive distributed
// transaction coordinator counters for Prometheus exposition.
type InteractiveTxnMetricsSnapshot struct {
	Active int
	Begun  uint64
	Reaped uint64
}

// ObservabilitySource provides live gateway state to the HTTP observability
// handler (/healthz, /readyz, /metrics). All callbacks must be safe for
// concurrent invocation and non-blocking.
type ObservabilitySource struct {
	Alive           func() bool
	Ready           func() (bool, string)
	Metrics         func() gateway.MetricsSnapshot
	ReadServing     func() gateway.ReplicatedReadServingSnapshot
	Dist            func() *gateway.DistributedMetrics
	Controller      func() *gatewayControllerMetrics
	ControllerLease func() controllerlease.Status
	ResourceGuard   func() resourceguard.Snapshot
	DiskGuard       func() *resourceguard.DiskSpaceGuard
	PGWire          func() pgwire.MetricsSnapshot
	InteractiveTxn  func() InteractiveTxnMetricsSnapshot
	DurableRequests func() gateway.DurableRequestStallSnapshot
	TxnRecovery     func() gateway.DurableRequestRecoverySnapshot
	// NodeMetrics appends node-owned metric families (for example the Raft
	// log archive of an embedding serve-node) in Prometheus text format.
	NodeMetrics func(*bytes.Buffer)
	// TLS lists the process's live renewable profiles. Scrapes read each
	// published credential's expiry lock-free, so reloads need no update.
	TLS []ObservedTLSProfile
	// UpgradeCoordinator enables /admin/v1/upgrade/* HTTP control endpoints and
	// exports negotiated active cluster version and upgrade node state metrics
	// on /metrics.
	UpgradeCoordinator *UpgradeCoordinator
}

// ObservedTLSProfile names one live profile for expiry metrics. Name is a
// fixed label value ("gateway", "node").
type ObservedTLSProfile struct {
	Name    string
	Profile *rafttransport.PeerTLS
}

// NewObservabilityHandler builds a bounded, stdlib-only HTTP handler exposing:
//   - GET/HEAD /healthz : process liveness (200 while alive, 503 once closing)
//   - GET/HEAD /readyz  : serving readiness (200 while serving & not draining, 503 otherwise)
//   - GET/HEAD /metrics : Prometheus text exposition format (v0.0.4) with
//     gateway counters, cumulative read/write duration histograms, and optional
//     distributed RF3 and controller aggregates.
func NewObservabilityHandler(src ObservabilitySource) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if !allowObservabilityMethod(w, r) {
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		if src.Alive != nil && !src.Alive() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("{\"status\":\"closing\"}\n"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("{\"status\":\"ok\"}\n"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if !allowObservabilityMethod(w, r) {
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		ready := true
		reason := ""
		if src.Ready != nil {
			ready, reason = src.Ready()
		}
		if !ready {
			w.WriteHeader(http.StatusServiceUnavailable)
			if reason == "" {
				reason = "not_ready"
			}
			_, _ = fmt.Fprintf(w, "{\"status\":\"not_ready\",\"reason\":%q}\n", reason)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("{\"status\":\"ready\"}\n"))
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if !allowObservabilityMethod(w, r) {
			return
		}
		var buf bytes.Buffer
		buf.Grow(4096)
		if src.Metrics != nil {
			writePrometheusGatewayMetrics(&buf, src.Metrics())
		}
		if src.ReadServing != nil {
			writePrometheusReadServingMetrics(&buf, src.ReadServing())
		}
		if src.Dist != nil {
			if dist := src.Dist(); dist != nil {
				if agg, err := dist.Aggregate(); err == nil {
					writePrometheusDistributedMetrics(&buf, agg)
				}
			}
		}
		if src.Controller != nil {
			if ctrl := src.Controller(); ctrl != nil {
				writePrometheusControllerMetrics(&buf, ctrl.Snapshot())
			}
		}
		if src.ControllerLease != nil {
			writePrometheusControllerLeaseMetrics(&buf, src.ControllerLease())
		}
		if src.TxnRecovery != nil {
			writePrometheusTxnRecoveryMetrics(&buf, src.TxnRecovery())
		}
		if src.DurableRequests != nil {
			writePrometheusDurableRequestMetrics(&buf, src.DurableRequests())
		}
		if src.ResourceGuard != nil {
			writePrometheusResourceGuardMetrics(&buf, src.ResourceGuard())
		}
		if src.DiskGuard != nil {
			if dg := src.DiskGuard(); dg != nil {
				WriteDiskSpaceGuardPrometheusMetrics(&buf, dg)
			}
		}
		writePrometheusProcessResourceMetrics(&buf)
		if src.NodeMetrics != nil {
			src.NodeMetrics(&buf)
		}
		var pgSessions uint64
		if src.PGWire != nil {
			pgSessions = src.PGWire().SessionsActive
		}
		writePrometheusNodeMemoryMetrics(&buf, nodemem.Installed(), pgSessions)
		if src.PGWire != nil {
			writePrometheusPGWireMetrics(&buf, src.PGWire())
		}
		if src.InteractiveTxn != nil {
			writePrometheusInteractiveTxnMetrics(&buf, src.InteractiveTxn())
		}
		writePrometheusClusterVersionMetrics(&buf, clusterversion.LocalNodeVersion())
		if src.UpgradeCoordinator != nil {
			writePrometheusClusterUpgradeMetrics(&buf, src.UpgradeCoordinator.MetricsSnapshot(r.Context()))
		}
		writePrometheusTLSMetrics(&buf, src.TLS)
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write(buf.Bytes())
		}
	})
	if src.UpgradeCoordinator != nil {
		RegisterUpgradeAdminHandlers(mux, src.UpgradeCoordinator)
	}
	return mux
}

func allowObservabilityMethod(w http.ResponseWriter, r *http.Request) bool {
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		return true
	}
	w.Header().Set("Allow", "GET, HEAD")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusMethodNotAllowed)
	return false
}

func writePrometheusGatewayMetrics(buf *bytes.Buffer, m gateway.MetricsSnapshot) {
	buf.WriteString("# HELP vibedb_gateway_route_total Gateway operations routed by route classification.\n")
	buf.WriteString("# TYPE vibedb_gateway_route_total counter\n")
	fmt.Fprintf(buf, "vibedb_gateway_route_total{kind=\"single\"} %d\n", m.RouteSingle)
	fmt.Fprintf(buf, "vibedb_gateway_route_total{kind=\"targeted\"} %d\n", m.RouteTargeted)
	fmt.Fprintf(buf, "vibedb_gateway_route_total{kind=\"scatter\"} %d\n", m.RouteScatter)
	fmt.Fprintf(buf, "vibedb_gateway_route_total{kind=\"empty\"} %d\n", m.RouteEmpty)

	buf.WriteString("# HELP vibedb_gateway_shards_fanned_total Cumulative shards selected across routed operations.\n")
	buf.WriteString("# TYPE vibedb_gateway_shards_fanned_total counter\n")
	fmt.Fprintf(buf, "vibedb_gateway_shards_fanned_total %d\n", m.ShardsFanned)

	buf.WriteString("# HELP vibedb_gateway_rows_returned_total Rows returned by completed gateway operations.\n")
	buf.WriteString("# TYPE vibedb_gateway_rows_returned_total counter\n")
	fmt.Fprintf(buf, "vibedb_gateway_rows_returned_total %d\n", m.RowsReturned)

	buf.WriteString("# HELP vibedb_gateway_bytes_returned_total Result bytes returned by completed gateway operations.\n")
	buf.WriteString("# TYPE vibedb_gateway_bytes_returned_total counter\n")
	fmt.Fprintf(buf, "vibedb_gateway_bytes_returned_total %d\n", m.BytesReturned)

	buf.WriteString("# HELP vibedb_gateway_retries_total Total gateway retries.\n")
	buf.WriteString("# TYPE vibedb_gateway_retries_total counter\n")
	fmt.Fprintf(buf, "vibedb_gateway_retries_total %d\n", m.Retries)
	buf.WriteString("# HELP vibedb_gateway_cursor_retries_total Reads restarted after losing a shard cursor.\n")
	buf.WriteString("# TYPE vibedb_gateway_cursor_retries_total counter\n")
	fmt.Fprintf(buf, "vibedb_gateway_cursor_retries_total %d\n", m.CursorRetries)
	buf.WriteString("# HELP vibedb_gateway_fence_retries_total Reads retried after a serving fence change.\n")
	buf.WriteString("# TYPE vibedb_gateway_fence_retries_total counter\n")
	fmt.Fprintf(buf, "vibedb_gateway_fence_retries_total %d\n", m.FenceRetries)

	buf.WriteString("# HELP vibedb_gateway_scatter_reason_total Gateway scatter operations by reason.\n")
	buf.WriteString("# TYPE vibedb_gateway_scatter_reason_total counter\n")
	fmt.Fprintf(buf, "vibedb_gateway_scatter_reason_total{reason=\"all_shards\"} %d\n", m.ScatterAllShards)
	fmt.Fprintf(buf, "vibedb_gateway_scatter_reason_total{reason=\"unknown_route\"} %d\n", m.ScatterUnknownRoute)

	writePrometheusLatencyHistogram(
		buf,
		"vibedb_gateway_read_duration_seconds",
		"End-to-end latency of completed gateway read operations in seconds.",
		m.ReadLatency,
	)
	writePrometheusLatencyHistogram(
		buf,
		"vibedb_gateway_write_duration_seconds",
		"End-to-end latency of completed gateway write operations in seconds.",
		m.WriteLatency,
	)
}

func writePrometheusLatencyHistogram(
	buf *bytes.Buffer,
	name string,
	help string,
	h gateway.LatencyHistogramSnapshot,
) {
	fmt.Fprintf(buf, "# HELP %s %s\n", name, help)
	fmt.Fprintf(buf, "# TYPE %s histogram\n", name)
	var cumulative uint64
	for i, boundUS := range gateway.LatencyBoundsUS {
		cumulative += h.Buckets[i]
		le := strconv.FormatFloat(float64(boundUS)/1e6, 'f', -1, 64)
		fmt.Fprintf(buf, "%s_bucket{le=\"%s\"} %d\n", name, le, cumulative)
	}
	cumulative += h.Buckets[gateway.LatencyBucketCount-1]
	fmt.Fprintf(buf, "%s_bucket{le=\"+Inf\"} %d\n", name, cumulative)
	fmt.Fprintf(buf, "%s_sum %s\n", name, strconv.FormatFloat(float64(h.SumUS)/1e6, 'f', -1, 64))
	fmt.Fprintf(buf, "%s_count %d\n", name, h.Count)
}

func writePrometheusReadServingMetrics(buf *bytes.Buffer, m gateway.ReplicatedReadServingSnapshot) {
	buf.WriteString("# HELP vibedb_gateway_stale_reads_total Bounded-staleness target-group reads by how they were served.\n")
	buf.WriteString("# TYPE vibedb_gateway_stale_reads_total counter\n")
	fmt.Fprintf(buf, "vibedb_gateway_stale_reads_total{served=\"follower_closed\"} %d\n", m.StaleFollowerClosed)
	fmt.Fprintf(buf, "vibedb_gateway_stale_reads_total{served=\"leader_closed\"} %d\n", m.StaleLeaderClosed)
	fmt.Fprintf(buf, "vibedb_gateway_stale_reads_total{served=\"leader_fallback\"} %d\n", m.StaleLeaderFallback)

	buf.WriteString("# HELP vibedb_gateway_follower_reads_total Linearizable follower-policy target-group reads by the replica that served them.\n")
	buf.WriteString("# TYPE vibedb_gateway_follower_reads_total counter\n")
	fmt.Fprintf(buf, "vibedb_gateway_follower_reads_total{served=\"follower\"} %d\n", m.FollowerServedFollower)
	fmt.Fprintf(buf, "vibedb_gateway_follower_reads_total{served=\"leader\"} %d\n", m.FollowerServedLeader)

	buf.WriteString("# HELP vibedb_gateway_replica_probe_hedges_total Replica-selection probes hedged because the first candidate had not answered within its hedge delay.\n")
	buf.WriteString("# TYPE vibedb_gateway_replica_probe_hedges_total counter\n")
	fmt.Fprintf(buf, "vibedb_gateway_replica_probe_hedges_total{policy=\"stale\"} %d\n", m.StaleProbeHedges)
	fmt.Fprintf(buf, "vibedb_gateway_replica_probe_hedges_total{policy=\"follower\"} %d\n", m.FollowerProbeHedges)

	buf.WriteString("# HELP vibedb_gateway_replica_probe_hedge_wins_total Hedged replica-selection probes that answered first.\n")
	buf.WriteString("# TYPE vibedb_gateway_replica_probe_hedge_wins_total counter\n")
	fmt.Fprintf(buf, "vibedb_gateway_replica_probe_hedge_wins_total{policy=\"stale\"} %d\n", m.StaleProbeHedgeWins)
	fmt.Fprintf(buf, "vibedb_gateway_replica_probe_hedge_wins_total{policy=\"follower\"} %d\n", m.FollowerProbeHedgeWins)

	writePrometheusLeaderCallCounters(buf, "vibedb_gateway_leader_request_hedges_total",
		"Leader requests whose hinted leader had not answered within the class's hedge delay, so the other members were probed.", m.LeaderHedges)
	writePrometheusLeaderCallCounters(buf, "vibedb_gateway_leader_request_hedge_wins_total",
		"Leader request hedges that found a member leading a newer term and moved the leader hint to it.", m.LeaderHedgeWins)
	writePrometheusLeaderCallCounters(buf, "vibedb_gateway_leader_request_aborts_total",
		"Leader requests the watch aborted and retried on the new leader; proposals are never aborted.", m.LeaderAborts)
}

func writePrometheusLeaderCallCounters(buf *bytes.Buffer, name, help string, c gateway.LeaderCallCounters) {
	fmt.Fprintf(buf, "# HELP %s %s\n# TYPE %s counter\n", name, help, name)
	fmt.Fprintf(buf, "%s{class=\"barrier\"} %d\n", name, c.Barrier)
	fmt.Fprintf(buf, "%s{class=\"read\"} %d\n", name, c.Read)
	fmt.Fprintf(buf, "%s{class=\"proposal\"} %d\n", name, c.Proposal)
}

func writePrometheusDistributedMetrics(buf *bytes.Buffer, agg gateway.DistributedMetricsAggregate) {
	buf.WriteString("# HELP vibedb_rf3_samples Cached RF3 member and node metric samples.\n")
	buf.WriteString("# TYPE vibedb_rf3_samples gauge\n")
	fmt.Fprintf(buf, "vibedb_rf3_samples %d\n", agg.Samples)

	buf.WriteString("# HELP vibedb_rf3_collection_reads_total Successful RF3 shard-control metric reads.\n")
	buf.WriteString("# TYPE vibedb_rf3_collection_reads_total counter\n")
	fmt.Fprintf(buf, "vibedb_rf3_collection_reads_total %d\n", agg.Reads)

	buf.WriteString("# HELP vibedb_rf3_collection_faults_total Failed RF3 shard-control metric reads.\n")
	buf.WriteString("# TYPE vibedb_rf3_collection_faults_total counter\n")
	fmt.Fprintf(buf, "vibedb_rf3_collection_faults_total %d\n", agg.Faults)

	buf.WriteString("# HELP vibedb_rf3_committed_entries_total Sum of committed Raft entries across sampled group members.\n")
	buf.WriteString("# TYPE vibedb_rf3_committed_entries_total counter\n")
	fmt.Fprintf(buf, "vibedb_rf3_committed_entries_total %d\n", agg.Cut.CommittedEntries)

	buf.WriteString("# HELP vibedb_rf3_applied_entries_total Sum of applied Raft entries across sampled group members.\n")
	buf.WriteString("# TYPE vibedb_rf3_applied_entries_total counter\n")
	fmt.Fprintf(buf, "vibedb_rf3_applied_entries_total %d\n", agg.Cut.AppliedEntries)

	buf.WriteString("# HELP vibedb_rf3_raft_faults_total Sum of Raft faults across sampled group members.\n")
	buf.WriteString("# TYPE vibedb_rf3_raft_faults_total counter\n")
	fmt.Fprintf(buf, "vibedb_rf3_raft_faults_total %d\n", agg.Cut.Faults)

	buf.WriteString("# HELP vibedb_rf3_divergent_replicas Replicas whose rows differ from a majority of their Raft group.\n")
	buf.WriteString("# TYPE vibedb_rf3_divergent_replicas gauge\n")
	fmt.Fprintf(buf, "vibedb_rf3_divergent_replicas %d\n", agg.Cut.DivergentReplicas)

	buf.WriteString("# HELP vibedb_rf3_undecided_digest_groups Raft groups whose replicas hold different rows without a majority that agrees.\n")
	buf.WriteString("# TYPE vibedb_rf3_undecided_digest_groups gauge\n")
	fmt.Fprintf(buf, "vibedb_rf3_undecided_digest_groups %d\n", agg.Cut.UndecidedDigestGroups)

	buf.WriteString("# HELP vibedb_rf3_stale_digest_reports Nodes that stopped answering after they reported replicas that differ.\n")
	buf.WriteString("# TYPE vibedb_rf3_stale_digest_reports gauge\n")
	fmt.Fprintf(buf, "vibedb_rf3_stale_digest_reports %d\n", agg.StaleDigestReports)

	buf.WriteString("# HELP vibedb_rf3_stale_digest_report_age_seconds Age of the oldest stale report.\n")
	buf.WriteString("# TYPE vibedb_rf3_stale_digest_report_age_seconds gauge\n")
	fmt.Fprintf(buf, "vibedb_rf3_stale_digest_report_age_seconds %d\n", int64(agg.StaleDigestReportAge.Seconds()))
}

func writePrometheusControllerMetrics(buf *bytes.Buffer, c gatewayControllerMetricsSnapshot) {
	buf.WriteString("# HELP vibedb_controller_passes_total Total gateway controller reconcile passes.\n")
	buf.WriteString("# TYPE vibedb_controller_passes_total counter\n")
	fmt.Fprintf(buf, "vibedb_controller_passes_total{controller=\"split\"} %d\n", c.SplitPasses)
	fmt.Fprintf(buf, "vibedb_controller_passes_total{controller=\"replica_move\"} %d\n", c.MovePasses)

	buf.WriteString("# HELP vibedb_controller_faults_total Total gateway controller reconcile faults.\n")
	buf.WriteString("# TYPE vibedb_controller_faults_total counter\n")
	fmt.Fprintf(buf, "vibedb_controller_faults_total{controller=\"split\"} %d\n", c.SplitFaults)
	fmt.Fprintf(buf, "vibedb_controller_faults_total{controller=\"replica_move\"} %d\n", c.MoveFaults)

	buf.WriteString("# HELP vibedb_split_barriers_total Split operations a controller pass left waiting instead of acting, by reason.\n")
	buf.WriteString("# TYPE vibedb_split_barriers_total counter\n")
	for reason := splitcontroller.BarrierNone + 1; reason < splitcontroller.BarrierReasonCount; reason++ {
		fmt.Fprintf(buf, "vibedb_split_barriers_total{reason=%q} %d\n", reason.String(), c.SplitBarriers[reason])
	}

	buf.WriteString("# HELP vibedb_move_barriers_total Replica moves a controller pass left waiting instead of acting, by reason.\n")
	buf.WriteString("# TYPE vibedb_move_barriers_total counter\n")
	for reason := rebalance.BarrierNone + 1; reason < rebalance.BarrierReasonCount; reason++ {
		fmt.Fprintf(buf, "vibedb_move_barriers_total{reason=%q} %d\n", reason.String(), c.MoveBarriers[reason])
	}

	buf.WriteString("# HELP vibedb_hot_shard_unsplittable_sources Hot-shard sources whose latest pressure window was an unsplittable hot bucket.\n")
	buf.WriteString("# TYPE vibedb_hot_shard_unsplittable_sources gauge\n")
	fmt.Fprintf(buf, "vibedb_hot_shard_unsplittable_sources %d\n", c.HotUnsplittableSources)

	buf.WriteString("# HELP vibedb_hot_shard_unsplittable_windows_total Pressure windows that recommended an unsplittable hot bucket.\n")
	buf.WriteString("# TYPE vibedb_hot_shard_unsplittable_windows_total counter\n")
	fmt.Fprintf(buf, "vibedb_hot_shard_unsplittable_windows_total %d\n", c.HotUnsplittableWindows)
}

func writePrometheusDurableRequestMetrics(buf *bytes.Buffer, stalls gateway.DurableRequestStallSnapshot) {
	buf.WriteString("# HELP vibedb_durable_request_stalls_total Durable request calls that returned without a terminal outcome, by reason.\n")
	buf.WriteString("# TYPE vibedb_durable_request_stalls_total counter\n")
	for reason := gateway.DurableRequestStallNone + 1; reason < gateway.DurableRequestStallReasonCount; reason++ {
		fmt.Fprintf(buf, "vibedb_durable_request_stalls_total{reason=%q} %d\n", reason.String(), stalls[reason])
	}
}

func writePrometheusControllerLeaseMetrics(buf *bytes.Buffer, st controllerlease.Status) {
	buf.WriteString("# HELP vibedb_controller_lease_leader Whether this gateway frontend currently holds the CAS-fenced controller lease (1=leader, 0=standby).\n")
	buf.WriteString("# TYPE vibedb_controller_lease_leader gauge\n")
	leaderVal := 0
	if st.Leader {
		leaderVal = 1
	}
	fmt.Fprintf(buf, "vibedb_controller_lease_leader{holder=%q} %d\n", st.Holder, leaderVal)

	buf.WriteString("# HELP vibedb_controller_lease_epoch Monotonic CAS-fenced controller lease epoch observed by this frontend.\n")
	buf.WriteString("# TYPE vibedb_controller_lease_epoch gauge\n")
	fmt.Fprintf(buf, "vibedb_controller_lease_epoch{holder=%q} %d\n", st.Holder, st.Epoch)

	buf.WriteString("# HELP vibedb_controller_lease_candidate Whether this gateway frontend still competes for the controller lease (0 once frontend drain retired it).\n")
	buf.WriteString("# TYPE vibedb_controller_lease_candidate gauge\n")
	candidateVal := 1
	if st.Retired {
		candidateVal = 0
	}
	fmt.Fprintf(buf, "vibedb_controller_lease_candidate{holder=%q} %d\n", st.Holder, candidateVal)
}

// writePrometheusClusterVersionMetrics exports the running binary's version
// window. When an UpgradeCoordinator is configured on ObservabilitySource,
// writePrometheusClusterUpgradeMetrics additionally exports the negotiated
// cluster-wide active version and per-state node counts.
func writePrometheusClusterVersionMetrics(buf *bytes.Buffer, local clusterversion.NodeVersion) {
	buf.WriteString("# HELP vibedb_cluster_binary_version_info Running VibeDB binary cluster protocol version window.\n")
	buf.WriteString("# TYPE vibedb_cluster_binary_version_info gauge\n")
	fmt.Fprintf(
		buf,
		"vibedb_cluster_binary_version_info{current=%q,min_supported=%q,max_supported=%q} 1\n",
		local.BinaryVersion.String(),
		local.MinSupported.String(),
		local.MaxSupported.String(),
	)
}

func writePrometheusClusterUpgradeMetrics(buf *bytes.Buffer, snap UpgradeMetricsSnapshot) {
	buf.WriteString("# HELP vibedb_cluster_active_version_info Negotiated cluster-wide active protocol version, upgrade target version, and upgrade phase.\n")
	buf.WriteString("# TYPE vibedb_cluster_active_version_info gauge\n")
	fmt.Fprintf(
		buf,
		"vibedb_cluster_active_version_info{active_version=%q,target_version=%q,phase=%q} 1\n",
		snap.ActiveVersion,
		snap.TargetVersion,
		string(snap.Phase),
	)

	buf.WriteString("# HELP vibedb_cluster_upgrade_nodes_total Number of cluster nodes observed in each rolling-upgrade state.\n")
	buf.WriteString("# TYPE vibedb_cluster_upgrade_nodes_total gauge\n")
	orderedStates := [...]clusterversion.NodeUpgradeState{
		clusterversion.NodeStateReady,
		clusterversion.NodeStateDraining,
		clusterversion.NodeStateUpgraded,
		clusterversion.NodeStateUnreachable,
		clusterversion.NodeStateIncompatible,
	}
	for _, st := range orderedStates {
		fmt.Fprintf(buf, "vibedb_cluster_upgrade_nodes_total{state=%q} %d\n", string(st), snap.NodeStateCounts[st])
	}
}

func writePrometheusTLSMetrics(buf *bytes.Buffer, profiles []ObservedTLSProfile) {
	if len(profiles) == 0 {
		return
	}
	buf.WriteString("# HELP vibedb_tls_cert_not_after_seconds Unix time after which the loaded TLS credential stops verifying (certificate=leaf: leaf NotAfter; certificate=chain: earliest NotAfter in the presented chain).\n")
	buf.WriteString("# TYPE vibedb_tls_cert_not_after_seconds gauge\n")
	for _, observed := range profiles {
		leaf, chain := observed.Profile.CertificateNotAfter()
		if leaf.IsZero() {
			continue
		}
		fmt.Fprintf(buf, "vibedb_tls_cert_not_after_seconds{profile=%q,certificate=\"leaf\"} %d\n", observed.Name, leaf.Unix())
		fmt.Fprintf(buf, "vibedb_tls_cert_not_after_seconds{profile=%q,certificate=\"chain\"} %d\n", observed.Name, chain.Unix())
	}
	buf.WriteString("# HELP vibedb_tls_cert_not_before_seconds Unix time from which the certificate behind the matching vibedb_tls_cert_not_after_seconds series is valid; the difference is its lifetime.\n")
	buf.WriteString("# TYPE vibedb_tls_cert_not_before_seconds gauge\n")
	for _, observed := range profiles {
		leaf, chain := observed.Profile.CertificateNotBefore()
		if leaf.IsZero() {
			continue
		}
		fmt.Fprintf(buf, "vibedb_tls_cert_not_before_seconds{profile=%q,certificate=\"leaf\"} %d\n", observed.Name, leaf.Unix())
		fmt.Fprintf(buf, "vibedb_tls_cert_not_before_seconds{profile=%q,certificate=\"chain\"} %d\n", observed.Name, chain.Unix())
	}
}

func writePrometheusResourceGuardMetrics(buf *bytes.Buffer, s resourceguard.Snapshot) {
	buf.WriteString("# HELP vibedb_resource_memory_bytes Latest sampled process memory in bytes: Linux resident anonymous memory (RssAnon); elsewhere, or if that read fails, Go runtime memory not released to the OS plus mapped off-heap arenas (an upper bound). See vibedb_resource_memory_sample_source.\n")
	buf.WriteString("# TYPE vibedb_resource_memory_bytes gauge\n")
	fmt.Fprintf(buf, "vibedb_resource_memory_bytes %d\n", s.MemoryBytes)
	if s.MemorySource != resourceguard.MemorySourceNone {
		buf.WriteString("# HELP vibedb_resource_memory_sample_source Measurement behind vibedb_resource_memory_bytes (rss_anon or runtime_mapped).\n")
		buf.WriteString("# TYPE vibedb_resource_memory_sample_source gauge\n")
		fmt.Fprintf(buf, "vibedb_resource_memory_sample_source{source=%q} 1\n", s.MemorySource.String())
	}

	if s.MaxMemoryBytes > 0 {
		buf.WriteString("# HELP vibedb_resource_memory_limit_bytes Configured hard process memory watermark in bytes.\n")
		buf.WriteString("# TYPE vibedb_resource_memory_limit_bytes gauge\n")
		fmt.Fprintf(buf, "vibedb_resource_memory_limit_bytes %d\n", s.MaxMemoryBytes)
	}
	if s.MinFreeDiskBytes > 0 {
		buf.WriteString("# HELP vibedb_resource_disk_free_bytes Latest sampled available filesystem bytes.\n")
		buf.WriteString("# TYPE vibedb_resource_disk_free_bytes gauge\n")
		fmt.Fprintf(buf, "vibedb_resource_disk_free_bytes %d\n", s.FreeDiskBytes)

		buf.WriteString("# HELP vibedb_resource_disk_min_free_bytes Configured minimum free disk space watermark in bytes.\n")
		buf.WriteString("# TYPE vibedb_resource_disk_min_free_bytes gauge\n")
		fmt.Fprintf(buf, "vibedb_resource_disk_min_free_bytes %d\n", s.MinFreeDiskBytes)
	}

	memTrip := 0
	if s.MemoryTripped {
		memTrip = 1
	}
	diskTrip := 0
	if s.DiskTripped {
		diskTrip = 1
	}
	buf.WriteString("# HELP vibedb_resource_watermark_tripped Whether a hard resource admission watermark is currently tripped (1=tripped, 0=ok).\n")
	buf.WriteString("# TYPE vibedb_resource_watermark_tripped gauge\n")
	fmt.Fprintf(buf, "vibedb_resource_watermark_tripped{kind=\"memory\"} %d\n", memTrip)
	fmt.Fprintf(buf, "vibedb_resource_watermark_tripped{kind=\"disk\"} %d\n", diskTrip)

	buf.WriteString("# HELP vibedb_resource_admission_rejections_total Total requests rejected by hard resource watermarks.\n")
	buf.WriteString("# TYPE vibedb_resource_admission_rejections_total counter\n")
	fmt.Fprintf(buf, "vibedb_resource_admission_rejections_total{kind=\"memory\"} %d\n", s.MemoryRejections)
	fmt.Fprintf(buf, "vibedb_resource_admission_rejections_total{kind=\"disk\"} %d\n", s.DiskRejections)
}

// writePrometheusProcessResourceMetrics samples host limits on scrape, never
// on a request path: listing open descriptors costs syscalls proportional to
// their count. Unknown or unlimited values are omitted rather than reported
// as zero.
func writePrometheusProcessResourceMetrics(buf *bytes.Buffer) {
	buf.WriteString("# HELP vibedb_resource_offheap_mapped_bytes Live anonymous mmap bytes of store metadata blocks and I/O arenas, invisible to the Go runtime.\n")
	buf.WriteString("# TYPE vibedb_resource_offheap_mapped_bytes gauge\n")
	fmt.Fprintf(buf, "vibedb_resource_offheap_mapped_bytes %d\n", resourceguard.OffHeapMappedBytes())
	if limit := resourceguard.CgroupMemoryLimit(); limit != 0 {
		buf.WriteString("# HELP vibedb_resource_cgroup_memory_limit_bytes Effective cgroup memory limit read at startup.\n")
		buf.WriteString("# TYPE vibedb_resource_cgroup_memory_limit_bytes gauge\n")
		fmt.Fprintf(buf, "vibedb_resource_cgroup_memory_limit_bytes %d\n", limit)
	}
	if limit, ok := resourceguard.FDSoftLimit(); ok {
		buf.WriteString("# HELP vibedb_process_fd_limit Soft RLIMIT_NOFILE of the process.\n")
		buf.WriteString("# TYPE vibedb_process_fd_limit gauge\n")
		fmt.Fprintf(buf, "vibedb_process_fd_limit %d\n", limit)
	}
	if count, ok := resourceguard.OpenFDCount(); ok {
		buf.WriteString("# HELP vibedb_process_open_fds Open file descriptors of the process.\n")
		buf.WriteString("# TYPE vibedb_process_open_fds gauge\n")
		fmt.Fprintf(buf, "vibedb_process_open_fds %d\n", count)
	}
}

func writePrometheusPGWireMetrics(buf *bytes.Buffer, m pgwire.MetricsSnapshot) {
	buf.WriteString("# HELP vibedb_pgwire_sessions Active PostgreSQL wire sessions by state.\n")
	buf.WriteString("# TYPE vibedb_pgwire_sessions gauge\n")
	fmt.Fprintf(buf, "vibedb_pgwire_sessions{state=\"active\"} %d\n", m.SessionsActive)
	fmt.Fprintf(buf, "vibedb_pgwire_sessions{state=\"idle\"} %d\n", m.SessionsIdle)
	fmt.Fprintf(buf, "vibedb_pgwire_sessions{state=\"idle_in_transaction\"} %d\n", m.SessionsIdleInTx)
	fmt.Fprintf(buf, "vibedb_pgwire_sessions{state=\"idle_in_transaction_aborted\"} %d\n", m.SessionsIdleInTxAborted)

	buf.WriteString("# HELP vibedb_pgwire_statements_tracked Distinct normalized SQL fingerprints currently tracked in pg_stat_statements.\n")
	buf.WriteString("# TYPE vibedb_pgwire_statements_tracked gauge\n")
	fmt.Fprintf(buf, "vibedb_pgwire_statements_tracked %d\n", m.StatementsTracked)

	buf.WriteString("# HELP vibedb_pgwire_statement_calls_total Cumulative SQL statement executions recorded by pg_stat_statements.\n")
	buf.WriteString("# TYPE vibedb_pgwire_statement_calls_total counter\n")
	fmt.Fprintf(buf, "vibedb_pgwire_statement_calls_total %d\n", m.StatementCallsTotal)

	buf.WriteString("# HELP vibedb_pgwire_statement_rows_total Cumulative SQL rows returned or affected recorded by pg_stat_statements.\n")
	buf.WriteString("# TYPE vibedb_pgwire_statement_rows_total counter\n")
	fmt.Fprintf(buf, "vibedb_pgwire_statement_rows_total %d\n", m.StatementRowsTotal)

	buf.WriteString("# HELP vibedb_pgwire_statement_exec_seconds_total Cumulative SQL statement execution time in seconds recorded by pg_stat_statements.\n")
	buf.WriteString("# TYPE vibedb_pgwire_statement_exec_seconds_total counter\n")
	fmt.Fprintf(buf, "vibedb_pgwire_statement_exec_seconds_total %s\n", strconv.FormatFloat(float64(m.StatementExecNanosTotal)/1e9, 'f', -1, 64))
}

func writePrometheusInteractiveTxnMetrics(buf *bytes.Buffer, m InteractiveTxnMetricsSnapshot) {
	buf.WriteString("# HELP vibedb_distributed_txn_active Currently active interactive distributed transactions.\n")
	buf.WriteString("# TYPE vibedb_distributed_txn_active gauge\n")
	fmt.Fprintf(buf, "vibedb_distributed_txn_active %d\n", m.Active)

	buf.WriteString("# HELP vibedb_distributed_txn_begun_total Cumulative interactive distributed transactions started.\n")
	buf.WriteString("# TYPE vibedb_distributed_txn_begun_total counter\n")
	fmt.Fprintf(buf, "vibedb_distributed_txn_begun_total %d\n", m.Begun)

	buf.WriteString("# HELP vibedb_distributed_txn_reaped_total Cumulative interactive distributed transactions aborted after their idle timeout.\n")
	buf.WriteString("# TYPE vibedb_distributed_txn_reaped_total counter\n")
	fmt.Fprintf(buf, "vibedb_distributed_txn_reaped_total %d\n", m.Reaped)
}

func startGatewayObservabilityHTTP(
	ctx context.Context,
	address string,
	tlsConfig *tls.Config,
	handler http.Handler,
	logf func(string, ...any),
) (*http.Server, net.Listener, <-chan struct{}, error) {
	if tlsConfig == nil {
		if err := requireLoopbackListen(address); err != nil {
			return nil, nil, nil, fmt.Errorf("observability HTTP without TLS: %w", err)
		}
	}
	ln, err := net.Listen("tcp", address)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("listen observability HTTP %q: %w", address, err)
	}
	if tlsConfig != nil {
		ln = tls.NewListener(ln, tlsConfig.Clone())
	}
	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: observabilityReadHeaderTimeout,
		ReadTimeout:       observabilityReadTimeout,
		WriteTimeout:      observabilityWriteTimeout,
		IdleTimeout:       observabilityIdleTimeout,
		MaxHeaderBytes:    observabilityMaxHeaderBytes,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) && ctx.Err() == nil {
			logf("gateway: observability HTTP stopped: %v", err)
		}
	}()
	logf("gateway: observability HTTP serving /healthz, /readyz, /metrics on %s", ln.Addr())
	return srv, ln, done, nil
}

func stopGatewayObservabilityHTTP(srv *http.Server, done <-chan struct{}) error {
	if srv == nil {
		return nil
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), observabilityShutdownTimeout)
	defer cancel()
	err := srv.Shutdown(shutdownCtx)
	if done != nil {
		<-done
	}
	return err
}

// writePrometheusNodeMemoryMetrics publishes the node memory plan: every
// share's size and current charge, refusals of the enforced shares, and the
// shed counters. Without a plan it publishes only
// vibedb_memory_plan_bound_bytes 0, which says the node has no finite bound.
func writePrometheusNodeMemoryMetrics(buf *bytes.Buffer, ledger *nodemem.Ledger, pgSessions uint64) {
	stats := ledger.Stats()
	buf.WriteString("# HELP vibedb_memory_plan_bound_bytes Memory the node memory plan divides into shares (the admission watermark); 0 means no finite bound and no plan.\n")
	buf.WriteString("# TYPE vibedb_memory_plan_bound_bytes gauge\n")
	fmt.Fprintf(buf, "vibedb_memory_plan_bound_bytes %d\n", stats.Plan.BoundBytes)
	if ledger == nil {
		return
	}
	_ = pgSessions
	buf.WriteString("# HELP vibedb_memory_share_bytes Size of each node memory share.\n")
	buf.WriteString("# TYPE vibedb_memory_share_bytes gauge\n")
	for _, id := range nodemem.Shares() {
		spec := id.Spec()
		fmt.Fprintf(buf, "vibedb_memory_share_bytes{share=%q,mode=%q} %d\n", spec.Name, spec.Mode.String(), stats.Plan.Bytes(id))
	}
	fmt.Fprintf(buf, "vibedb_memory_share_bytes{share=\"headroom\",mode=\"uncharged\"} %d\n", stats.Plan.HeadroomBytes)
	buf.WriteString("# HELP vibedb_memory_share_charged_bytes Current charge of each enforced share in bytes.\n")
	buf.WriteString("# TYPE vibedb_memory_share_charged_bytes gauge\n")
	for _, id := range nodemem.Shares() {
		fmt.Fprintf(buf, "vibedb_memory_share_charged_bytes{share=%q} %d\n", id.Spec().Name, stats.Charged[id])
	}
	buf.WriteString("# HELP vibedb_memory_share_refusals_total Reservations refused because a share was full, and minimum grants made past the share.\n")
	buf.WriteString("# TYPE vibedb_memory_share_refusals_total counter\n")
	for _, id := range nodemem.Shares() {
		fmt.Fprintf(buf, "vibedb_memory_share_refusals_total{share=%q} %d\n", id.Spec().Name, stats.Refused[id])
	}
	buf.WriteString("# HELP vibedb_memory_page_cache_grants_over_share_bytes Page-cache arena capacity granted above the page-cache share: collections opened at their dirty-transaction minimum after the share was full. Arenas are resident only as pages are cached, so this is granted capacity, not committed memory.\n")
	buf.WriteString("# TYPE vibedb_memory_page_cache_grants_over_share_bytes gauge\n")
	fmt.Fprintf(buf, "vibedb_memory_page_cache_grants_over_share_bytes %d\n", stats.OverShare[nodemem.SharePageCache])
	shedding := 0
	if stats.Shedding {
		shedding = 1
	}
	buf.WriteString("# HELP vibedb_memory_shedding Whether the node is shedding statements because sampled memory crossed the watermark (1) and has not yet fallen below the clear level.\n")
	buf.WriteString("# TYPE vibedb_memory_shedding gauge\n")
	fmt.Fprintf(buf, "vibedb_memory_shedding %d\n", shedding)
	buf.WriteString("# HELP vibedb_memory_shed_trips_total Transitions into shedding.\n")
	buf.WriteString("# TYPE vibedb_memory_shed_trips_total counter\n")
	fmt.Fprintf(buf, "vibedb_memory_shed_trips_total %d\n", stats.ShedTrips)
	buf.WriteString("# HELP vibedb_memory_shed_statements_total Statements cancelled to shed memory (SQLSTATE 53200).\n")
	buf.WriteString("# TYPE vibedb_memory_shed_statements_total counter\n")
	fmt.Fprintf(buf, "vibedb_memory_shed_statements_total %d\n", stats.ShedQueries)
	buf.WriteString("# HELP vibedb_memory_shed_bytes_total Query-share bytes held by statements when they were shed.\n")
	buf.WriteString("# TYPE vibedb_memory_shed_bytes_total counter\n")
	fmt.Fprintf(buf, "vibedb_memory_shed_bytes_total %d\n", stats.ShedBytes)
}
