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

func promHeader(buf *bytes.Buffer, name, typ, help string) {
	buf.WriteString("# HELP ")
	buf.WriteString(name)
	buf.WriteByte(' ')
	buf.WriteString(help)
	buf.WriteString("\n# TYPE ")
	buf.WriteString(name)
	buf.WriteByte(' ')
	buf.WriteString(typ)
	buf.WriteByte('\n')
}

func promUint(buf *bytes.Buffer, name, typ, help string, v uint64) {
	promHeader(buf, name, typ, help)
	promUintLine(buf, name, "", "", v)
}

func promUintLine(buf *bytes.Buffer, name, label, labelVal string, v uint64) {
	b := buf.AvailableBuffer()
	b = append(b, name...)
	if label != "" {
		b = append(b, '{')
		b = append(b, label...)
		b = append(b, '=')
		b = strconv.AppendQuote(b, labelVal)
		b = append(b, '}')
	}
	b = append(b, ' ')
	b = strconv.AppendUint(b, v, 10)
	b = append(b, '\n')
	buf.Write(b)
}

func promFloat(buf *bytes.Buffer, name, typ, help string, v float64, prec int) {
	promHeader(buf, name, typ, help)
	b := buf.AvailableBuffer()
	b = append(b, name...)
	b = append(b, ' ')
	b = strconv.AppendFloat(b, v, 'f', prec, 64)
	b = append(b, '\n')
	buf.Write(b)
}

func promBool(buf *bytes.Buffer, name, help string, v bool) {
	var n uint64
	if v {
		n = 1
	}
	promUint(buf, name, "gauge", help, n)
}

func promBoolLine(buf *bytes.Buffer, name, label, labelVal string, v bool) {
	var n uint64
	if v {
		n = 1
	}
	promUintLine(buf, name, label, labelVal, n)
}

func promHistogram(buf *bytes.Buffer, name, help string, boundsUS, buckets []uint64, sumUS, count uint64) {
	promHeader(buf, name, "histogram", help)
	var cumulative uint64
	for i, boundUS := range boundsUS {
		cumulative += buckets[i]
		b := buf.AvailableBuffer()
		b = append(b, name...)
		b = append(b, `_bucket{le="`...)
		b = strconv.AppendFloat(b, float64(boundUS)/1e6, 'f', -1, 64)
		b = append(b, `"} `...)
		b = strconv.AppendUint(b, cumulative, 10)
		b = append(b, '\n')
		buf.Write(b)
	}
	cumulative += buckets[len(boundsUS)]
	b := buf.AvailableBuffer()
	b = append(b, name...)
	b = append(b, `_bucket{le="+Inf"} `...)
	b = strconv.AppendUint(b, cumulative, 10)
	b = append(b, '\n')
	b = append(b, name...)
	b = append(b, "_sum "...)
	b = strconv.AppendFloat(b, float64(sumUS)/1e6, 'f', -1, 64)
	b = append(b, '\n')
	b = append(b, name...)
	b = append(b, "_count "...)
	b = strconv.AppendUint(b, count, 10)
	b = append(b, '\n')
	buf.Write(b)
}

func writePrometheusGatewayMetrics(buf *bytes.Buffer, m gateway.MetricsSnapshot) {
	promHeader(buf, "vibedb_gateway_route_total", "counter", "Gateway operations routed by route classification.")
	promUintLine(buf, "vibedb_gateway_route_total", "kind", "single", m.RouteSingle)
	promUintLine(buf, "vibedb_gateway_route_total", "kind", "targeted", m.RouteTargeted)
	promUintLine(buf, "vibedb_gateway_route_total", "kind", "scatter", m.RouteScatter)
	promUintLine(buf, "vibedb_gateway_route_total", "kind", "empty", m.RouteEmpty)
	promUint(buf, "vibedb_gateway_shards_fanned_total", "counter", "Cumulative shards selected across routed operations.", m.ShardsFanned)
	promUint(buf, "vibedb_gateway_rows_returned_total", "counter", "Rows returned by completed gateway operations.", m.RowsReturned)
	promUint(buf, "vibedb_gateway_bytes_returned_total", "counter", "Result bytes returned by completed gateway operations.", m.BytesReturned)
	promUint(buf, "vibedb_gateway_retries_total", "counter", "Total gateway retries.", m.Retries)
	promUint(buf, "vibedb_gateway_cursor_retries_total", "counter", "Reads restarted after losing a shard cursor.", m.CursorRetries)
	promUint(buf, "vibedb_gateway_fence_retries_total", "counter", "Reads retried after a serving fence change.", m.FenceRetries)
	promHeader(buf, "vibedb_gateway_scatter_reason_total", "counter", "Gateway scatter operations by reason.")
	promUintLine(buf, "vibedb_gateway_scatter_reason_total", "reason", "all_shards", m.ScatterAllShards)
	promUintLine(buf, "vibedb_gateway_scatter_reason_total", "reason", "unknown_route", m.ScatterUnknownRoute)
	promHistogram(buf, "vibedb_gateway_read_duration_seconds", "End-to-end latency of completed gateway read operations in seconds.",
		gateway.LatencyBoundsUS[:], m.ReadLatency.Buckets[:], m.ReadLatency.SumUS, m.ReadLatency.Count)
	promHistogram(buf, "vibedb_gateway_write_duration_seconds", "End-to-end latency of completed gateway write operations in seconds.",
		gateway.LatencyBoundsUS[:], m.WriteLatency.Buckets[:], m.WriteLatency.SumUS, m.WriteLatency.Count)
}

func writePrometheusReadServingMetrics(buf *bytes.Buffer, m gateway.ReplicatedReadServingSnapshot) {
	promHeader(buf, "vibedb_gateway_stale_reads_total", "counter", "Bounded-staleness target-group reads by how they were served.")
	promUintLine(buf, "vibedb_gateway_stale_reads_total", "served", "follower_closed", m.StaleFollowerClosed)
	promUintLine(buf, "vibedb_gateway_stale_reads_total", "served", "leader_closed", m.StaleLeaderClosed)
	promUintLine(buf, "vibedb_gateway_stale_reads_total", "served", "leader_fallback", m.StaleLeaderFallback)
	promHeader(buf, "vibedb_gateway_follower_reads_total", "counter", "Linearizable follower-policy target-group reads by the replica that served them.")
	promUintLine(buf, "vibedb_gateway_follower_reads_total", "served", "follower", m.FollowerServedFollower)
	promUintLine(buf, "vibedb_gateway_follower_reads_total", "served", "leader", m.FollowerServedLeader)
	promHeader(buf, "vibedb_gateway_replica_probe_hedges_total", "counter", "Replica-selection probes hedged because the first candidate had not answered within its hedge delay.")
	promUintLine(buf, "vibedb_gateway_replica_probe_hedges_total", "policy", "stale", m.StaleProbeHedges)
	promUintLine(buf, "vibedb_gateway_replica_probe_hedges_total", "policy", "follower", m.FollowerProbeHedges)
	promHeader(buf, "vibedb_gateway_replica_probe_hedge_wins_total", "counter", "Hedged replica-selection probes that answered first.")
	promUintLine(buf, "vibedb_gateway_replica_probe_hedge_wins_total", "policy", "stale", m.StaleProbeHedgeWins)
	promUintLine(buf, "vibedb_gateway_replica_probe_hedge_wins_total", "policy", "follower", m.FollowerProbeHedgeWins)
	writePrometheusLeaderCallCounters(buf, "vibedb_gateway_leader_request_hedges_total",
		"Leader requests whose hinted leader had not answered within the class's hedge delay, so the other members were probed.", m.LeaderHedges)
	writePrometheusLeaderCallCounters(buf, "vibedb_gateway_leader_request_hedge_wins_total",
		"Leader request hedges that found a member leading a newer term and moved the leader hint to it.", m.LeaderHedgeWins)
	writePrometheusLeaderCallCounters(buf, "vibedb_gateway_leader_request_aborts_total",
		"Leader requests the watch aborted and retried on the new leader; proposals are never aborted.", m.LeaderAborts)
}

func writePrometheusLeaderCallCounters(buf *bytes.Buffer, name, help string, c gateway.LeaderCallCounters) {
	promHeader(buf, name, "counter", help)
	promUintLine(buf, name, "class", "barrier", c.Barrier)
	promUintLine(buf, name, "class", "read", c.Read)
	promUintLine(buf, name, "class", "proposal", c.Proposal)
}

func writePrometheusDistributedMetrics(buf *bytes.Buffer, agg gateway.DistributedMetricsAggregate) {
	promUint(buf, "vibedb_rf3_samples", "gauge", "Cached RF3 member and node metric samples.", uint64(agg.Samples))
	promUint(buf, "vibedb_rf3_collection_reads_total", "counter", "Successful RF3 shard-control metric reads.", agg.Reads)
	promUint(buf, "vibedb_rf3_collection_faults_total", "counter", "Failed RF3 shard-control metric reads.", agg.Faults)
	promUint(buf, "vibedb_rf3_committed_entries_total", "counter", "Sum of committed Raft entries across sampled group members.", agg.Cut.CommittedEntries)
	promUint(buf, "vibedb_rf3_applied_entries_total", "counter", "Sum of applied Raft entries across sampled group members.", agg.Cut.AppliedEntries)
	promUint(buf, "vibedb_rf3_raft_faults_total", "counter", "Sum of Raft faults across sampled group members.", agg.Cut.Faults)
}

func writePrometheusControllerMetrics(buf *bytes.Buffer, c gatewayControllerMetricsSnapshot) {
	promHeader(buf, "vibedb_controller_passes_total", "counter", "Total gateway controller reconcile passes.")
	promUintLine(buf, "vibedb_controller_passes_total", "controller", "split", c.SplitPasses)
	promUintLine(buf, "vibedb_controller_passes_total", "controller", "replica_move", c.MovePasses)
	promHeader(buf, "vibedb_controller_faults_total", "counter", "Total gateway controller reconcile faults.")
	promUintLine(buf, "vibedb_controller_faults_total", "controller", "split", c.SplitFaults)
	promUintLine(buf, "vibedb_controller_faults_total", "controller", "replica_move", c.MoveFaults)
	promHeader(buf, "vibedb_split_barriers_total", "counter", "Split operations a controller pass left waiting instead of acting, by reason.")
	for reason := splitcontroller.BarrierNone + 1; reason < splitcontroller.BarrierReasonCount; reason++ {
		promUintLine(buf, "vibedb_split_barriers_total", "reason", reason.String(), c.SplitBarriers[reason])
	}
	promHeader(buf, "vibedb_move_barriers_total", "counter", "Replica moves a controller pass left waiting instead of acting, by reason.")
	for reason := rebalance.BarrierNone + 1; reason < rebalance.BarrierReasonCount; reason++ {
		promUintLine(buf, "vibedb_move_barriers_total", "reason", reason.String(), c.MoveBarriers[reason])
	}
	promUint(buf, "vibedb_hot_shard_unsplittable_sources", "gauge", "Hot-shard sources whose latest pressure window was an unsplittable hot bucket.", uint64(c.HotUnsplittableSources))
	promUint(buf, "vibedb_hot_shard_unsplittable_windows_total", "counter", "Pressure windows that recommended an unsplittable hot bucket.", c.HotUnsplittableWindows)
}

func writePrometheusDurableRequestMetrics(buf *bytes.Buffer, stalls gateway.DurableRequestStallSnapshot) {
	promHeader(buf, "vibedb_durable_request_stalls_total", "counter", "Durable request calls that returned without a terminal outcome, by reason.")
	for reason := gateway.DurableRequestStallNone + 1; reason < gateway.DurableRequestStallReasonCount; reason++ {
		promUintLine(buf, "vibedb_durable_request_stalls_total", "reason", reason.String(), stalls[reason])
	}
}

func writePrometheusControllerLeaseMetrics(buf *bytes.Buffer, st controllerlease.Status) {
	promHeader(buf, "vibedb_controller_lease_leader", "gauge", "Whether this gateway frontend currently holds the CAS-fenced controller lease (1=leader, 0=standby).")
	promBoolLine(buf, "vibedb_controller_lease_leader", "holder", st.Holder, st.Leader)
	promHeader(buf, "vibedb_controller_lease_epoch", "gauge", "Monotonic CAS-fenced controller lease epoch observed by this frontend.")
	promUintLine(buf, "vibedb_controller_lease_epoch", "holder", st.Holder, st.Epoch)
	promHeader(buf, "vibedb_controller_lease_candidate", "gauge", "Whether this gateway frontend still competes for the controller lease (0 once frontend drain retired it).")
	promBoolLine(buf, "vibedb_controller_lease_candidate", "holder", st.Holder, !st.Retired)
}

// writePrometheusClusterVersionMetrics exports the running binary's version
// window. When an UpgradeCoordinator is configured on ObservabilitySource,
// writePrometheusClusterUpgradeMetrics additionally exports the negotiated
// cluster-wide active version and per-state node counts.
func writePrometheusClusterVersionMetrics(buf *bytes.Buffer, local clusterversion.NodeVersion) {
	promHeader(buf, "vibedb_cluster_binary_version_info", "gauge", "Running VibeDB binary cluster protocol version window.")
	fmt.Fprintf(buf, "vibedb_cluster_binary_version_info{current=%q,min_supported=%q,max_supported=%q} 1\n",
		local.BinaryVersion.String(), local.MinSupported.String(), local.MaxSupported.String())
}

func writePrometheusClusterUpgradeMetrics(buf *bytes.Buffer, snap UpgradeMetricsSnapshot) {
	promHeader(buf, "vibedb_cluster_active_version_info", "gauge", "Negotiated cluster-wide active protocol version, upgrade target version, and upgrade phase.")
	fmt.Fprintf(buf, "vibedb_cluster_active_version_info{active_version=%q,target_version=%q,phase=%q} 1\n",
		snap.ActiveVersion, snap.TargetVersion, string(snap.Phase))
	promHeader(buf, "vibedb_cluster_upgrade_nodes_total", "gauge", "Number of cluster nodes observed in each rolling-upgrade state.")
	for _, st := range [...]clusterversion.NodeUpgradeState{
		clusterversion.NodeStateReady, clusterversion.NodeStateDraining,
		clusterversion.NodeStateUpgraded, clusterversion.NodeStateUnreachable,
		clusterversion.NodeStateIncompatible,
	} {
		promUintLine(buf, "vibedb_cluster_upgrade_nodes_total", "state", string(st), uint64(snap.NodeStateCounts[st]))
	}
}

func writePrometheusTLSMetrics(buf *bytes.Buffer, profiles []ObservedTLSProfile) {
	if len(profiles) == 0 {
		return
	}
	promHeader(buf, "vibedb_tls_cert_not_after_seconds", "gauge", "Unix time after which the loaded TLS credential stops verifying (certificate=leaf: leaf NotAfter; certificate=chain: earliest NotAfter in the presented chain).")
	for _, observed := range profiles {
		if leaf, chain := observed.Profile.CertificateNotAfter(); !leaf.IsZero() {
			fmt.Fprintf(buf, "vibedb_tls_cert_not_after_seconds{profile=%q,certificate=\"leaf\"} %d\n", observed.Name, leaf.Unix())
			fmt.Fprintf(buf, "vibedb_tls_cert_not_after_seconds{profile=%q,certificate=\"chain\"} %d\n", observed.Name, chain.Unix())
		}
	}
	promHeader(buf, "vibedb_tls_cert_not_before_seconds", "gauge", "Unix time from which the certificate behind the matching vibedb_tls_cert_not_after_seconds series is valid; the difference is its lifetime.")
	for _, observed := range profiles {
		if leaf, chain := observed.Profile.CertificateNotBefore(); !leaf.IsZero() {
			fmt.Fprintf(buf, "vibedb_tls_cert_not_before_seconds{profile=%q,certificate=\"leaf\"} %d\n", observed.Name, leaf.Unix())
			fmt.Fprintf(buf, "vibedb_tls_cert_not_before_seconds{profile=%q,certificate=\"chain\"} %d\n", observed.Name, chain.Unix())
		}
	}
}

func writePrometheusResourceGuardMetrics(buf *bytes.Buffer, s resourceguard.Snapshot) {
	promUint(buf, "vibedb_resource_memory_bytes", "gauge", "Latest sampled process memory in bytes: Linux resident anonymous memory (RssAnon); elsewhere, or if that read fails, Go runtime memory not released to the OS plus mapped off-heap arenas (an upper bound). See vibedb_resource_memory_sample_source.", s.MemoryBytes)
	if s.MemorySource != resourceguard.MemorySourceNone {
		promHeader(buf, "vibedb_resource_memory_sample_source", "gauge", "Measurement behind vibedb_resource_memory_bytes (rss_anon or runtime_mapped).")
		promUintLine(buf, "vibedb_resource_memory_sample_source", "source", s.MemorySource.String(), 1)
	}
	if s.MaxMemoryBytes > 0 {
		promUint(buf, "vibedb_resource_memory_limit_bytes", "gauge", "Configured hard process memory watermark in bytes.", s.MaxMemoryBytes)
	}
	if s.MinFreeDiskBytes > 0 {
		promUint(buf, "vibedb_resource_disk_free_bytes", "gauge", "Latest sampled available filesystem bytes.", s.FreeDiskBytes)
		promUint(buf, "vibedb_resource_disk_min_free_bytes", "gauge", "Configured minimum free disk space watermark in bytes.", s.MinFreeDiskBytes)
	}
	promHeader(buf, "vibedb_resource_watermark_tripped", "gauge", "Whether a hard resource admission watermark is currently tripped (1=tripped, 0=ok).")
	promBoolLine(buf, "vibedb_resource_watermark_tripped", "kind", "memory", s.MemoryTripped)
	promBoolLine(buf, "vibedb_resource_watermark_tripped", "kind", "disk", s.DiskTripped)
	promHeader(buf, "vibedb_resource_admission_rejections_total", "counter", "Total requests rejected by hard resource watermarks.")
	promUintLine(buf, "vibedb_resource_admission_rejections_total", "kind", "memory", s.MemoryRejections)
	promUintLine(buf, "vibedb_resource_admission_rejections_total", "kind", "disk", s.DiskRejections)
}

// writePrometheusProcessResourceMetrics samples host limits on scrape, never
// on a request path: listing open descriptors costs syscalls proportional to
// their count. Unknown or unlimited values are omitted rather than reported
// as zero.
func writePrometheusProcessResourceMetrics(buf *bytes.Buffer) {
	promUint(buf, "vibedb_resource_offheap_mapped_bytes", "gauge", "Live anonymous mmap bytes of store metadata blocks and I/O arenas, invisible to the Go runtime.", resourceguard.OffHeapMappedBytes())
	if limit := resourceguard.CgroupMemoryLimit(); limit != 0 {
		promUint(buf, "vibedb_resource_cgroup_memory_limit_bytes", "gauge", "Effective cgroup memory limit read at startup.", limit)
	}
	if limit, ok := resourceguard.FDSoftLimit(); ok {
		promUint(buf, "vibedb_process_fd_limit", "gauge", "Soft RLIMIT_NOFILE of the process.", limit)
	}
	if count, ok := resourceguard.OpenFDCount(); ok {
		promUint(buf, "vibedb_process_open_fds", "gauge", "Open file descriptors of the process.", uint64(count))
	}
}

func writePrometheusPGWireMetrics(buf *bytes.Buffer, m pgwire.MetricsSnapshot) {
	promHeader(buf, "vibedb_pgwire_sessions", "gauge", "Active PostgreSQL wire sessions by state.")
	promUintLine(buf, "vibedb_pgwire_sessions", "state", "active", uint64(m.SessionsActive))
	promUintLine(buf, "vibedb_pgwire_sessions", "state", "idle", uint64(m.SessionsIdle))
	promUintLine(buf, "vibedb_pgwire_sessions", "state", "idle_in_transaction", uint64(m.SessionsIdleInTx))
	promUintLine(buf, "vibedb_pgwire_sessions", "state", "idle_in_transaction_aborted", uint64(m.SessionsIdleInTxAborted))
	promUint(buf, "vibedb_pgwire_statements_tracked", "gauge", "Distinct normalized SQL fingerprints currently tracked in pg_stat_statements.", uint64(m.StatementsTracked))
	promUint(buf, "vibedb_pgwire_statement_calls_total", "counter", "Cumulative SQL statement executions recorded by pg_stat_statements.", m.StatementCallsTotal)
	promUint(buf, "vibedb_pgwire_statement_rows_total", "counter", "Cumulative SQL rows returned or affected recorded by pg_stat_statements.", m.StatementRowsTotal)
	promFloat(buf, "vibedb_pgwire_statement_exec_seconds_total", "counter", "Cumulative SQL statement execution time in seconds recorded by pg_stat_statements.", float64(m.StatementExecNanosTotal)/1e9, -1)
}

func writePrometheusInteractiveTxnMetrics(buf *bytes.Buffer, m InteractiveTxnMetricsSnapshot) {
	promUint(buf, "vibedb_distributed_txn_active", "gauge", "Currently active interactive distributed transactions.", uint64(m.Active))
	promUint(buf, "vibedb_distributed_txn_begun_total", "counter", "Cumulative interactive distributed transactions started.", m.Begun)
	promUint(buf, "vibedb_distributed_txn_reaped_total", "counter", "Cumulative interactive distributed transactions aborted after their idle timeout.", m.Reaped)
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
func writePrometheusNodeMemoryMetrics(buf *bytes.Buffer, ledger *nodemem.Ledger, _ uint64) {
	stats := ledger.Stats()
	promUint(buf, "vibedb_memory_plan_bound_bytes", "gauge", "Memory the node memory plan divides into shares (the admission watermark); 0 means no finite bound and no plan.", stats.Plan.BoundBytes)
	if ledger == nil {
		return
	}
	promHeader(buf, "vibedb_memory_share_bytes", "gauge", "Size of each node memory share.")
	for _, id := range nodemem.Shares() {
		spec := id.Spec()
		fmt.Fprintf(buf, "vibedb_memory_share_bytes{share=%q,mode=%q} %d\n", spec.Name, spec.Mode.String(), stats.Plan.Bytes(id))
	}
	fmt.Fprintf(buf, "vibedb_memory_share_bytes{share=\"headroom\",mode=\"uncharged\"} %d\n", stats.Plan.HeadroomBytes)
	promHeader(buf, "vibedb_memory_share_charged_bytes", "gauge", "Current charge of each enforced share in bytes.")
	for _, id := range nodemem.Shares() {
		promUintLine(buf, "vibedb_memory_share_charged_bytes", "share", id.Spec().Name, uint64(stats.Charged[id]))
	}
	promHeader(buf, "vibedb_memory_share_refusals_total", "counter", "Reservations refused because a share was full, and minimum grants made past the share.")
	for _, id := range nodemem.Shares() {
		promUintLine(buf, "vibedb_memory_share_refusals_total", "share", id.Spec().Name, stats.Refused[id])
	}
	promUint(buf, "vibedb_memory_page_cache_grants_over_share_bytes", "gauge", "Page-cache arena capacity granted above the page-cache share: collections opened at their dirty-transaction minimum after the share was full. Arenas are resident only as pages are cached, so this is granted capacity, not committed memory.", uint64(stats.OverShare[nodemem.SharePageCache]))
	promBool(buf, "vibedb_memory_shedding", "Whether the node is shedding statements because sampled memory crossed the watermark (1) and has not yet fallen below the clear level.", stats.Shedding)
	promUint(buf, "vibedb_memory_shed_trips_total", "counter", "Transitions into shedding.", stats.ShedTrips)
	promUint(buf, "vibedb_memory_shed_statements_total", "counter", "Statements cancelled to shed memory (SQLSTATE 53200).", stats.ShedQueries)
	promUint(buf, "vibedb_memory_shed_bytes_total", "counter", "Query-share bytes held by statements when they were shed.", uint64(stats.ShedBytes))
}
