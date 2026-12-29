//go:build !norepl

package main

import (
	"fmt"
	"math"
	"net/http"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/clusterversion"
	"github.com/thesyncim/vibekit/bytemap"
)

func doctorOutcome(check, target string, crits, warns []string, critSum, critRem, warnSum, warnRem, okSum, okDetail string) DoctorFinding {
	switch {
	case len(crits) > 0:
		return DoctorFinding{Status: DoctorCRIT, Check: check, Target: target, Summary: critSum, Detail: strings.Join(append(crits, warns...), "; "), Remediation: critRem}
	case len(warns) > 0:
		return DoctorFinding{Status: DoctorWARN, Check: check, Target: target, Summary: warnSum, Detail: strings.Join(warns, "; "), Remediation: warnRem}
	default:
		return DoctorFinding{Status: DoctorOK, Check: check, Target: target, Summary: okSum, Detail: okDetail}
	}
}

func doctorFinding(status DoctorStatus, check, target, summary, detail, remediation string) DoctorFinding {
	return DoctorFinding{Status: status, Check: check, Target: target, Summary: summary, Detail: detail, Remediation: remediation}
}

// --- Check 1: Endpoint Reachability & Healthz/Readyz ---

func checkEndpointHealth(p targetProbe) DoctorFinding {
	switch {
	case p.healthzErr != nil:
		return doctorFinding(DoctorCRIT, "endpoint_health", p.target.URL, "endpoint unreachable", p.healthzErr.Error(), "verify node process liveness, network reachability, and TLS/mTLS credentials")
	case p.healthzStatus != http.StatusOK:
		return doctorFinding(DoctorCRIT, "endpoint_health", p.target.URL, fmt.Sprintf("/healthz returned HTTP %d", p.healthzStatus), "node reports unhealthy or closing", "inspect node logs and restart or replace the unhealthy node")
	case p.readyzErr != nil:
		return doctorFinding(DoctorWARN, "endpoint_health", p.target.URL, "/readyz probe failed", p.readyzErr.Error(), "check whether node is draining, starting up, or experiencing Raft unavailability")
	case p.readyzStatus != http.StatusOK:
		return doctorFinding(DoctorWARN, "endpoint_health", p.target.URL, fmt.Sprintf("/readyz returned HTTP %d (not ready)", p.readyzStatus), p.readyzBody, "node is live but not serving traffic; verify drain status or catalog/quorum readiness")
	default:
		return doctorFinding(DoctorOK, "endpoint_health", p.target.URL, "healthz and readyz OK", "", "")
	}
}

// --- Check 2: Raft Quorum & Group Health ---

func checkRaftQuorum(p targetProbe) DoctorFinding {
	var crits []string
	var warns []string

	if v, ok := firstMetricValue(p.metrics, "vibedb_raft_groups_without_leader", "vibedb_raft_leaderless_groups"); ok && v > 0 {
		crits = append(crits, fmt.Sprintf("%.0f Raft group(s) without a leader", v))
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_raft_quorum_lost_groups", "vibedb_raft_unavailable_groups"); ok && v > 0 {
		crits = append(crits, fmt.Sprintf("%.0f Raft group(s) lost quorum", v))
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_raft_under_replicated_groups", "vibedb_raft_groups_under_replicated"); ok && v > 0 {
		warns = append(warns, fmt.Sprintf("%.0f under-replicated Raft group(s)", v))
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_txn_recovery_stuck"); ok && v > 0 {
		crits = append(crits, fmt.Sprintf("%.0f stuck durable transaction(s) in recovery", v))
	}

	// Check apply lag from explicit gauge or committed - applied delta.
	applyLag := 0.0
	hasApplyLag := false
	if v, ok := firstMetricValue(p.metrics, "vibedb_raft_apply_lag_entries"); ok {
		applyLag = v
		hasApplyLag = true
	} else {
		committed, okC := firstMetricValue(p.metrics, "vibedb_rf3_committed_entries_total")
		applied, okA := firstMetricValue(p.metrics, "vibedb_rf3_applied_entries_total")
		if okC && okA && committed > applied {
			applyLag = committed - applied
			hasApplyLag = true
		}
	}
	if hasApplyLag {
		if applyLag >= 100_000 {
			crits = append(crits, fmt.Sprintf("Raft apply stalled (lag=%.0f entries)", applyLag))
		} else if applyLag >= 10_000 {
			warns = append(warns, fmt.Sprintf("elevated Raft apply lag (%.0f entries)", applyLag))
		}
	}

	if v, ok := firstMetricValue(p.metrics, "vibedb_rf3_raft_faults_total"); ok && v > 0 {
		warns = append(warns, fmt.Sprintf("raft_faults_total=%.0f", v))
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_rf3_collection_faults_total"); ok && v > 0 {
		warns = append(warns, fmt.Sprintf("rf3_collection_faults_total=%.0f", v))
	}

	// Also inspect optional /status JSON group details.
	if p.status != nil {
		for _, g := range p.status.RaftGroups {
			quorum := g.Voters/2 + 1
			if !g.HasLeader {
				crits = append(crits, fmt.Sprintf("group %s has no leader", g.GroupID))
			} else if g.Voters > 0 && g.HealthyVoters < quorum {
				crits = append(crits, fmt.Sprintf("group %s lost quorum (%d/%d voters healthy)", g.GroupID, g.HealthyVoters, g.Voters))
			} else if g.Voters > 0 && g.HealthyVoters < g.Voters {
				warns = append(warns, fmt.Sprintf("group %s under-replicated (%d/%d voters healthy)", g.GroupID, g.HealthyVoters, g.Voters))
			}
			if g.CommittedIndex > g.AppliedIndex {
				lag := g.CommittedIndex - g.AppliedIndex
				if lag >= 100_000 {
					crits = append(crits, fmt.Sprintf("group %s apply stalled (lag=%d)", g.GroupID, lag))
				} else if lag >= 10_000 {
					warns = append(warns, fmt.Sprintf("group %s apply lag=%d", g.GroupID, lag))
				}
			}
		}
	}

	return doctorOutcome("raft_quorum", p.target.URL, crits, warns,
		"Raft quorum or apply health critical",
		"check peer connectivity, disk I/O, and failed replicas; restore quorum before draining any additional nodes",
		"Raft group health degraded",
		"inspect under-replicated peers and Raft faults; run 'vibedb cluster nodes' to verify member health",
		"Raft quorum and apply progress healthy", "")
}

// --- Check 3: Leader Balance Skew ---

func checkLeaderBalance(probes []targetProbe, opts doctorOptions) DoctorFinding {
	type nodeLeaders struct {
		target string
		count  int
	}
	var nodes []nodeLeaders
	total := 0

	for _, p := range probes {
		if !p.reachable {
			continue
		}
		if count, ok := extractLeaderCount(p); ok {
			nodes = append(nodes, nodeLeaders{target: p.target.URL, count: count})
			total += count
		}
	}

	if len(nodes) < 2 || total < 2 {
		return DoctorFinding{
			Status:  DoctorOK,
			Check:   "leader_balance",
			Target:  "cluster",
			Summary: "leader balance check skipped or trivially balanced",
			Detail:  fmt.Sprintf("observed %d node(s) with %d total leader(s)", len(nodes), total),
		}
	}

	minNode := nodes[0]
	maxNode := nodes[0]
	for _, nl := range nodes[1:] {
		if nl.count < minNode.count {
			minNode = nl
		}
		if nl.count > maxNode.count {
			maxNode = nl
		}
	}

	ideal := float64(total) / float64(len(nodes))
	ratio := float64(maxNode.count) / ideal
	sharePct := (float64(maxNode.count) / float64(total)) * 100
	detail := fmt.Sprintf("total_leaders=%d nodes=%d max=%d (%s, %.1f%%) min=%d (%s) skew_ratio=%.2fx",
		total, len(nodes), maxNode.count, maxNode.target, sharePct, minNode.count, minNode.target, ratio)

	// Severe concentration: one node owns 100% of leaders across >=3 nodes and >=3 groups.
	switch {
	case len(nodes) >= 3 && total >= 3 && maxNode.count == total:
		return doctorFinding(DoctorCRIT, "leader_balance", "cluster", fmt.Sprintf("all %d Raft leaders concentrated on %s", total, maxNode.target), detail, "verify peer health and run 'vibedb cluster rebalance' to redistribute Raft leadership")
	case ratio >= opts.leaderSkewWarn && maxNode.count-minNode.count >= 2:
		return doctorFinding(DoctorWARN, "leader_balance", "cluster", fmt.Sprintf("leader balance skew detected (%.1f%% on %s)", sharePct, maxNode.target), detail, "run 'vibedb cluster rebalance' to even out Raft leadership across nodes")
	default:
		return doctorFinding(DoctorOK, "leader_balance", "cluster", "Raft leaders balanced across nodes", detail, "")
	}
}

func extractLeaderCount(p targetProbe) (int, bool) {
	if v, ok := firstMetricValue(p.metrics, "vibedb_raft_leader_groups", "vibedb_raft_leaders"); ok {
		return int(math.Round(v)), true
	}
	// Sum boolean per-group leader gauges if exported.
	sum, found := 0, false
	for i := range p.metrics {
		if p.metrics[i].name == "vibedb_raft_group_leader" {
			found = true
			if p.metrics[i].value >= 1 {
				sum++
			}
		}
	}
	if found {
		return sum, true
	}
	if p.status != nil {
		if p.status.LeaderCount != nil {
			return *p.status.LeaderCount, true
		}
		if len(p.status.RaftGroups) > 0 {
			sum := 0
			for _, g := range p.status.RaftGroups {
				if g.IsLeader {
					sum++
				}
			}
			return sum, true
		}
	}
	return 0, false
}

// --- Check 4: Build / Protocol Version Skew ---

func checkVersionSkew(probes []targetProbe) DoctorFinding {
	type nodeVer struct {
		target  string
		current string
		minSup  string
		maxSup  string
	}
	var observed []nodeVer
	var uniqueCurrent bytemap.Set

	for _, p := range probes {
		if !p.reachable {
			continue
		}
		if i := metricIndex(p.metrics, "vibedb_cluster_binary_version_info"); i >= 0 {
			lbl := &p.metrics[i].labels
			nv := nodeVer{
				target:  p.target.URL,
				current: lbl.get("current"),
				minSup:  lbl.get("min_supported"),
				maxSup:  lbl.get("max_supported"),
			}
			if nv.current != "" {
				observed = append(observed, nv)
				uniqueCurrent.AddString(nv.current)
				continue
			}
		}
		if p.status != nil && p.status.Version != "" {
			observed = append(observed, nodeVer{
				target:  p.target.URL,
				current: p.status.Version,
				minSup:  p.status.MinSupported,
				maxSup:  p.status.MaxSupported,
			})
			uniqueCurrent.AddString(p.status.Version)
		}
	}

	if len(observed) == 0 {
		return DoctorFinding{
			Status:  DoctorOK,
			Check:   "version_skew",
			Target:  "cluster",
			Summary: "no version metadata reported by reachable nodes",
		}
	}

	if uniqueCurrent.Len() == 1 {
		return DoctorFinding{
			Status:  DoctorOK,
			Check:   "version_skew",
			Target:  "cluster",
			Summary: fmt.Sprintf("all %d node(s) running version %s", len(observed), observed[0].current),
		}
	}

	// Mixed versions detected: validate whether a compatible negotiated protocol window exists.
	var parts []string
	var parsedNodes []clusterversion.NodeVersion
	parseOK := true
	for _, nv := range observed {
		parts = append(parts, fmt.Sprintf("%s=%s", nv.target, nv.current))
		cur, errC := clusterversion.ParseVersion(nv.current)
		if errC != nil {
			parseOK = false
			continue
		}
		minV, maxV := cur, cur
		if nv.minSup != "" {
			if parsed, err := clusterversion.ParseVersion(nv.minSup); err == nil {
				minV = parsed
			}
		}
		if nv.maxSup != "" {
			if parsed, err := clusterversion.ParseVersion(nv.maxSup); err == nil {
				maxV = parsed
			}
		}
		parsedNodes = append(parsedNodes, clusterversion.NodeVersion{
			BinaryVersion: cur,
			MinSupported:  minV,
			MaxSupported:  maxV,
		})
	}
	slices.Sort(parts)

	if parseOK && len(parsedNodes) >= 2 {
		if _, err := clusterversion.Negotiate(parsedNodes); err != nil {
			return doctorFinding(DoctorCRIT, "version_skew", "cluster", "incompatible protocol version skew across nodes", fmt.Sprintf("%v (%s)", err, strings.Join(parts, ", ")), "upgrade lagging nodes immediately to a mutually compatible release; verify with 'vibedb cluster version --check-peers'")
		}
	}
	return doctorFinding(DoctorWARN, "version_skew", "cluster", fmt.Sprintf("version skew detected (%d distinct versions across %d nodes)", uniqueCurrent.Len(), len(observed)), strings.Join(parts, ", "), "complete the rolling upgrade so all nodes converge on the target binary version")
}
