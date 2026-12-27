package rebalance

import (
	"math"
	"slices"

	"github.com/thesyncim/vibedb/distribution"
)

type projectedNode struct {
	id           distribution.EndpointID
	domainID     uint32
	healthy      bool
	draining     bool
	diskUsed     uint64
	diskCap      uint64
	memUsed      uint64
	memCap       uint64
	loadUsed     uint64
	loadCap      uint64
	activeRecv   uint16
	maxRecv      uint16
	activeSend   uint16
	maxSend      uint16
	plannedOut   int
	plannedIn    int
	pressurePPM  uint64
	diskPPM      uint64
	memPPM       uint64
	loadPPM      uint64
	mustEvacuate bool
	overloaded   bool
}

// A zero capacity omits this resource from the planner. Policies require
// positive limits, so zero utilization can neither overload nor block a node.
func plannerUtilization(used, capacity uint64) uint64 {
	if capacity == 0 {
		return 0
	}
	return utilizationPPM(used, capacity)
}

func (n *projectedNode) recompute(policy PlannerPolicy) {
	n.diskPPM = plannerUtilization(n.diskUsed, n.diskCap)
	n.memPPM = plannerUtilization(n.memUsed, n.memCap)
	n.loadPPM = plannerUtilization(n.loadUsed, n.loadCap)
	n.pressurePPM = max(n.diskPPM, n.memPPM, n.loadPPM)
	n.mustEvacuate = !n.healthy || n.draining
	n.overloaded = n.diskPPM >= policy.OverloadDiskPPM ||
		n.memPPM >= policy.OverloadMemoryPPM ||
		n.loadPPM >= policy.OverloadLoadPPM
}

func (n *projectedNode) canAcceptTarget(policy PlannerPolicy) bool {
	if !n.healthy || n.draining || n.plannedIn >= policy.MaxMovesPerTargetNode {
		return false
	}
	if n.maxRecv != 0 && uint32(n.activeRecv)+uint32(n.plannedIn) >= uint32(n.maxRecv) {
		return false
	}
	return true
}

func (n *projectedNode) canSendSource(policy PlannerPolicy) bool {
	if n.plannedOut >= policy.MaxMovesPerSourceNode {
		return false
	}
	if n.maxSend != 0 && uint32(n.activeSend)+uint32(n.plannedOut) >= uint32(n.maxSend) {
		return false
	}
	return true
}

type targetSkipKind uint8

const (
	skipNone targetSkipKind = iota
	skipCapacity
	skipDomain
	skipReverse
	skipHysteresis
)

func (p *Planner) selectTargetLocked(
	r *RangeState,
	srcIdx int,
	reason MoveReason,
	srcBefore uint64,
	srcAfter uint64,
	tick uint64,
	hist rangeCooldownState,
	hasHist bool,
) (bestIdx int, bestDstBefore uint64, bestDstAfter uint64, bestImprovement uint64, skip targetSkipKind) {
	bestIdx = -1
	bestPeak := uint64(math.MaxUint64)
	bestDstAfter = uint64(math.MaxUint64)
	bestPlannedIn := math.MaxInt
	skip = skipCapacity

	srcNode := &p.nodes[srcIdx]
	domainsBefore := 0
	if p.policy.EnforceFailureDomains {
		domainsBefore = countDistinctDomains(r.Replicas, -1, 0, p.nodes)
	}

	for dstIdx := range p.nodes {
		if dstIdx == srcIdx {
			continue
		}
		dst := &p.nodes[dstIdx]
		if !dst.canAcceptTarget(p.policy) || slices.Contains(r.Replicas, dstIdx) {
			continue
		}
		// Failure-domain preservation / improvement constraint.
		if p.policy.EnforceFailureDomains && dst.domainID != 0 {
			if remainingReplicasShareDomain(r.Replicas, srcIdx, dst.domainID, p.nodes) {
				if skip == skipCapacity {
					skip = skipDomain
				}
				continue
			}
			domainsAfter := countDistinctDomains(r.Replicas, srcIdx, dst.domainID, p.nodes)
			if domainsAfter < domainsBefore || reason == MoveReasonFailureDomainRepair && domainsAfter == domainsBefore {
				if skip == skipCapacity {
					skip = skipDomain
				}
				continue
			}
		}

		// Hard disk / memory / load headroom safety rails.
		dstAfter, ok := projectedNodePressureAfterAdd(dst, r, p.policy)
		if !ok {
			continue
		}

		// Reverse-move ping-pong guard for balance moves.
		if reason == MoveReasonBalance && hasHist && p.policy.ReverseMoveCooldownTicks > 0 &&
			hist.lastMoveTick != 0 && tick < hist.lastMoveTick+p.policy.ReverseMoveCooldownTicks &&
			hist.lastSource == dst.id && hist.lastTarget == srcNode.id {
			skip = skipReverse
			continue
		}

		peakBefore := max(srcBefore, dst.pressurePPM)
		peakAfter := max(srcAfter, dstAfter)
		peakDelta := saturatingSub(peakBefore, peakAfter)
		// Headroom margin between source pressure before the move and target
		// pressure after the move. Requiring peakDelta > 0 and margin >=
		// MinScoreImprovementPPM prevents both near-equal deadband thrash and
		// overshoot ping-pong, while still converging smoothly at 500-range
		// scale where one range is a small fraction of node capacity.
		margin := saturatingSub(srcBefore, dstAfter)
		if reason == MoveReasonBalance && (peakDelta == 0 || margin < p.policy.MinScoreImprovementPPM) {
			if skip != skipReverse {
				skip = skipHysteresis
			}
			continue
		}

		improvement := margin
		if improvement == 0 {
			improvement = peakDelta
		}

		better := false
		switch {
		case bestIdx < 0:
			better = true
		case peakAfter != bestPeak:
			better = peakAfter < bestPeak
		case dstAfter != bestDstAfter:
			better = dstAfter < bestDstAfter
		case dst.plannedIn != bestPlannedIn:
			better = dst.plannedIn < bestPlannedIn
		default:
			better = dst.id < p.nodes[bestIdx].id
		}
		if better {
			bestIdx = dstIdx
			bestPeak = peakAfter
			bestDstBefore = dst.pressurePPM
			bestDstAfter = dstAfter
			bestImprovement = improvement
			bestPlannedIn = dst.plannedIn
		}
	}
	if bestIdx >= 0 {
		skip = skipNone
	}
	return bestIdx, bestDstBefore, bestDstAfter, bestImprovement, skip
}

func projectedNodePressureAfterRemove(node *projectedNode, r *RangeState) uint64 {
	diskUsed := saturatingSub(node.diskUsed, r.SizeBytes)
	memUsed := saturatingSub(node.memUsed, r.MemoryBytes)
	loadUsed := saturatingSub(node.loadUsed, r.Load)
	return max(
		plannerUtilization(diskUsed, node.diskCap),
		plannerUtilization(memUsed, node.memCap),
		plannerUtilization(loadUsed, node.loadCap),
	)
}

// Overflow exceeds every valid planner limit. As in plannerUtilization,
// a resource without a capacity is excluded even if its usage overflows.
func projectedUtilization(used, added, capacity uint64) uint64 {
	if capacity == 0 {
		return 0
	}
	if added > math.MaxUint64-used {
		return math.MaxUint64
	}
	return utilizationPPM(used+added, capacity)
}

func projectedNodePressureAfterAdd(
	node *projectedNode,
	r *RangeState,
	policy PlannerPolicy,
) (uint64, bool) {
	disk := projectedUtilization(node.diskUsed, r.SizeBytes, node.diskCap)
	if disk > policy.MaxTargetDiskPPM {
		return 0, false
	}
	mem := projectedUtilization(node.memUsed, r.MemoryBytes, node.memCap)
	if mem > policy.MaxTargetMemoryPPM {
		return 0, false
	}
	load := projectedUtilization(node.loadUsed, r.Load, node.loadCap)
	if load > policy.MaxTargetLoadPPM {
		return 0, false
	}
	return max(disk, mem, load), true
}

func applyProjectedMove(src, dst *projectedNode, r *RangeState, policy PlannerPolicy) {
	src.diskUsed = saturatingSub(src.diskUsed, r.SizeBytes)
	src.memUsed = saturatingSub(src.memUsed, r.MemoryBytes)
	src.loadUsed = saturatingSub(src.loadUsed, r.Load)
	src.plannedOut++
	src.recompute(policy)

	dst.diskUsed = saturatingAddU64(dst.diskUsed, r.SizeBytes)
	dst.memUsed = saturatingAddU64(dst.memUsed, r.MemoryBytes)
	dst.loadUsed = saturatingAddU64(dst.loadUsed, r.Load)
	dst.plannedIn++
	dst.recompute(policy)
}

func replicaSharesDomain(replicas []int, pos int, nodes []projectedNode) bool {
	domainID := nodes[replicas[pos]].domainID
	if domainID == 0 {
		return false
	}
	for i, rep := range replicas {
		if i != pos && nodes[rep].domainID == domainID {
			return true
		}
	}
	return false
}

func remainingReplicasShareDomain(
	replicas []int,
	removedNode int,
	targetDomainID uint32,
	nodes []projectedNode,
) bool {
	if targetDomainID == 0 {
		return false
	}
	for _, rep := range replicas {
		if rep == removedNode {
			continue
		}
		if nodes[rep].domainID == targetDomainID {
			return true
		}
	}
	return false
}

func countDistinctDomains(
	replicas []int,
	replacedNode int,
	replacementDomainID uint32,
	nodes []projectedNode,
) int {
	// Ranges have small RF (typically 3, at most 5-7), so inline fixed stack
	// deduplication stays zero-allocation.
	var seen [16]uint32
	count := 0
	for _, rep := range replicas {
		domainID := nodes[rep].domainID
		if rep == replacedNode {
			domainID = replacementDomainID
		}
		if domainID == 0 {
			continue
		}
		dup := false
		for i := 0; i < count; i++ {
			if seen[i] == domainID {
				dup = true
				break
			}
		}
		if !dup && count < len(seen) {
			seen[count] = domainID
			count++
		}
	}
	return count
}

func saturatingSub(a, b uint64) uint64 {
	if b >= a {
		return 0
	}
	return a - b
}

func saturatingAddU64(a, b uint64) uint64 {
	if b > math.MaxUint64-a {
		return math.MaxUint64
	}
	return a + b
}
