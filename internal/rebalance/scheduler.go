package rebalance

import (
	"cmp"
	"errors"
	"math"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
)

var (
	// ErrInvalidPlannerConfig reports an invalid multi-range rebalance planner
	// policy or input state.
	ErrInvalidPlannerConfig = errors.New("rebalance: invalid cluster rebalance planner configuration")
)

// MoveReason classifies why the cluster rebalance planner scheduled a move.
// Lower numeric values take strictly higher scheduling priority.
type MoveReason uint8

const (
	// MoveReasonDrainEvacuation evacuates replicas off a draining or unhealthy
	// node onto healthy capacity.
	MoveReasonDrainEvacuation MoveReason = iota + 1
	// MoveReasonOverloadEvacuation evacuates replicas off a node whose disk,
	// memory, or load utilization breached its overload watermark.
	MoveReasonOverloadEvacuation
	// MoveReasonFailureDomainRepair separates co-located replicas of one range
	// that currently share a failure domain.
	MoveReasonFailureDomainRepair
	// MoveReasonBalance reduces steady-state pressure skew across healthy nodes
	// subject to score-improvement hysteresis and anti-ping-pong cooldowns.
	MoveReasonBalance
)

var moveReasonNames = [...]string{
	MoveReasonDrainEvacuation:     "drain-evacuation",
	MoveReasonOverloadEvacuation:  "overload-evacuation",
	MoveReasonFailureDomainRepair: "failure-domain-repair",
	MoveReasonBalance:             "balance",
}

func (reason MoveReason) String() string {
	if int(reason) < len(moveReasonNames) && moveReasonNames[reason] != "" {
		return moveReasonNames[reason]
	}
	return "unknown"
}

// NodeState describes one physical node in a rebalance planning cut.
type NodeState struct {
	ID                  distribution.EndpointID
	FailureDomain       string
	Healthy             bool
	Draining            bool
	DiskUsedBytes       uint64
	DiskCapacityBytes   uint64
	MemoryUsedBytes     uint64
	MemoryCapacityBytes uint64
	LoadUsed            uint64
	LoadCapacity        uint64
	ActiveReceives      uint16
	MaxReceives         uint16
	ActiveSends         uint16
	MaxSends            uint16
}

// RangeState describes one replicated range's current placement and footprint.
// Replicas holds indices into ClusterState.Nodes (e.g. 3 entries for RF3).
type RangeState struct {
	ID             uint64
	Distribution   distribution.DistributionName
	Shard          distribution.ShardID
	Replicas       []int
	SizeBytes      uint64
	MemoryBytes    uint64
	Load           uint64
	MigrationBytes uint64
}

// ClusterState is one immutable, logical-tick-fenced planning snapshot.
type ClusterState struct {
	Tick   uint64
	Nodes  []NodeState
	Ranges []RangeState
}

// PlannedMove is one advisory replica relocation selected by Planner.
type PlannedMove struct {
	RangeID                 uint64
	Distribution            distribution.DistributionName
	Shard                   distribution.ShardID
	SourceNode              int
	TargetNode              int
	SourceEndpoint          distribution.EndpointID
	TargetEndpoint          distribution.EndpointID
	Reason                  MoveReason
	SourcePressureBeforePPM uint64
	SourcePressureAfterPPM  uint64
	TargetPressureBeforePPM uint64
	TargetPressureAfterPPM  uint64
	ScoreImprovementPPM     uint64
	MigrationBytes          uint64
}

// PlannerPolicy bounds move rate, oscillation hysteresis, cooldowns, headroom
// safety rails, overload evacuation triggers, and failure-domain enforcement.
type PlannerPolicy struct {
	MaxMovesPerTick          int
	MaxMovesPerSourceNode    int
	MaxMovesPerTargetNode    int
	MaxMigrationBytesPerTick uint64

	// Anti-oscillation / anti-ping-pong controls.
	MinScoreImprovementPPM   uint64
	RangeCooldownTicks       uint64
	NodeCooldownTicks        uint64
	ReverseMoveCooldownTicks uint64
	FailureBackoffBaseTicks  uint64
	FailureBackoffMaxTicks   uint64

	// Hard target headroom rails (in PPM). Moves are never scheduled onto a
	// target whose post-move utilization would exceed these ceilings.
	MaxTargetDiskPPM   uint64
	MaxTargetMemoryPPM uint64
	MaxTargetLoadPPM   uint64

	// Proactive evacuation thresholds (in PPM). Nodes at or above these
	// ceilings evacuate replicas onto healthy nodes with headroom.
	OverloadDiskPPM   uint64
	OverloadMemoryPPM uint64
	OverloadLoadPPM   uint64

	EnforceFailureDomains bool
	AutoRecordCooldowns   bool
}

// DefaultPlannerPolicy returns conservative production-scale defaults for
// multi-range rebalance stability.
func DefaultPlannerPolicy() PlannerPolicy {
	return PlannerPolicy{
		MaxMovesPerTick:          8,
		MaxMovesPerSourceNode:    2,
		MaxMovesPerTargetNode:    2,
		MaxMigrationBytesPerTick: 1 << 30,

		MinScoreImprovementPPM:   50_000,
		RangeCooldownTicks:       8,
		NodeCooldownTicks:        2,
		ReverseMoveCooldownTicks: 24,
		FailureBackoffBaseTicks:  4,
		FailureBackoffMaxTicks:   64,

		MaxTargetDiskPPM:   850_000,
		MaxTargetMemoryPPM: 850_000,
		MaxTargetLoadPPM:   850_000,

		OverloadDiskPPM:   900_000,
		OverloadMemoryPPM: 900_000,
		OverloadLoadPPM:   900_000,

		EnforceFailureDomains: true,
		AutoRecordCooldowns:   true,
	}
}

// Validate checks every policy bound for coherence.
func (policy PlannerPolicy) Validate() error {
	if policy.MaxMovesPerTick <= 0 ||
		policy.MaxMovesPerSourceNode <= 0 ||
		policy.MaxMovesPerTargetNode <= 0 ||
		policy.MaxTargetDiskPPM == 0 || policy.MaxTargetDiskPPM > autosplit.PPM ||
		policy.MaxTargetMemoryPPM == 0 || policy.MaxTargetMemoryPPM > autosplit.PPM ||
		policy.MaxTargetLoadPPM == 0 || policy.MaxTargetLoadPPM > autosplit.PPM ||
		policy.OverloadDiskPPM < policy.MaxTargetDiskPPM || policy.OverloadDiskPPM > autosplit.PPM ||
		policy.OverloadMemoryPPM < policy.MaxTargetMemoryPPM || policy.OverloadMemoryPPM > autosplit.PPM ||
		policy.OverloadLoadPPM < policy.MaxTargetLoadPPM || policy.OverloadLoadPPM > autosplit.PPM {
		return ErrInvalidPlannerConfig
	}
	return nil
}

// PlannerStats summarizes why candidates were skipped without heap allocations.
type PlannerStats struct {
	ConsideredRanges     int
	SelectedMoves        int
	EvacuationMoves      int
	DomainRepairMoves    int
	BalanceMoves         int
	SkippedCooldown      int
	SkippedReverseGuard  int
	SkippedHysteresis    int
	SkippedCapacityRail  int
	SkippedFailureDomain int
	SkippedBudget        int
}

type rangeCooldownState struct {
	lastMoveTick    uint64
	lastSource      distribution.EndpointID
	lastTarget      distribution.EndpointID
	backoffUntil    uint64
	consecutiveFail uint8
}

type projectedNode struct {
	id           distribution.EndpointID
	domain       string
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

func (n *projectedNode) recompute(policy PlannerPolicy) {
	n.diskPPM = utilizationPPM(n.diskUsed, n.diskCap)
	if n.diskCap == 0 {
		n.diskPPM = 0
	}
	n.memPPM = utilizationPPM(n.memUsed, n.memCap)
	if n.memCap == 0 {
		n.memPPM = 0
	}
	n.loadPPM = utilizationPPM(n.loadUsed, n.loadCap)
	if n.loadCap == 0 {
		n.loadPPM = 0
	}
	n.pressurePPM = max(n.diskPPM, max(n.memPPM, n.loadPPM))
	n.mustEvacuate = !n.healthy || n.draining
	n.overloaded = (n.diskCap != 0 && n.diskPPM >= policy.OverloadDiskPPM) ||
		(n.memCap != 0 && n.memPPM >= policy.OverloadMemoryPPM) ||
		(n.loadCap != 0 && n.loadPPM >= policy.OverloadLoadPPM)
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

type plannerCandidate struct {
	rangeIdx       int
	rangeID        uint64
	sourceNode     int
	reason         MoveReason
	sourcePressure uint64
	migrationBytes uint64
}

// Planner computes deterministic, hysteresis-guarded, failure-domain-aware,
// and headroom-safe replica moves across 100-500+ ranges. Scratch slices are
// retained across PlanInto calls so steady-state ticks perform zero heap
// allocations. It is safe for concurrent use.
type Planner struct {
	mu           sync.Mutex
	policy       PlannerPolicy
	nodes        []projectedNode
	candidates   []plannerCandidate
	movedRange   []bool
	domainNames  []string
	rangeHistory map[uint64]rangeCooldownState
	nodeCooldown map[distribution.EndpointID]uint64
}

// NewPlanner creates a cluster rebalance planner with validated policy bounds.
func NewPlanner(policy PlannerPolicy) (*Planner, error) {
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	return &Planner{
		policy:       policy,
		rangeHistory: make(map[uint64]rangeCooldownState, 64),
		nodeCooldown: make(map[distribution.EndpointID]uint64, 32),
	}, nil
}

// RecordMoveSuccess records a completed move, resetting consecutive failure
// backoff and arming range, node, and reverse-move anti-ping-pong cooldowns.
func (p *Planner) RecordMoveSuccess(move PlannedMove, tick uint64) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.recordPlannedLocked(move, tick)
}

// RecordMoveFailure records a failed or aborted move and engages capped
// exponential tick backoff on that range so failing moves do not storm.
func (p *Planner) RecordMoveFailure(rangeID uint64, tick uint64) uint64 {
	if p == nil {
		return 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	state := p.rangeHistory[rangeID]
	if state.consecutiveFail < 16 {
		state.consecutiveFail++
	}
	base := p.policy.FailureBackoffBaseTicks
	if base == 0 {
		base = 4
	}
	ceiling := p.policy.FailureBackoffMaxTicks
	if ceiling < base {
		ceiling = max(base*16, 64)
	}
	delay := cappedBackoff(base, ceiling, state.consecutiveFail)
	if tick > math.MaxUint64-delay {
		state.backoffUntil = math.MaxUint64
	} else {
		state.backoffUntil = tick + delay
	}
	p.rangeHistory[rangeID] = state
	return delay
}

// PruneCooldowns removes stale history entries for ranges/nodes that have
// completely cooled down by tick, bounding retained map cardinality.
func (p *Planner) PruneCooldowns(tick uint64) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	maxWindow := max(p.policy.RangeCooldownTicks, p.policy.ReverseMoveCooldownTicks)
	for rangeID, st := range p.rangeHistory {
		if tick >= st.backoffUntil && (st.lastMoveTick == 0 || tick >= st.lastMoveTick+maxWindow) {
			delete(p.rangeHistory, rangeID)
		}
	}
	for nodeID, lastTick := range p.nodeCooldown {
		if tick >= lastTick+p.policy.NodeCooldownTicks {
			delete(p.nodeCooldown, nodeID)
		}
	}
}

func (p *Planner) recordPlannedLocked(move PlannedMove, tick uint64) {
	p.rangeHistory[move.RangeID] = rangeCooldownState{
		lastMoveTick:    tick,
		lastSource:      move.SourceEndpoint,
		lastTarget:      move.TargetEndpoint,
		backoffUntil:    0,
		consecutiveFail: 0,
	}
	if move.SourceEndpoint != "" {
		p.nodeCooldown[move.SourceEndpoint] = tick
	}
}

// Plan evaluates state and returns a detached slice of planned moves.
func (p *Planner) Plan(state ClusterState) ([]PlannedMove, PlannerStats, error) {
	moves, stats, err := p.PlanInto(state, nil)
	return moves, stats, err
}

// PlanInto evaluates state and appends selected moves into dst (reusing its
// capacity), keeping warm 500-range planning allocation-free.
func (p *Planner) PlanInto(
	state ClusterState,
	dst []PlannedMove,
) ([]PlannedMove, PlannerStats, error) {
	if p == nil || len(state.Nodes) == 0 {
		return dst[:0], PlannerStats{}, ErrInvalidPlannerConfig
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	out := dst[:0]
	var stats PlannerStats
	nodeCount := len(state.Nodes)
	if cap(p.nodes) < nodeCount {
		p.nodes = make([]projectedNode, nodeCount)
	} else {
		p.nodes = p.nodes[:nodeCount]
	}

	minEligiblePressure := uint64(math.MaxUint64)
	hasEligibleTarget := false
	p.domainNames = p.domainNames[:0]
	for i := range state.Nodes {
		src := &state.Nodes[i]
		if src.ID == "" {
			return out, stats, ErrInvalidPlannerConfig
		}
		var domainID uint32
		if src.FailureDomain != "" {
			for j, existing := range p.domainNames {
				if existing == src.FailureDomain {
					domainID = uint32(j + 1)
					break
				}
			}
			if domainID == 0 {
				p.domainNames = append(p.domainNames, src.FailureDomain)
				domainID = uint32(len(p.domainNames))
			}
		}
		pn := projectedNode{
			id:         src.ID,
			domain:     src.FailureDomain,
			domainID:   domainID,
			healthy:    src.Healthy,
			draining:   src.Draining,
			diskUsed:   src.DiskUsedBytes,
			diskCap:    src.DiskCapacityBytes,
			memUsed:    src.MemoryUsedBytes,
			memCap:     src.MemoryCapacityBytes,
			loadUsed:   src.LoadUsed,
			loadCap:    src.LoadCapacity,
			activeRecv: src.ActiveReceives,
			maxRecv:    src.MaxReceives,
			activeSend: src.ActiveSends,
			maxSend:    src.MaxSends,
		}
		pn.recompute(p.policy)
		p.nodes[i] = pn
		if pn.canAcceptTarget(p.policy) &&
			(pn.diskCap == 0 || pn.diskPPM < p.policy.MaxTargetDiskPPM) &&
			(pn.memCap == 0 || pn.memPPM < p.policy.MaxTargetMemoryPPM) &&
			(pn.loadCap == 0 || pn.loadPPM < p.policy.MaxTargetLoadPPM) {
			hasEligibleTarget = true
			if pn.pressurePPM < minEligiblePressure {
				minEligiblePressure = pn.pressurePPM
			}
		}
	}
	if !hasEligibleTarget || len(state.Ranges) == 0 {
		return out, stats, nil
	}

	rangeCount := len(state.Ranges)
	if cap(p.movedRange) < rangeCount {
		p.movedRange = make([]bool, rangeCount)
	} else {
		p.movedRange = p.movedRange[:rangeCount]
		clear(p.movedRange)
	}
	p.candidates = p.candidates[:0]

	for rIdx := range state.Ranges {
		r := &state.Ranges[rIdx]
		if len(r.Replicas) == 0 {
			continue
		}
		stats.ConsideredRanges++
		var hist rangeCooldownState
		var hasHist bool
		if len(p.rangeHistory) > 0 {
			hist, hasHist = p.rangeHistory[r.ID]
		}
		if hasHist && state.Tick < hist.backoffUntil {
			stats.SkippedCooldown++
			continue
		}
		rangeBalanceCooling := hasHist && p.policy.RangeCooldownTicks > 0 &&
			hist.lastMoveTick != 0 && state.Tick < hist.lastMoveTick+p.policy.RangeCooldownTicks

		migBytes := r.MigrationBytes
		if migBytes == 0 {
			migBytes = r.SizeBytes
		}

		for repPos, nodeIdx := range r.Replicas {
			if nodeIdx < 0 || nodeIdx >= nodeCount {
				return out, stats, ErrInvalidPlannerConfig
			}
			src := &p.nodes[nodeIdx]
			if !src.canSendSource(p.policy) {
				continue
			}

			var reason MoveReason
			switch {
			case src.mustEvacuate:
				reason = MoveReasonDrainEvacuation
			case src.overloaded:
				reason = MoveReasonOverloadEvacuation
			case p.policy.EnforceFailureDomains && replicaSharesDomain(r.Replicas, repPos, p.nodes):
				reason = MoveReasonFailureDomainRepair
			default:
				// Fast-path pruning: skip ranges that cannot possibly satisfy
				// hysteresis against even the coolest target in the cluster.
				if src.pressurePPM < minEligiblePressure ||
					src.pressurePPM-minEligiblePressure < p.policy.MinScoreImprovementPPM {
					continue
				}
				if rangeBalanceCooling {
					stats.SkippedCooldown++
					continue
				}
				if p.policy.NodeCooldownTicks > 0 && len(p.nodeCooldown) > 0 {
					if lastNodeTick, ok := p.nodeCooldown[src.id]; ok &&
						state.Tick < lastNodeTick+p.policy.NodeCooldownTicks {
						stats.SkippedCooldown++
						continue
					}
				}
				reason = MoveReasonBalance
			}

			p.candidates = append(p.candidates, plannerCandidate{
				rangeIdx:       rIdx,
				rangeID:        r.ID,
				sourceNode:     nodeIdx,
				reason:         reason,
				sourcePressure: src.pressurePPM,
				migrationBytes: migBytes,
			})
		}
	}

	if len(p.candidates) == 0 {
		return out, stats, nil
	}

	slices.SortFunc(p.candidates, comparePlannerCandidates)

	var totalMigrationBytes uint64
	for i := range p.candidates {
		if len(out) >= p.policy.MaxMovesPerTick {
			break
		}
		cand := p.candidates[i]
		if p.movedRange[cand.rangeIdx] {
			continue
		}
		if p.policy.MaxMigrationBytesPerTick != 0 &&
			cand.migrationBytes > p.policy.MaxMigrationBytesPerTick-totalMigrationBytes {
			stats.SkippedBudget++
			continue
		}
		src := &p.nodes[cand.sourceNode]
		if !src.canSendSource(p.policy) {
			stats.SkippedBudget++
			continue
		}
		// Re-verify urgency after earlier moves in this same tick reduced load.
		if cand.reason == MoveReasonOverloadEvacuation && !src.overloaded {
			continue
		}
		r := &state.Ranges[cand.rangeIdx]
		var hist rangeCooldownState
		var hasHist bool
		if len(p.rangeHistory) > 0 {
			hist, hasHist = p.rangeHistory[r.ID]
		}
		srcBefore := src.pressurePPM
		srcAfter := projectedNodePressureAfterRemove(src, r)

		targetIdx, dstBefore, dstAfter, improvement, skipReason := p.selectTargetLocked(
			r, cand.sourceNode, cand.reason, srcBefore, srcAfter, state.Tick, hist, hasHist,
		)
		if targetIdx < 0 {
			switch skipReason {
			case skipReverse:
				stats.SkippedReverseGuard++
			case skipHysteresis:
				stats.SkippedHysteresis++
			case skipCapacity:
				stats.SkippedCapacityRail++
			case skipDomain:
				stats.SkippedFailureDomain++
			}
			continue
		}

		dst := &p.nodes[targetIdx]
		applyProjectedMove(src, dst, r, p.policy)
		p.movedRange[cand.rangeIdx] = true
		totalMigrationBytes += cand.migrationBytes

		move := PlannedMove{
			RangeID:                 r.ID,
			Distribution:            r.Distribution,
			Shard:                   r.Shard,
			SourceNode:              cand.sourceNode,
			TargetNode:              targetIdx,
			SourceEndpoint:          src.id,
			TargetEndpoint:          dst.id,
			Reason:                  cand.reason,
			SourcePressureBeforePPM: srcBefore,
			SourcePressureAfterPPM:  srcAfter,
			TargetPressureBeforePPM: dstBefore,
			TargetPressureAfterPPM:  dstAfter,
			ScoreImprovementPPM:     improvement,
			MigrationBytes:          cand.migrationBytes,
		}
		out = append(out, move)
		stats.SelectedMoves++
		switch cand.reason {
		case MoveReasonDrainEvacuation, MoveReasonOverloadEvacuation:
			stats.EvacuationMoves++
		case MoveReasonFailureDomainRepair:
			stats.DomainRepairMoves++
		case MoveReasonBalance:
			stats.BalanceMoves++
		}
		if p.policy.AutoRecordCooldowns {
			p.recordPlannedLocked(move, state.Tick)
		}
	}

	return out, stats, nil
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
		if !dst.canAcceptTarget(p.policy) {
			continue
		}
		if rangeHasNode(r.Replicas, dstIdx) {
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
			if reason == MoveReasonFailureDomainRepair && domainsAfter <= domainsBefore {
				if skip == skipCapacity {
					skip = skipDomain
				}
				continue
			}
			if domainsAfter < domainsBefore {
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
		var peakDelta uint64
		if peakBefore > peakAfter {
			peakDelta = peakBefore - peakAfter
		}
		// Headroom margin between source pressure before the move and target
		// pressure after the move. Requiring peakDelta > 0 and margin >=
		// MinScoreImprovementPPM prevents both near-equal deadband thrash and
		// overshoot ping-pong, while still converging smoothly at 500-range
		// scale where one range is a small fraction of node capacity.
		var margin uint64
		if srcBefore > dstAfter {
			margin = srcBefore - dstAfter
		}

		if reason == MoveReasonBalance {
			if peakDelta == 0 || margin < p.policy.MinScoreImprovementPPM {
				if skip != skipReverse {
					skip = skipHysteresis
				}
				continue
			}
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
	var diskPPM, memPPM, loadPPM uint64
	if node.diskCap != 0 {
		diskPPM = utilizationPPM(diskUsed, node.diskCap)
	}
	if node.memCap != 0 {
		memPPM = utilizationPPM(memUsed, node.memCap)
	}
	if node.loadCap != 0 {
		loadPPM = utilizationPPM(loadUsed, node.loadCap)
	}
	return max(diskPPM, max(memPPM, loadPPM))
}

func projectedNodePressureAfterAdd(
	node *projectedNode,
	r *RangeState,
	policy PlannerPolicy,
) (uint64, bool) {
	var diskPPM, memPPM, loadPPM uint64
	if node.diskCap != 0 {
		if r.SizeBytes > math.MaxUint64-node.diskUsed {
			return 0, false
		}
		diskPPM = utilizationPPM(node.diskUsed+r.SizeBytes, node.diskCap)
		if diskPPM > policy.MaxTargetDiskPPM {
			return 0, false
		}
	}
	if node.memCap != 0 {
		if r.MemoryBytes > math.MaxUint64-node.memUsed {
			return 0, false
		}
		memPPM = utilizationPPM(node.memUsed+r.MemoryBytes, node.memCap)
		if memPPM > policy.MaxTargetMemoryPPM {
			return 0, false
		}
	}
	if node.loadCap != 0 {
		if r.Load > math.MaxUint64-node.loadUsed {
			return 0, false
		}
		loadPPM = utilizationPPM(node.loadUsed+r.Load, node.loadCap)
		if loadPPM > policy.MaxTargetLoadPPM {
			return 0, false
		}
	}
	return max(diskPPM, max(memPPM, loadPPM)), true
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

func rangeHasNode(replicas []int, nodeIdx int) bool {
	return slices.Contains(replicas, nodeIdx)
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

func comparePlannerCandidates(a, b plannerCandidate) int {
	if order := cmp.Compare(a.reason, b.reason); order != 0 {
		return order
	}
	if order := cmp.Compare(b.sourcePressure, a.sourcePressure); order != 0 {
		return order
	}
	if order := cmp.Compare(a.migrationBytes, b.migrationBytes); order != 0 {
		return order
	}
	if order := cmp.Compare(a.rangeID, b.rangeID); order != 0 {
		return order
	}
	return cmp.Compare(a.sourceNode, b.sourceNode)
}

func cappedBackoff(base, ceiling uint64, failures uint8) uint64 {
	delay := base
	for step := uint8(1); step < failures && delay < ceiling; step++ {
		if delay > ceiling-delay {
			return ceiling
		}
		delay <<= 1
	}
	return min(delay, ceiling)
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
