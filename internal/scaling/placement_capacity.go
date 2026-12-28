package scaling

import (
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
)

type placementNodeBudget struct {
	reserved      autosplit.CapacityVector
	released      autosplit.CapacityVector
	migration     uint64
	sourceMoves   uint32
	targetMoves   uint32
	freshScaleOut bool
	invalidTarget bool
}

type placementState struct {
	budgets          []placementNodeBudget
	totalMigration   uint64
	plannedMigration uint64
	groups           map[raftmember.GroupKey]struct{}
	groupTargets     map[groupNodeKey]struct{}
	invalidTargets   []PlacementBlocker
}

type groupNodeKey struct {
	group raftmember.GroupKey
	node  int
}

func (candidate *placementCandidate) projectedSource(node gateway.NodeRecord, budget *placementNodeBudget) (uint64, uint64, bool) {
	base, ok := budget.projectedBase(node, true)
	if !ok {
		return 0, 0, false
	}
	after := base
	for resource := range autosplit.ResourceCount {
		release := candidate.demand[resource]
		if release > after[resource] {
			return 0, 0, false
		}
		after[resource] -= release
	}
	return pressure(node.Capacity, base), pressure(node.Capacity, after), true
}

func (candidate *placementCandidate) projectedTarget(node gateway.NodeRecord, budget *placementNodeBudget) (uint64, bool, string) {
	// A target copy is admitted against transient physical usage. A source
	// release is credited only after that move retires, so two simultaneous
	// copies cannot use the same bytes twice.
	base, ok := budget.projectedBase(node, false)
	if !ok {
		return 0, false, BlockerOverflow
	}
	projected := base
	for resource := range autosplit.ResourceCount {
		if candidate.demand[resource] > math.MaxUint64-projected[resource] {
			return 0, false, BlockerOverflow
		}
		projected[resource] += candidate.demand[resource]
		if projected[resource] > node.Capacity[resource] {
			return 0, false, BlockerTargetCapacity
		}
	}
	if reason := budget.checkMigration(node, candidate.migrationBytes); reason != "" {
		return 0, false, reason
	}
	return pressure(node.Capacity, projected), true, ""
}

func (budget *placementNodeBudget) checkMigration(node gateway.NodeRecord, additional uint64) string {
	if budget.migration > math.MaxUint64-node.MigrationUsed {
		return BlockerOverflow
	}
	used := node.MigrationUsed + budget.migration
	if additional > math.MaxUint64-used {
		return BlockerOverflow
	}
	if used+additional > node.MigrationCapacity {
		return BlockerMigrationCapacity
	}
	return ""
}

func (budget *placementNodeBudget) projectedBase(node gateway.NodeRecord, creditRelease bool) (autosplit.CapacityVector, bool) {
	base := node.Used
	released := budget.released
	reserved := budget.reserved
	for resource := range autosplit.ResourceCount {
		if creditRelease {
			if released[resource] > base[resource] {
				return autosplit.CapacityVector{}, false
			}
			base[resource] -= released[resource]
		}
		if reserved[resource] > math.MaxUint64-base[resource] {
			return autosplit.CapacityVector{}, false
		}
		base[resource] += reserved[resource]
	}
	return base, true
}

func pressure(capacity, used autosplit.CapacityVector) uint64 {
	result := uint64(0)
	for resource := range autosplit.ResourceCount {
		if used[resource] == 0 {
			continue
		}
		if capacity[resource] == 0 {
			return math.MaxUint64
		}
		hi, lo := bits.Mul64(used[resource], 1_000_000)
		if hi >= capacity[resource] {
			return math.MaxUint64
		}
		value, _ := bits.Div64(hi, lo, capacity[resource])
		if value > result {
			result = value
		}
	}
	return result
}

func (budget *placementNodeBudget) pressureWithReservation(node gateway.NodeRecord) uint64 {
	base, ok := budget.projectedBase(node, false)
	if !ok {
		return math.MaxUint64
	}
	return pressure(node.Capacity, base)
}

func (state *placementState) reserveInFlight(target int, node gateway.NodeRecord, demand autosplit.CapacityVector, migrationBytes uint64) (bool, string) {
	reserved := state.budgets[target].reserved
	for resource := range autosplit.ResourceCount {
		if demand[resource] > math.MaxUint64-reserved[resource] ||
			reserved[resource] > math.MaxUint64-node.Used[resource] {
			return false, BlockerOverflow
		}
		projected := node.Used[resource] + reserved[resource]
		if demand[resource] > math.MaxUint64-projected {
			return false, BlockerOverflow
		}
		projected += demand[resource]
		if projected > node.Capacity[resource] {
			return false, BlockerTargetCapacity
		}
		reserved[resource] += demand[resource]
	}
	if migrationBytes > math.MaxUint64-state.totalMigration {
		return false, BlockerOverflow
	}
	if reason := state.budgets[target].checkMigration(node, migrationBytes); reason != "" {
		return false, reason
	}
	state.budgets[target].reserved = reserved
	state.budgets[target].migration += migrationBytes
	state.totalMigration += migrationBytes
	return true, ""
}

func (state *placementState) reserveMove(source, target int, sourceNode gateway.NodeRecord, move ReplicaMove) {
	released := state.budgets[source].released
	for resource := range autosplit.ResourceCount {
		release := move.Demand[resource]
		base := sourceNode.Used[resource]
		if prior := released[resource]; prior < base {
			base -= prior
		} else {
			base = 0
		}
		if release > base {
			// A selected move has already passed projectedSource. Keep this
			// defensive clamp so a future accounting change cannot over-release
			// a source and make a later target check unsound.
			release = base
		}
		released[resource] = released[resource] + release
	}
	state.budgets[source].released = released
	reserved := state.budgets[target].reserved
	for resource := range autosplit.ResourceCount {
		reserved[resource] = reserved[resource] + move.Demand[resource]
	}
	state.budgets[target].reserved = reserved
	state.budgets[target].migration += move.MigrationBytes
	state.totalMigration += move.MigrationBytes
	state.plannedMigration += move.MigrationBytes
	state.budgets[source].sourceMoves++
	state.budgets[target].targetMoves++
}
