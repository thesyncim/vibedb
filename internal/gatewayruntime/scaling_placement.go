package gatewayruntime

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replicacontrol"
	"github.com/thesyncim/vibedb/internal/scaling"
)

// A physical group may serve several routes. Enrollment and inventory
// reads visit it once in the order of its first appearance in the catalog.
type scalingGroupSet struct {
	tbl groupKeyTable[struct{}]
}

func makeScalingGroupSet(hint int) scalingGroupSet {
	return scalingGroupSet{tbl: newGroupKeyTable[struct{}](hint)}
}

func (seen *scalingGroupSet) add(group raftmember.GroupKey) bool {
	if _, found := seen.tbl.get(group); found {
		return false
	}
	seen.tbl.put(group, struct{}{})
	return true
}

func (controller *ScalingController) plan(ctx context.Context, intent gateway.ScalingIntent) (scaling.PlacementPlan, error) {
	request, budgetErr := scalingRemainingRequest(intent)
	if budgetErr != nil {
		// The last permitted move may have completed the operation. Evaluate a
		// fresh advisory cut so exhaustion does not prevent proving convergence;
		// the result below must contain no work before it can escape this fence.
		request = intent.Request
	}
	snapshot, err := controller.catalog.Read(ctx)
	if err != nil || snapshot == nil {
		return scaling.PlacementPlan{}, errors.Join(err, errors.New("catalog snapshot unavailable"))
	}
	catalogDigest, digestErr := gateway.CatalogSnapshotDigest(snapshot)
	if digestErr != nil {
		return scaling.PlacementPlan{}, digestErr
	}
	var nodes []gateway.NodeRecord
	var initialDirectory gateway.NodeDirectoryCut
	if reader, ok := controller.directory.(gateway.NodeDirectoryCutReader); ok {
		initialDirectory, err = reader.ReadNodeDirectoryCut(ctx)
		if err != nil {
			return scaling.PlacementPlan{}, err
		}
		nodes, err = scalingPlacementNodes(initialDirectory, snapshot.Generation())
		if err != nil {
			return scaling.PlacementPlan{}, err
		}
	} else {
		nodes, err = controller.directory.ListNodes(ctx)
		if err != nil {
			return scaling.PlacementPlan{}, err
		}
	}
	if controller.capacity == nil {
		return scaling.PlacementPlan{}, errors.New("authenticated capacity observer is not configured")
	}
	demands, groups, err := controller.collectCapacity(ctx, intent, snapshot, nodes)
	if err != nil {
		return scaling.PlacementPlan{}, err
	}
	var inflight []gateway.GroupEnrollmentIntent
	seen := makeScalingGroupSet(len(groups))
	for _, group := range groups {
		if !seen.add(group) {
			continue
		}
		rows, listErr := controller.directory.ListEnrollmentIntents(ctx, group)
		if listErr != nil {
			return scaling.PlacementPlan{}, listErr
		}
		inflight = append(inflight, rows...)
	}
	plan, err := scaling.Plan(scaling.PlacementInput{Snapshot: snapshot, Nodes: nodes,
		Request: request, Demands: demands, InFlight: inflight,
		Policy: scaling.DefaultPlacementPolicy()})
	if err != nil {
		return scaling.PlacementPlan{}, err
	}
	// Capacity observation is a detached physical cut. Re-read both replicated
	// authorities before admitting any move so a node lifecycle or catalog
	// publication racing the scan becomes a bounded retry instead of a stale
	// target reservation.
	latestSnapshot, readErr := controller.catalog.Read(ctx)
	if readErr != nil || latestSnapshot == nil {
		return scaling.PlacementPlan{}, errors.Join(readErr, gateway.ErrScalingRevision)
	}
	latestDigest, digestErr := gateway.CatalogSnapshotDigest(latestSnapshot)
	if digestErr != nil || latestSnapshot.Generation() != snapshot.Generation() || latestDigest != catalogDigest {
		return scaling.PlacementPlan{}, errors.Join(digestErr, gateway.ErrScalingRevision)
	}
	if reader, ok := controller.directory.(gateway.NodeDirectoryCutReader); ok {
		latestDirectory, readErr := reader.ReadNodeDirectoryCut(ctx)
		if readErr != nil || latestDirectory.Revision != initialDirectory.Revision || latestDirectory.Digest != initialDirectory.Digest {
			return scaling.PlacementPlan{}, errors.Join(readErr, gateway.ErrScalingRevision)
		}
	}
	if budgetErr != nil && plan.State != scaling.PlacementNoWork {
		return scaling.PlacementPlan{}, budgetErr
	}
	return plan, nil
}

// Each planning wave consumes the remaining operator budget. Completed child
// rows may have left the active directory, so the authority's atomic counters
// remain the admission fence across retries and controller restarts.
func scalingRemainingRequest(intent gateway.ScalingIntent) (gateway.ScalingIntentRequest, error) {
	request := intent.Request
	if intent.PlannedReplicas >= uint32(request.MaxMoves) {
		return request, fmt.Errorf("%w: scaling intent move budget exhausted", ErrScalingControllerBlocked)
	}
	request.MaxMoves -= uint16(intent.PlannedReplicas)
	if request.MaxMigrationBytes != 0 {
		if intent.AdmittedMigrationBytes >= request.MaxMigrationBytes {
			return request, fmt.Errorf("%w: scaling intent migration byte budget exhausted", ErrScalingControllerBlocked)
		}
		request.MaxMigrationBytes -= intent.AdmittedMigrationBytes
	}
	return request, nil
}

func (controller *ScalingController) collectCapacity(ctx context.Context, intent gateway.ScalingIntent, snapshot *gateway.Snapshot, nodes []gateway.NodeRecord) ([]scaling.ReplicaDemand, []raftmember.GroupKey, error) {
	var round [32]byte
	if _, err := rand.Read(round[:]); err != nil {
		return nil, nil, err
	}
	nodeByID := newNodeIDTable[int](len(nodes))
	for index := range nodes {
		nodeByID.put(nodes[index].NodeID, index)
	}
	// Reuse nodeByID for observations. Accepted reports always have a
	// nonzero revision, so an empty slot cannot match a physical cut.
	observedNodes := make([]replicacontrol.NodeCapacity, len(nodes))
	demands := make([]scaling.ReplicaDemand, 0, snapshot.ReplicatedRouteCount()*gateway.ServingReplicaCount)
	groups := make([]raftmember.GroupKey, 0, snapshot.ReplicatedRouteCount())
	var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	for index := 0; index < snapshot.ReplicatedRouteCount(); index++ {
		route, ok := snapshot.ReplicatedRouteAt(index, replicas[:0])
		if !ok {
			return nil, nil, errors.New("catalog route inventory changed during capacity scan")
		}
		groups = append(groups, route.Group)
		var progress []replicacontrol.Observation
		if controller.observation != nil {
			// Without a leader the plan proceeds; admission reads progress again
			// and refuses there.
			progress, _ = observeReplicaProgress(ctx, controller.observation, replicacontrol.Request{Operation: intent.ID,
				Step: scalingCapacityStep(intent.ID, route.Group, 0), Group: route.Group}, route.Replicas)
		}
		for ordinal, replica := range route.Replicas {
			nodeIndex, found := nodeByID.get(replica.Node)
			if !found {
				return nil, nil, fmt.Errorf("capacity node identity missing for %x", replica.Node)
			}
			request := replicacontrol.CapacityRequest{Operation: intent.ID, Round: round,
				Step: scalingCapacityStep(intent.ID, route.Group, uint8(ordinal)), Group: route.Group,
				TargetMember: replica.Member, ExpectedCatalogGeneration: snapshot.Generation(),
				MinimumApplied: 1}
			observation, observeErr := controller.capacity.Observe(ctx, replica.Node, request)
			if observeErr != nil {
				return nil, nil, fmt.Errorf("capacity %x group %x replica %d: %w", replica.Node, route.Group.GroupID, ordinal, observeErr)
			}
			if observation.CatalogGeneration != snapshot.Generation() || observation.Request != request ||
				observation.Identity.Group != route.Group || observation.Identity.MemberID != replica.Member ||
				observation.Identity.StoreID != replica.StoreID || observation.Identity.AllocationGeneration != route.AllocationGeneration ||
				observation.Identity.NodeIncarnation < replica.NodeIncarnation || observation.Node.NodeID != replica.Node ||
				observation.Node.NodeIncarnation != nodes[nodeIndex].Incarnation || observation.Applied == 0 || observation.SourceRevision == 0 ||
				observation.Node.Revision == 0 {
				return nil, nil, errors.New("capacity observation crossed catalog or node revision fence")
			}
			if prior := observedNodes[nodeIndex]; prior.Revision != 0 && prior != observation.Node {
				return nil, nil, errors.New("capacity observations for one node do not share a physical cut")
			}
			observedNodes[nodeIndex] = observation.Node
			// Keep the durable lifecycle/revision untouched. The detached physical
			// report updates only the live capacity dimensions consumed by placement.
			nodes[nodeIndex].Capacity = observation.Node.Capacity
			nodes[nodeIndex].Used = observation.Node.Used
			nodes[nodeIndex].MigrationCapacity = observation.Node.MigrationCapacity
			nodes[nodeIndex].MigrationUsed = observation.Node.MigrationUsed
			nodes[nodeIndex].MaxReceives = observation.Node.MaxReceives
			nodes[nodeIndex].ActiveReceives = observation.Node.ActiveReceives
			demands = append(demands, scaling.ReplicaDemand{CatalogGeneration: snapshot.Generation(),
				Group: route.Group, ReplicaOrdinal: uint8(ordinal), Demand: observation.Demand,
				MigrationBytes: observation.MigrationBytes, KnownEmpty: observation.KnownEmpty,
				Stuck: progress != nil && replicaStuck(progress[ordinal].Status, replica.Member,
					progress[ordinal].Progress, progress[ordinal].ProgressFound)})
		}
	}
	return demands, groups, nil
}

func scalingCapacityStep(operation [32]byte, group raftmember.GroupKey, ordinal uint8) [32]byte {
	hash := sha256.New()
	hash.Write([]byte("vibedb/scaling/capacity/v1\x00"))
	hash.Write(operation[:])
	hash.Write(group.ClusterID[:])
	hash.Write(group.ClusterIncarnation[:])
	hash.Write(group.ShardIncarnation[:])
	hash.Write(group.GroupID[:])
	hash.Write([]byte{ordinal})
	var result [32]byte
	hash.Sum(result[:0])
	return result
}

// scalingPlacementNodes binds unchanged directory rows to the catalog cut
// being planned. A row's CatalogGeneration records its last mutation, not the
// freshness of a new complete directory observation. The caller rechecks both
// directory digest/revision and catalog digest before admitting the plan.
func scalingPlacementNodes(cut gateway.NodeDirectoryCut, generation uint64) ([]gateway.NodeRecord, error) {
	if !cut.Valid() || generation == 0 || cut.CatalogGeneration > generation {
		return nil, gateway.ErrScalingRevision
	}
	nodes := slices.Clone(cut.Nodes)
	for index := range nodes {
		nodes[index].CatalogGeneration = generation
	}
	return nodes, nil
}
