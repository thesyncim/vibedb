package splitcontroller

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/shardcontrol"
)

type PlanAdmissionRoutePublisher interface {
	InstallPlanRoutes(*gateway.Snapshot, *Plan, PlanAdmission) error
}

type admittedPlanRouteKey struct {
	operation OperationID
	digest    [32]byte
}

type admittedPlanRoutes struct {
	routes       []gateway.ReplicatedRoute
	sealedSource gateway.ReplicatedRoute
}

type admittedPlanRouteEntry struct {
	key    admittedPlanRouteKey
	routes admittedPlanRoutes
}

func findAdmittedPlanRoute(entries []admittedPlanRouteEntry, key admittedPlanRouteKey) (int, bool) {
	for i := range entries {
		if entries[i].key == key {
			return i, true
		}
	}
	return -1, false
}

func cloneAdmittedPlanRoutes(src []admittedPlanRouteEntry) []admittedPlanRouteEntry {
	if len(src) == 0 {
		return nil
	}
	dst := make([]admittedPlanRouteEntry, len(src))
	copy(dst, src)
	return dst
}

// DynamicShardActionRoutes is the bounded gateway-local routing capability
// for admitted split operations. Child routes come from the authenticated
// PlanIntent and the exact catalog endpoint directory; no DNS or manifest
// fallback exists. A route becomes visible only after RF3 admission settles.
type DynamicShardActionRoutes struct {
	mu    sync.Mutex
	plans []admittedPlanRouteEntry
	snap  atomic.Pointer[[]admittedPlanRouteEntry]
	limit int
}

func NewDynamicShardActionRoutes(limit int) (*DynamicShardActionRoutes, error) {
	if limit <= 0 || limit > AbsoluteMaxShardActionGrants {
		return nil, ErrShardControlRoute
	}
	var empty []admittedPlanRouteEntry
	routes := &DynamicShardActionRoutes{plans: make([]admittedPlanRouteEntry, 0, min(limit, 64)), limit: limit}
	routes.snap.Store(&empty)
	return routes, nil
}

func (directory *DynamicShardActionRoutes) InstallPlanRoutes(
	catalog *gateway.Snapshot, plan *Plan, admission PlanAdmission,
) error {
	if directory == nil || catalog == nil || plan == nil ||
		plan.OperationID() != admission.Operation || admission.PlanDigest == ([32]byte{}) {
		return ErrShardControlRoute
	}
	if _, err := admission.Open(catalog); err != nil {
		return errors.Join(ErrShardControlRoute, err)
	}
	routes, err := exactAdmittedPlanRoutes(catalog, plan)
	if err != nil {
		return err
	}
	sealed := cloneReplicatedRoute(routes[0])
	sealed.Command.OwnershipEpoch = uint64(plan.children[plan.retained].OwnershipEpoch)
	sealed.Command.RoutingVersion = uint64(plan.targetManifest.Version())
	sealed.Command.RouteGeneration = plan.planTargetRouteGeneration()
	key := admittedPlanRouteKey{operation: admission.Operation, digest: admission.PlanDigest}
	directory.mu.Lock()
	defer directory.mu.Unlock()
	if idx, found := findAdmittedPlanRoute(directory.plans, key); found {
		directory.plans[idx].routes = admittedPlanRoutes{routes: routes, sealedSource: sealed}
	} else {
		if len(directory.plans) == directory.limit {
			return ErrShardControlRoute
		}
		directory.plans = append(directory.plans, admittedPlanRouteEntry{
			key: key, routes: admittedPlanRoutes{routes: routes, sealedSource: sealed},
		})
	}
	next := cloneAdmittedPlanRoutes(directory.plans)
	directory.snap.Store(&next)
	return nil
}

func (directory *DynamicShardActionRoutes) ResolveShardControl(
	_ context.Context, target ShardActionTarget, action Action, request shardcontrol.Request,
) (gateway.ReplicatedRoute, error) {
	if directory == nil || !target.valid() || request.Operation == ([32]byte{}) ||
		request.PlanDigest == ([32]byte{}) {
		return gateway.ReplicatedRoute{}, fmt.Errorf("%w: request names no operation, plan or valid target", ErrShardControlRoute)
	}
	key := admittedPlanRouteKey{operation: OperationID(request.Operation), digest: request.PlanDigest}
	snapPtr := directory.snap.Load()
	var set admittedPlanRoutes
	var found bool
	if snapPtr != nil {
		if idx, ok := findAdmittedPlanRoute(*snapPtr, key); ok {
			set, found = (*snapPtr)[idx].routes, true
		}
	}
	if found {
		// These control-only coordinates are derived from the admitted plan,
		// not published as a client route before the certified catalog CAS.
		if sourceSealedActionMask()&actionBit(action.Kind) != 0 && targetMatchesRoute(target, set.sealedSource) {
			return cloneReplicatedRoute(set.sealedSource), nil
		}
		for _, route := range set.routes {
			if targetMatchesRoute(target, route) {
				return cloneReplicatedRoute(route), nil
			}
		}
	}
	if !found {
		return gateway.ReplicatedRoute{}, fmt.Errorf("%w: operation has no admitted route set", ErrShardControlRoute)
	}
	return gateway.ReplicatedRoute{}, fmt.Errorf("%w: no admitted route matches the target fence", ErrShardControlRoute)
}

// retire removes only the exact admitted route set. It is intentionally
// private: callers must pass through TerminalSplitOperationRetirer so catalog
// terminal authority is checked before a live route disappears.
func (directory *DynamicShardActionRoutes) retire(operation OperationID, digest [32]byte) {
	if directory == nil || operation == (OperationID{}) || digest == ([32]byte{}) {
		return
	}
	directory.mu.Lock()
	key := admittedPlanRouteKey{operation: operation, digest: digest}
	if idx, found := findAdmittedPlanRoute(directory.plans, key); found {
		last := len(directory.plans) - 1
		directory.plans[idx] = directory.plans[last]
		directory.plans[last] = admittedPlanRouteEntry{}
		directory.plans = directory.plans[:last]
		next := cloneAdmittedPlanRoutes(directory.plans)
		directory.snap.Store(&next)
	}
	directory.mu.Unlock()
}

func exactAdmittedPlanRoutes(catalog *gateway.Snapshot, plan *Plan) ([]gateway.ReplicatedRoute, error) {
	source, ok := catalog.ResolveReplicatedRoute(
		plan.source.Distribution, plan.source.Shard,
		make([]gateway.ReplicatedEndpoint, 0, gateway.ServingReplicaCount),
	)
	if !ok || len(source.Replicas) != gateway.ServingReplicaCount {
		return nil, ErrShardControlRoute
	}
	routes := make([]gateway.ReplicatedRoute, 1, int(plan.childCount))
	routes[0] = cloneReplicatedRoute(source)
	for child := uint8(0); child < plan.childCount; child++ {
		target, present := plan.Target(child)
		if !present {
			continue
		}
		route, err := exactPreparedChildRoute(catalog, plan, child, target)
		if err != nil {
			return nil, err
		}
		routes = append(routes, route)
	}
	return routes, nil
}

func exactPreparedChildRoute(
	catalog *gateway.Snapshot, plan *Plan, child uint8, target ChildTarget,
) (gateway.ReplicatedRoute, error) {
	if catalog == nil || plan == nil || len(target.Replicas) != gateway.ServingReplicaCount {
		return gateway.ReplicatedRoute{}, ErrShardControlRoute
	}
	binding := target.SQL.Binding
	group := raftmember.GroupKey{
		ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
		TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
		ShardIncarnation:      binding.ShardIncarnation, GroupID: binding.GroupID,
	}
	command := commandFenceFromChildTarget(target)
	if child >= plan.childCount {
		return gateway.ReplicatedRoute{}, ErrShardControlRoute
	}
	identity := plan.children[child]
	if identity.Shard == "" || group == (raftmember.GroupKey{}) || !command.Valid() ||
		uint64(identity.AllocationGeneration) != binding.AllocationGeneration {
		return gateway.ReplicatedRoute{}, ErrShardControlRoute
	}
	replicas := make([]gateway.ReplicatedEndpoint, len(target.Replicas))
	for index, replica := range target.Replicas {
		peerAddress, peerErr := catalog.Address(replica.Endpoint)
		nativeAddress, nativeErr := catalog.Address(replica.NativeEndpoint)
		controlAddress, controlErr := catalog.Address(replica.ControlEndpoint)
		if peerErr != nil || nativeErr != nil || controlErr != nil {
			return gateway.ReplicatedRoute{}, errors.Join(ErrShardControlRoute, peerErr, nativeErr, controlErr)
		}
		if !validChildReplicaAddresses(replica) ||
			((replica.PeerAddress != "" || replica.NativeAddress != "" || replica.ControlAddress != "") &&
				(replica.PeerAddress != peerAddress || replica.NativeAddress != nativeAddress || replica.ControlAddress != controlAddress)) {
			return gateway.ReplicatedRoute{}, ErrShardControlRoute
		}
		replicas[index] = gateway.ReplicatedEndpoint{
			Member: replica.Member, Node: replica.Node, StoreID: replica.StoreID,
			NodeIncarnation: replica.NodeIncarnation,
			Endpoint:        string(replica.Endpoint), DataAddress: peerAddress,
			NativeEndpoint: string(replica.NativeEndpoint), Address: nativeAddress,
			ControlEndpoint: string(replica.ControlEndpoint), ControlAddress: controlAddress,
		}
	}
	return gateway.ReplicatedRoute{
		Distribution: plan.source.Distribution, Shard: identity.Shard, Group: group,
		AllocationGeneration: binding.AllocationGeneration, Command: command, Replicas: replicas,
	}, nil
}

func cloneReplicatedRoute(route gateway.ReplicatedRoute) gateway.ReplicatedRoute {
	clone := route
	clone.Replicas = append([]gateway.ReplicatedEndpoint(nil), route.Replicas...)
	return clone
}
