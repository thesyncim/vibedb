package gateway

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/shardservice"
)

// ReplicatedStaleRouteError is an authenticated replica's answer that the
// serving command it has applied differs from the command this gateway's
// catalog route named. The replica refused before admitting anything, and the
// error carries both commands so the caller knows which side is behind.
//
// When the replica's command covers the catalog's, the replica has applied a
// topology step (an ownership step, a routing or membership change) that the
// catalog this gateway holds does not publish yet: the gateway is behind, and
// awaitReplicatedRouteConvergence waits for the publication that covers it.
type ReplicatedStaleRouteError struct {
	Distribution         distribution.DistributionName
	Shard                distribution.ShardID
	Group                raftmember.GroupKey
	AllocationGeneration uint64
	Catalog              raftservice.CommandFence
	Replica              raftservice.CommandFence
	// refusal marks an observation carried by a stale-fence refusal of the
	// request itself rather than by a probe; it is a serving-fence refusal,
	// not an invalid route.
	refusal bool
}

func (err *ReplicatedStaleRouteError) Error() string {
	if err.refusal {
		return fmt.Sprintf("%v: observed command differs: catalog=%+v replica=%+v",
			raftservice.ErrServingFence, err.Catalog, err.Replica)
	}
	return fmt.Sprintf("%v: %v: observed command differs: catalog=%+v replica=%+v",
		ErrReplicatedRoute, raftservice.ErrServingFence, err.Catalog, err.Replica)
}

func (err *ReplicatedStaleRouteError) Is(target error) bool {
	return target == raftservice.ErrServingFence || target == ErrReplicatedRoute && !err.refusal
}

// CatalogBehind reports that the replica applied a command which covers the
// catalog's: every ordered generation is at least the catalog's and one is
// newer. Only then can a newer catalog publication make the route serve.
func (err *ReplicatedStaleRouteError) CatalogBehind() bool {
	return err != nil && err.Replica != err.Catalog && commandFenceCovers(err.Replica, err.Catalog)
}

// commandFenceCovers reports that next is the same serving contract as prior
// or a later one: no ordered generation moved back, and the relation manifest
// changes only with a newer schema generation.
func commandFenceCovers(next, prior raftservice.CommandFence) bool {
	return next.ReplicaSetVersion >= prior.ReplicaSetVersion &&
		next.ActivePolicyGeneration >= prior.ActivePolicyGeneration &&
		next.ProtectionEpoch >= prior.ProtectionEpoch &&
		next.OwnershipEpoch >= prior.OwnershipEpoch &&
		next.SchemaGeneration >= prior.SchemaGeneration &&
		next.RoutingVersion >= prior.RoutingVersion &&
		next.RouteGeneration >= prior.RouteGeneration &&
		(next.SchemaGeneration > prior.SchemaGeneration ||
			next.RelationManifestDigest == prior.RelationManifestDigest)
}

func replicatedStaleRoute(route ReplicatedRoute, observed raftservice.CommandFence) error {
	return &ReplicatedStaleRouteError{
		Distribution: route.Distribution, Shard: route.Shard, Group: route.Group,
		AllocationGeneration: route.AllocationGeneration,
		Catalog:              route.Command, Replica: observed,
	}
}

// replicatedStaleFenceRefusal keeps the replica's applied command from an
// authenticated stale-fence refusal that carries its serving state. A refusal
// without state, or whose state names another group or allocation, stays the
// bare refusal.
func replicatedStaleFenceRefusal(route ReplicatedRoute, response *shardservice.ReplicatedResponse) error {
	refusal := &ReplicatedRefusalError{Code: shardservice.ReplicatedRefusalStaleFence}
	if response == nil || !response.HasState ||
		response.State.Fence.Group != route.Group ||
		response.State.Fence.AllocationGeneration != route.AllocationGeneration ||
		response.State.Fence.Command == route.Command {
		return refusal
	}
	observed := replicatedStaleRoute(route, response.State.Fence.Command).(*ReplicatedStaleRouteError)
	observed.refusal = true
	return errors.Join(refusal, observed)
}

// catalogBehindObservations collects every observation in err that proves the
// pinned catalog is behind the replica it addressed. Other stale fences (a
// replica behind the catalog, or commands that moved in both directions) are
// not proof that a publication is pending and are not returned.
func catalogBehindObservations(err error, dst []*ReplicatedStaleRouteError) []*ReplicatedStaleRouteError {
	switch typed := err.(type) {
	case nil:
		return dst
	case *ReplicatedStaleRouteError:
		if typed.CatalogBehind() {
			dst = append(dst, typed)
		}
		return dst
	case interface{ Unwrap() []error }:
		for _, inner := range typed.Unwrap() {
			dst = catalogBehindObservations(inner, dst)
		}
		return dst
	case interface{ Unwrap() error }:
		return catalogBehindObservations(typed.Unwrap(), dst)
	default:
		return dst
	}
}

// provesCatalogBehind reports that err carries an authenticated replica's
// applied command which covers the route's: the catalog is behind it.
func provesCatalogBehind(err error) bool {
	var inline [1]*ReplicatedStaleRouteError
	return len(catalogBehindObservations(err, inline[:0])) != 0
}

// catalogCoversObservation reports whether snapshot no longer names the
// refused route: its shard now resolves to a command that covers the one the
// replica applied, or to another group or allocation (a split child, a
// replacement), or not at all. Planning against such a snapshot cannot repeat
// the same refusal.
func catalogCoversObservation(snapshot *Snapshot, observation *ReplicatedStaleRouteError) bool {
	if snapshot == nil {
		return false
	}
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	route, ok := snapshot.ResolveReplicatedRoute(observation.Distribution, observation.Shard, replicas[:0])
	if !ok || route.Group != observation.Group ||
		route.AllocationGeneration != observation.AllocationGeneration {
		return true
	}
	return commandFenceCovers(route.Command, observation.Replica)
}

// ErrReplicatedRouteNotConverged is the definite outcome of a request whose
// route a replica refused as older than its applied command, when the
// covering catalog publication did not reach this gateway before the
// request's deadline. Nothing was admitted; PostgreSQL clients see SQLSTATE
// 40001 and may retry the statement unchanged.
var ErrReplicatedRouteNotConverged error = &durableSQLStateError{
	message: "gateway: the catalog publication covering a replica's applied route did not arrive before the deadline; nothing was admitted, retry",
	state:   "40001",
}

// awaitReplicatedRouteConvergence is the one convergence barrier for a
// pre-admission refusal that proves this gateway's catalog is behind a
// replica's applied route. It reports false, doing nothing, when err carries
// no such proof.
//
// Otherwise it returns once the published catalog covers every refused route,
// so the caller re-plans the request against it. The wait is driven by catalog
// publications into holder (by this gateway's controllers and DDL, and by its
// authority refreshes): it asks refresh for a newer generation, then sleeps
// until a publication or its next refresh (on a backoff from 25 ms to 250 ms)
// and re-checks only the refused routes, sending nothing to any data group
// meanwhile. Each satisfied wait needs a publication whose
// route for the refused shard covers the replica's applied command, so a
// caller that re-plans after it makes progress through strictly newer
// catalogs. Only ctx bounds the wait; at its deadline the result is the
// retryable ErrReplicatedRouteNotConverged joined with the refusal.
func awaitReplicatedRouteConvergence(
	ctx context.Context, holder *CatalogHolder, refresh RefreshFunc, err error,
) (bool, error) {
	var inline [4]*ReplicatedStaleRouteError
	observations := catalogBehindObservations(err, inline[:0])
	if len(observations) == 0 || holder == nil || ctx == nil {
		return false, nil
	}
	covered := func(snapshot *Snapshot) bool {
		for _, observation := range observations {
			if !catalogCoversObservation(snapshot, observation) {
				return false
			}
		}
		return true
	}
	var (
		refreshErr error
		retry      *time.Timer
		delay      time.Duration
	)
	defer func() {
		if retry != nil {
			retry.Stop()
		}
	}()
	refreshDue := true
	for {
		published := holder.publication()
		current := holder.Current()
		if covered(current) {
			return true, nil
		}
		if cause := context.Cause(ctx); cause != nil {
			return true, errors.Join(ErrReplicatedRouteNotConverged, err, refreshErr, cause)
		}
		if refreshDue && refresh != nil && current != nil {
			// An authority read picks up a generation already published
			// elsewhere; the holder coalesces it with every other refresh in
			// flight. Nothing else may feed this holder for as long as its
			// control loop's interval, so the waiter keeps asking on a bounded
			// backoff while it also wakes on every publication. A refresh that
			// finds nothing newer, or fails, leaves the publication pending, and
			// a failure is reported only if the deadline arrives first.
			refreshDue = false
			refreshErr = holder.refreshAfter(ctx, current.Generation(), refresh)
			if errors.Is(refreshErr, ErrStaleGeneration) {
				refreshErr = nil
			}
			delay = min(max(2*delay, routeConvergenceFirstRefresh), routeConvergenceMaxRefresh)
			if retry == nil {
				retry = time.NewTimer(delay)
			} else {
				retry.Reset(delay)
			}
			continue
		}
		var retryDue <-chan time.Time
		if retry != nil {
			retryDue = retry.C
		}
		select {
		case <-ctx.Done():
		case <-published:
		case <-retryDue:
			refreshDue = true
		}
	}
}

// The convergence waiter's authority refresh backoff: liveness only, since
// the wait ends on catalogCoversObservation and nothing else.
const (
	routeConvergenceFirstRefresh = 25 * time.Millisecond
	routeConvergenceMaxRefresh   = 250 * time.Millisecond
)

// awaitRouteConvergence is the native reader's use of the barrier. A read
// whose context carries no deadline of its own is bounded by the executor's
// configured attempt budget, the same bound leader discovery uses while it
// waits for an election.
func (reader *ReplicatedDataReader) awaitRouteConvergence(ctx context.Context, err error) (bool, error) {
	if _, bounded := ctx.Deadline(); !bounded && reader.executor != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx,
			time.Duration(reader.executor.maxAttempts)*reader.executor.attemptTimeout)
		defer cancel()
	}
	return awaitReplicatedRouteConvergence(ctx, reader.catalog, reader.refresh, err)
}
