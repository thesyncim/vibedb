package gateway

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/shardservice"
)

// steppedRouteRefusal is the planning refusal a replica that applied the
// ownership step returns to a gateway still on before.
func steppedRouteRefusal(t *testing.T) (before, stepped *Snapshot, refusal error) {
	t.Helper()
	before, _, stepped = routeStepCatalogs(t)
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	route, _ := before.ResolveReplicatedRoute("data", "all", replicas[:0])
	steppedRoute, _ := stepped.ResolveReplicatedRoute("data", "all", make([]ReplicatedEndpoint, 0, ServingReplicaCount))
	return before, stepped, replicatedStaleRoute(route, steppedRoute.Command)
}

// A lone waiter: nothing but its own refreshes feeds the holder (in
// production the control-directory loop may tick only once a second or
// less often). The authority publishes after a few reads, and the waiter
// returns at the read that finds it, long before its deadline.
func TestRouteConvergenceWaiterKeepsAskingTheAuthority(t *testing.T) {
	before, stepped, refusal := steppedRouteRefusal(t)
	holder := NewCatalogHolder(before)
	var reads atomic.Int32
	refresh := func(context.Context, uint64) (*Snapshot, error) {
		if reads.Add(1) < 4 {
			return nil, ErrStaleGeneration // the authority has not published yet
		}
		return stepped, nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	started := time.Now()
	handled, err := awaitReplicatedRouteConvergence(ctx, holder, refresh, refusal)
	if !handled || err != nil {
		t.Fatalf("waiter: handled=%t err=%v", handled, err)
	}
	if reads.Load() != 4 || holder.Current().Generation() != stepped.Generation() {
		t.Fatalf("authority reads=%d, holder at generation %d", reads.Load(), holder.Current().Generation())
	}
	// Three refreshes found nothing: 25+50+100 ms of backoff, well inside
	// the deadline the waiter would otherwise have slept to.
	if elapsed := time.Since(started); elapsed > 10*time.Second {
		t.Fatalf("waiter returned after %v", elapsed)
	}
}

// discardRoundTripper fails every request; the convergence wait sends none.
type discardRoundTripper struct{ trips atomic.Int32 }

func (rt *discardRoundTripper) DoReplicated(context.Context, ReplicatedEndpoint, *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	rt.trips.Add(1)
	return nil, ErrReplicatedLeader
}

// The native reader's use of the barrier waits passively for the covering
// publication and then reports it handled, sending nothing to a data group.
func TestNativeReadRouteConvergenceWaitsForThePublication(t *testing.T) {
	before, stepped, refusal := steppedRouteRefusal(t)
	transport := new(discardRoundTripper)
	executor, err := NewReplicatedExecutor(transport, 2, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	holder := NewCatalogHolder(before)
	asked := make(chan struct{}, 1)
	reader := &ReplicatedDataReader{catalog: holder, executor: executor,
		refresh: func(context.Context, uint64) (*Snapshot, error) {
			select {
			case asked <- struct{}{}:
			default:
			}
			return nil, ErrStaleGeneration
		}}
	go func() {
		<-asked
		holder.PublishNewer(stepped)
	}()
	handled, err := reader.awaitRouteConvergence(t.Context(), refusal)
	if !handled || err != nil || holder.Current().Generation() != stepped.Generation() || transport.trips.Load() != 0 {
		t.Fatalf("native read wait: handled=%t err=%v trips=%d", handled, err, transport.trips.Load())
	}
}

// A native read whose context has no deadline is bounded by the executor's
// attempt budget (attempts times the attempt timeout) and fails with the
// retryable not-converged error.
func TestNativeReadRouteConvergenceWithoutDeadlineIsBoundedByTheAttemptBudget(t *testing.T) {
	before, _, refusal := steppedRouteRefusal(t)
	executor, err := NewReplicatedExecutor(new(discardRoundTripper), 2, 40*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	reader := &ReplicatedDataReader{catalog: NewCatalogHolder(before), executor: executor}
	started := time.Now()
	handled, err := reader.awaitRouteConvergence(context.Background(), refusal)
	if !handled || !errors.Is(err, ErrReplicatedRouteNotConverged) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline-less wait: handled=%t err=%v", handled, err)
	}
	if elapsed := time.Since(started); elapsed < 80*time.Millisecond || elapsed > 10*time.Second {
		t.Fatalf("deadline-less wait lasted %v, want the 80ms attempt budget", elapsed)
	}
}
