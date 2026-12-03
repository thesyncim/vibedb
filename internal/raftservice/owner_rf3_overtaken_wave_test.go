package raftservice_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
	"github.com/thesyncim/vibedb/shardservice"
)

// overtakenWaveRF3 is a cluster whose admitted requests have a wave
// overtaken by an ownership step: the step applies on the wave's group
// between the wave's staging and its apply, the way a split's seal or a
// replica move's ownership step does. The step moves the group's serving
// fences; nothing else about the group changes.
type overtakenWaveRF3 struct {
	*rf3RecoveryFixture
	generation uint64
	routes     map[int]gateway.ReplicatedRoute
}

func newOvertakenWaveRF3(t *testing.T, ctx context.Context) *overtakenWaveRF3 {
	t.Helper()
	fixture := &rf3RecoveryFixture{intentConflictRF3: newIntentConflictRF3(t, ctx)}
	catalog := multiGroupRF3DurableCatalog(t, fixture.cluster)
	fixture.snapshot, fixture.ackKey = catalog.Snapshot, catalog.AckKey
	return &overtakenWaveRF3{rf3RecoveryFixture: fixture, generation: 31,
		routes: make(map[int]gateway.ReplicatedRoute)}
}

// step applies one ownership step on group and waits until every member
// applied it. owned, when not nil, is the range the group keeps.
func (fixture *overtakenWaveRF3) step(t testing.TB, ctx context.Context, group int, owned *distribution.KeyRange) {
	t.Helper()
	cluster := fixture.cluster
	key := cluster.groups[group].key
	leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, key)
	serving := mustRF3State(t, ctx, cluster.owners[leader], key)
	target := uint64(leader+1)%multiGroupRF3Voters + 1
	observed, err := cluster.owners[leader].ObserveReplica(ctx, key, target)
	if err != nil {
		t.Fatal(err)
	}
	from := observed.State.Binding
	to := from.OwnedRange
	if owned != nil {
		to = *owned
	}
	transition, err := replicatedstate.AppendOwnershipTransition(nil, replicatedstate.OwnershipTransition{
		From: from, ExpectedReplicaSetVersion: observed.State.ReplicaSetVersion,
		SourceMember: serving.Status.MemberID, TargetMember: target,
		ToOwnershipEpoch: from.OwnershipEpoch + 1, ToRoutingVersion: from.RoutingVersion + 1,
		ToRouteGeneration: from.RouteGeneration + 1, ToOwnedRange: to,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = cluster.owners[leader].ProposeOwnershipTransition(ctx, serving.Fence(), transition); err != nil {
		t.Fatalf("ownership step on group %d: %v", group, err)
	}
	for member := range cluster.owners {
		for {
			observation, err := cluster.owners[member].ObserveReplica(ctx, key, target)
			if err == nil && observation.State.Binding.OwnershipEpoch == from.OwnershipEpoch+1 {
				break
			}
			if ctx.Err() != nil {
				t.Fatalf("member %d never applied the ownership step: %v", member, err)
			}
			time.Sleep(time.Millisecond)
		}
	}
	// The member that proposed the step keeps user data latched for the rest
	// of its term, as a split's source or a move's retiring leader does until
	// leadership moves; the step's target takes over.
	for attempt := 0; ; attempt++ {
		next := waitRF3Leader(t, ctx, cluster.owners[:], nil, key)
		if mustRF3State(t, ctx, cluster.owners[next], key).Status.Term > serving.Status.Term {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("leadership never moved to a new term")
		}
		if attempt%100 == 0 {
			fence := mustRF3State(t, ctx, cluster.owners[leader], key).Fence()
			if err = cluster.owners[leader].TransferSplitSourceLeadership(ctx, fence, target); err != nil {
				t.Logf("leadership transfer after the ownership step: %v", err)
			}
		}
		time.Sleep(time.Millisecond)
	}
	route := cluster.route(group)
	route.Command.OwnershipEpoch = from.OwnershipEpoch + 1
	route.Command.RoutingVersion = from.RoutingVersion + 1
	route.Command.RouteGeneration = from.RouteGeneration + 1
	if previous, ok := fixture.routes[group]; ok {
		route.Command.OwnershipEpoch = previous.Command.OwnershipEpoch + 1
		route.Command.RoutingVersion = previous.Command.RoutingVersion + 1
		route.Command.RouteGeneration = previous.Command.RouteGeneration + 1
	}
	fixture.routes[group] = route
	fixture.generation++
}

// publish installs, on every given gateway, the catalog that names the
// routes the steps so far produced.
func (fixture *overtakenWaveRF3) publish(t testing.TB, gateways ...multiGroupRF3DurableGateway) *gateway.Snapshot {
	t.Helper()
	cluster := fixture.cluster
	groups := make([]rf3testfixture.DurableCatalogGroup, 0, multiGroupRF3MaxGroups)
	for group := 0; group < multiGroupRF3Groups; group++ {
		route, ok := fixture.routes[group]
		if !ok {
			route = cluster.route(group)
		}
		groups = append(groups, rf3testfixture.DurableCatalogGroup{
			Route: route, Table: "orders_" + string(rune('a'+group)),
			PrimaryKey: "/id", Relation: 1,
			MaxKeyBytes:      replication.MaxMutationKeyBytes,
			MaxDocumentBytes: replication.MaxMutationValueBytes,
		})
	}
	ledgerRoute := cluster.route(multiGroupRF3LedgerGroup)
	groups = append(groups, rf3testfixture.DurableCatalogGroup{
		Route: ledgerRoute, Table: "request_ledger_home", PrimaryKey: "/home",
		LedgerRanges: []gateway.DurableRequestLedgerRangeDescriptor{{Identity: ledgerRoute.RangeIdentity}},
	})
	catalog, err := rf3testfixture.NewDurableCatalog(rf3testfixture.DurableCatalogOptions{
		Generation: fixture.generation, Groups: groups, AckKey: fixture.ackKey,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, through := range gateways {
		if !through.catalog.Publish(catalog.Snapshot) {
			t.Fatal("catalog publication was not newer")
		}
	}
	fixture.snapshot = catalog.Snapshot
	return catalog.Snapshot
}

func (fixture *overtakenWaveRF3) seed(t testing.TB, ctx context.Context, rows map[int]string) {
	t.Helper()
	key := fixture.freshKey(t, ctx)
	queries := make([]gateway.Query, 0, len(rows))
	for group := 0; group < multiGroupRF3Groups; group++ {
		row, ok := rows[group]
		if !ok {
			continue
		}
		queries = append(queries, gateway.Query{
			SQL: `INSERT INTO orders_` + string(rune('a'+group)) + ` VALUES (?)`, Class: gateway.ClassInteractive,
			Params: []shardservice.Param{shardservice.DocumentParam(fmt.Sprintf(`{"id":%q,"group":%d}`, row, group))},
		})
	}
	if _, err := fixture.newGateway(t).sql.Execute(fixture.callerContext(t, ctx, key), key, fixture.tenant, queries); err != nil {
		t.Fatalf("seed rows: %v", err)
	}
}

func overtakenWaveUpdate(group int, id, value string) gateway.Query {
	return gateway.Query{SQL: `UPDATE orders_` + string(rune('a'+group)) + ` SET v = ? WHERE id = ?`,
		Class:  gateway.ClassInteractive,
		Params: []shardservice.Param{shardservice.StringParam(value), shardservice.StringParam(id)}}
}

func (fixture *overtakenWaveRF3) requestOpen(t testing.TB, ctx context.Context, key requestledger.RequestKey) bool {
	return slices.ContainsFunc(fixture.openRequests(t, ctx),
		func(request requestledger.OpenRequest) bool { return request.Key == key })
}

var overtakenBegin = []distributedtxn.ReplicatedOperation{
	distributedtxn.ReplicatedBeginPrepareCoordinator, distributedtxn.ReplicatedBeginPrepareManifestCoordinator,
}

// TestRF3AppliedWaveWithLostReplyIsAnsweredAfterOwnershipStep: the release
// of a two-group write's non-coordinator participant applies and its reply
// is lost. The participant's control is then released, so an ownership step
// can apply on its group, and every later delivery of the sealed release is
// refused as a stale fence. The retry sends the release under the group's
// new fences; the group answers it with the result it retained, the write
// does not apply twice, and the client sees the commit.
func TestRF3AppliedWaveWithLostReplyIsAnsweredAfterOwnershipStep(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	fixture := newOvertakenWaveRF3(t, ctx)
	fixture.seed(t, ctx, map[int]string{0: "pair-a", 1: "pair-b"})

	through := fixture.newGateway(t)
	coordinator := -1
	stepped := make(chan int, 1)
	var once sync.Once
	through.client.mu.Lock()
	through.client.beforeTransaction = func(group int, operation distributedtxn.ReplicatedOperation) {
		if slices.Contains(overtakenBegin, operation) {
			coordinator = group
		}
	}
	through.client.afterTransaction = func(group int, operation distributedtxn.ReplicatedOperation) bool {
		if operation != distributedtxn.ReplicatedApplyReleaseTarget || group == coordinator {
			return false
		}
		lost := false
		once.Do(func() {
			fixture.step(t, ctx, group, nil)
			stepped <- group
			lost = true
		})
		return lost
	}
	through.client.mu.Unlock()
	key := fixture.freshKey(t, ctx)
	query := []gateway.Query{overtakenWaveUpdate(0, "pair-a", "a"), overtakenWaveUpdate(1, "pair-b", "a")}
	_, err := through.sql.Execute(fixture.callerContext(t, ctx, key), key, fixture.tenant, query)
	var group int
	select {
	case group = <-stepped:
	default:
		t.Fatalf("no participant release was lost; the write returned %v", err)
	}
	if err == nil {
		t.Fatal("the write finished although the release reply was lost and its group stepped")
	}
	through.client.mu.Lock()
	through.client.afterTransaction = nil
	through.client.mu.Unlock()
	fixture.publish(t, through)
	result, err := through.sql.Execute(fixture.callerContext(t, ctx, key), key, fixture.tenant, query)
	if err != nil {
		t.Fatalf("retry after the participant on group %d stepped: %v", group, err)
	}
	if result.Result == nil || result.Result.RowsAffected != 2 {
		t.Fatalf("retry result %+v", result.Result)
	}
	for group, row := range []string{"pair-a", "pair-b"} {
		if value, err := fixture.pointValue(t, ctx, group, row); err != nil || !strings.Contains(value, `"v":"a"`) {
			t.Fatalf("row %s after retry = %s, %v", row, value, err)
		}
	}
	if fixture.requestOpen(t, ctx, key) {
		t.Fatal("the committed request is still open")
	}
}

// TestRF3RacingDriversSettleAnOvertakenWaveOnce: after a two-group write's
// participant prepare is overtaken by an ownership step on its group, two
// gateways replay the request at once under the new catalog. Both propose
// the same wave under the new fences; the group applies it once and both
// return the one committed outcome.
func TestRF3RacingDriversSettleAnOvertakenWaveOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	fixture := newOvertakenWaveRF3(t, ctx)
	fixture.seed(t, ctx, map[int]string{0: "race-a", 1: "race-b"})

	through := fixture.newGateway(t)
	coordinator := -1
	fired := make(chan int, 1)
	var once sync.Once
	through.client.mu.Lock()
	through.client.beforeTransaction = func(group int, operation distributedtxn.ReplicatedOperation) {
		if slices.Contains(overtakenBegin, operation) {
			coordinator = group
			return
		}
		if operation != distributedtxn.ReplicatedStagePrepareTarget || group == coordinator {
			return
		}
		once.Do(func() {
			fixture.step(t, ctx, group, nil)
			fired <- group
		})
	}
	through.client.mu.Unlock()
	key := fixture.freshKey(t, ctx)
	query := []gateway.Query{overtakenWaveUpdate(0, "race-a", "a"), overtakenWaveUpdate(1, "race-b", "a")}
	_, err := through.sql.Execute(fixture.callerContext(t, ctx, key), key, fixture.tenant, query)
	select {
	case <-fired:
	default:
		t.Fatalf("no participant prepare was overtaken; the write returned %v", err)
	}
	if err == nil {
		t.Fatal("a prepare sent under replaced fences applied")
	}
	left, right := fixture.newGateway(t), fixture.newGateway(t)
	fixture.publish(t, left, right)
	results := make([]gateway.DurableSQLRequestResult, 2)
	errs := make([]error, 2)
	var wait sync.WaitGroup
	for index, driver := range []multiGroupRF3DurableGateway{left, right} {
		wait.Add(1)
		go func() {
			defer wait.Done()
			results[index], errs[index] = driver.sql.Execute(fixture.callerContext(t, ctx, key), key, fixture.tenant, query)
		}()
	}
	wait.Wait()
	for index, err := range errs {
		if err != nil {
			t.Fatalf("driver %d: %v", index, err)
		}
		if results[index].Result == nil || results[index].Result.RowsAffected != 2 {
			t.Fatalf("driver %d result %+v", index, results[index].Result)
		}
	}
	if fixture.requestOpen(t, ctx, key) {
		t.Fatal("the raced request is still open")
	}
	for group, row := range []string{"race-a", "race-b"} {
		if value, err := fixture.pointValue(t, ctx, group, row); err != nil || !strings.Contains(value, `"v":"a"`) {
			t.Fatalf("row %s after the race = %s, %v", row, value, err)
		}
	}
}

// TestRF3OvertakenFirstWaveCompletesOnRetry: a write's coordinator begin,
// fused with the coordinator's own prepare, is overtaken by an ownership
// step on its group. The retry under the new catalog proposes the sealed
// begin under the group's new fences; the write applies once, its rows read
// back and the request is closed. A single-group begin carries only its own
// manifest route reference; a two-group begin carries the participant's too.
func TestRF3OvertakenFirstWaveCompletesOnRetry(t *testing.T) {
	for _, groups := range [][]int{{0}, {0, 1}} {
		t.Run(fmt.Sprintf("%d-group", len(groups)), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			fixture := newOvertakenWaveRF3(t, ctx)
			rows := make(map[int]string, len(groups))
			query := make([]gateway.Query, 0, len(groups))
			for _, group := range groups {
				rows[group] = fmt.Sprintf("solo-%d", group)
				query = append(query, overtakenWaveUpdate(group, rows[group], "a"))
			}
			fixture.seed(t, ctx, rows)

			through := fixture.newGateway(t)
			fired := make(chan struct{})
			var once sync.Once
			through.client.mu.Lock()
			through.client.beforeTransaction = func(group int, operation distributedtxn.ReplicatedOperation) {
				if !slices.Contains(overtakenBegin, operation) {
					return
				}
				once.Do(func() {
					fixture.step(t, ctx, group, nil)
					close(fired)
				})
			}
			through.client.mu.Unlock()
			key := fixture.freshKey(t, ctx)
			_, err := through.sql.Execute(fixture.callerContext(t, ctx, key), key, fixture.tenant, query)
			select {
			case <-fired:
			default:
				t.Fatalf("the begin was not overtaken; the write returned %v", err)
			}
			if err == nil {
				t.Fatal("a begin sent under replaced fences applied")
			}
			through.client.mu.Lock()
			through.client.beforeTransaction = nil
			through.client.mu.Unlock()
			fixture.publish(t, through)
			result, err := through.sql.Execute(fixture.callerContext(t, ctx, key), key, fixture.tenant, query)
			if err != nil {
				t.Fatalf("retry after the coordinator group stepped: %v", err)
			}
			if result.Result == nil || result.Result.RowsAffected != int64(len(groups)) {
				t.Fatalf("retry result %+v", result.Result)
			}
			for _, group := range groups {
				if value, err := fixture.pointValue(t, ctx, group, rows[group]); err != nil || !strings.Contains(value, `"v":"a"`) {
					t.Fatalf("row %s after retry = %s, %v", rows[group], value, err)
				}
			}
			if fixture.requestOpen(t, ctx, key) {
				t.Fatal("the committed request is still open")
			}
		})
	}
}

// TestRF3RecoverySettlesAnAbandonedOvertakenRequest: a write's first wave on
// a group is overtaken by an ownership step and its client gives up; nobody
// executes it again. The production recovery driver, under the catalog that
// names the step, settles the request within the recovery bound of the pin
// lease its gateway held: the request closes and its rows agree. Each case
// overtakes a different first wave: a single-group write's fused
// coordinator begin, and a two-group write's participant stage-prepare.
func TestRF3RecoverySettlesAnAbandonedOvertakenRequest(t *testing.T) {
	for _, shape := range []struct {
		name      string
		groups    []int
		overtaken func(coordinator, group int, operation distributedtxn.ReplicatedOperation) bool
	}{
		{name: "single-group-begin", groups: []int{0},
			overtaken: func(_, group int, operation distributedtxn.ReplicatedOperation) bool {
				return group == 0 && slices.Contains(overtakenBegin, operation)
			}},
		{name: "two-group-participant-prepare", groups: []int{0, 1},
			overtaken: func(coordinator, group int, operation distributedtxn.ReplicatedOperation) bool {
				return operation == distributedtxn.ReplicatedStagePrepareTarget && group != coordinator
			}},
	} {
		t.Run(shape.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			fixture := newOvertakenWaveRF3(t, ctx)
			fixture.recovery = startRF3RecoveryDriver(t, ctx, fixture.cluster, fixture.snapshot, fixture.ackKey)
			rows := make(map[int]string, len(shape.groups))
			query := make([]gateway.Query, 0, len(shape.groups))
			for _, group := range shape.groups {
				rows[group] = fmt.Sprintf("abandoned-%d", group)
				query = append(query, overtakenWaveUpdate(group, rows[group], "a"))
			}
			fixture.seed(t, ctx, rows)

			lost := fixture.newGateway(t)
			coordinator := -1
			fired := make(chan struct{})
			var once sync.Once
			lost.client.mu.Lock()
			lost.client.beforeTransaction = func(group int, operation distributedtxn.ReplicatedOperation) {
				if slices.Contains(overtakenBegin, operation) && coordinator < 0 {
					coordinator = group
				}
				if !shape.overtaken(coordinator, group, operation) {
					return
				}
				once.Do(func() {
					fixture.step(t, ctx, group, nil)
					close(fired)
				})
			}
			lost.client.mu.Unlock()
			key := fixture.freshKey(t, ctx)
			_, err := lost.sql.Execute(fixture.callerContext(t, ctx, key), key, fixture.tenant, query)
			gaveUp := time.Now()
			select {
			case <-fired:
			default:
				t.Fatalf("no first wave was overtaken; the write returned %v", err)
			}
			if err == nil {
				t.Fatal("a wave sent under replaced fences applied")
			}
			// The client never retries. The driver learns the step's catalog
			// the way every gateway does.
			fixture.publish(t, fixture.recovery.gateway)
			record, found := fixture.pinRecord(t, ctx, key)
			if !found || record.Status != executionpin.StatusActive {
				t.Fatalf("abandoned request's pin found=%t record %+v, want it active", found, record)
			}
			renewed := record.LeaseRevision >= 2 && record.LeaseExpiry > record.AcquireLeaseExpiry
			bound := rf3RecoveryBound(renewed)
			deadline := gaveUp.Add(2 * bound)
			for fixture.requestOpen(t, ctx, key) {
				if time.Now().After(deadline) {
					t.Fatalf("the abandoned request is still open %v after its client gave up (bound %v); recovery %+v; last attempt: %s",
						time.Since(gaveUp), bound, fixture.recovery.Snapshot(), fixture.recovery.lastAttempt(key))
				}
				time.Sleep(50 * time.Millisecond)
			}
			settled := time.Since(gaveUp)
			committed := 0
			for _, group := range shape.groups {
				value, err := fixture.pointValue(t, ctx, group, rows[group])
				if err != nil {
					t.Fatalf("read %s: %v", rows[group], err)
				}
				if strings.Contains(value, `"v":"a"`) {
					committed++
				}
			}
			if committed != 0 && committed != len(shape.groups) {
				t.Fatalf("settled rows disagree: %d of %d committed", committed, len(shape.groups))
			}
			t.Logf("settled in %v (bound %v), committed=%t", settled, bound, committed != 0)
		})
	}
}

// TestRF3OvertakenWaveWhoseKeysMovedAborts: the ownership step that
// overtakes a write's first wave on a group also moves the wave's keys out
// of the group's owned range, the way a split's cutover hands them to its
// child. The retry's re-fenced wave cannot apply there and never did: the
// request reaches the aborted terminal, the client sees a retryable
// serialization failure, the rows keep their old values and the request is
// closed.
func TestRF3OvertakenWaveWhoseKeysMovedAborts(t *testing.T) {
	for _, shape := range []struct {
		name      string
		groups    []int
		overtaken func(coordinator, group int, operation distributedtxn.ReplicatedOperation) bool
	}{
		{name: "single-group-begin", groups: []int{0},
			overtaken: func(_, group int, operation distributedtxn.ReplicatedOperation) bool {
				return group == 0 && slices.Contains(overtakenBegin, operation)
			}},
		{name: "two-group-participant-prepare", groups: []int{0, 1},
			overtaken: func(coordinator, group int, operation distributedtxn.ReplicatedOperation) bool {
				return operation == distributedtxn.ReplicatedStagePrepareTarget && group != coordinator
			}},
	} {
		t.Run(shape.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			fixture := newOvertakenWaveRF3(t, ctx)
			rows := make(map[int]string, len(shape.groups))
			query := make([]gateway.Query, 0, len(shape.groups))
			for _, group := range shape.groups {
				rows[group] = fmt.Sprintf("moved-%d", group)
				query = append(query, overtakenWaveUpdate(group, rows[group], "a"))
			}
			fixture.seed(t, ctx, rows)

			through := fixture.newGateway(t)
			coordinator := -1
			stepped := make(chan int, 1)
			var once sync.Once
			through.client.mu.Lock()
			through.client.beforeTransaction = func(group int, operation distributedtxn.ReplicatedOperation) {
				if slices.Contains(overtakenBegin, operation) && coordinator < 0 {
					coordinator = group
				}
				if !shape.overtaken(coordinator, group, operation) {
					return
				}
				once.Do(func() {
					fixture.step(t, ctx, group, fixture.emptyOwnedRange(t, ctx, group))
					stepped <- group
				})
			}
			through.client.mu.Unlock()
			key := fixture.freshKey(t, ctx)
			_, err := through.sql.Execute(fixture.callerContext(t, ctx, key), key, fixture.tenant, query)
			select {
			case moved := <-stepped:
				stepped <- moved
			default:
				t.Fatalf("no first wave was overtaken; the write returned %v", err)
			}
			if err == nil {
				t.Fatal("a wave sent under replaced fences applied")
			}
			through.client.mu.Lock()
			through.client.beforeTransaction = nil
			through.client.mu.Unlock()
			fixture.publish(t, through)
			_, err = through.sql.Execute(fixture.callerContext(t, ctx, key), key, fixture.tenant, query)
			if !errors.Is(err, gateway.ErrDurableSQLAborted) {
				t.Fatalf("retry after the keys moved = %v, want the request aborted", err)
			}
			if fixture.requestOpen(t, ctx, key) {
				t.Fatal("the aborted request is still open")
			}
			moved := <-stepped
			for _, group := range shape.groups {
				if group == moved {
					continue
				}
				if value, err := fixture.pointValue(t, ctx, group, rows[group]); err != nil || strings.Contains(value, `"v":"a"`) {
					t.Fatalf("row %s after the abort = %s, %v", rows[group], value, err)
				}
			}
		})
	}
}

// emptyOwnedRange returns a one-point range at the start of group's owned
// range: an ownership step to it moves every row the tests write out of the
// group.
func (fixture *overtakenWaveRF3) emptyOwnedRange(t testing.TB, ctx context.Context, group int) *distribution.KeyRange {
	t.Helper()
	cluster := fixture.cluster
	key := cluster.groups[group].key
	leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, key)
	observed, err := cluster.owners[leader].ObserveReplica(ctx, key, uint64(leader+1))
	if err != nil {
		t.Fatal(err)
	}
	owned := observed.State.Binding.OwnedRange
	end := owned.Start
	for index := len(end) - 1; index >= 0; index-- {
		end[index]++
		if end[index] != 0 {
			break
		}
	}
	return &distribution.KeyRange{Start: owned.Start, End: distribution.KeyspaceEnd{Point: end}}
}
