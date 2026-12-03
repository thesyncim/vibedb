package raftservice_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// These tests run a schema-style drain against a two-group durable SQL write
// on real RF3 owners. A transaction wave takes no route-gate pin: the
// participant machine is the only gate, so a drain waits for transactions
// already prepared and refuses new ones, and no wave of a prepared
// transaction ever waits behind a drain.

// routeGate reads one group's route gate at its leader.
func (fixture intentConflictRF3) routeGate(t testing.TB, ctx context.Context, group int) routegate.Status {
	t.Helper()
	cluster := fixture.cluster
	leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[group].key)
	state := mustRF3State(t, ctx, cluster.owners[leader], cluster.groups[group].key)
	result, lease, err := cluster.owners[leader].ReadRouteGate(ctx, raftservice.RouteGateReadRequest{
		Fence: state.Fence(), Capability: serviceauthz.CapabilityDataWrite,
		MinimumApplied: state.Status.Applied,
	})
	if lease != nil {
		lease.Release()
	}
	if err != nil {
		t.Fatalf("group %d route gate read: %v", group, err)
	}
	return result.Status
}

// beginDrain opens a topology session on group and proposes its exclusive
// drain, as a schema rollout does for every group of the table.
func (fixture intentConflictRF3) beginDrain(t testing.TB, ctx context.Context, group int, tag byte) {
	t.Helper()
	fixture.beginDrainAt(t, ctx, group, tag)
}

// beginDrainAt is beginDrain returning the index of the drain's entry and
// the topology session epoch that began it.
func (fixture intentConflictRF3) beginDrainAt(t testing.TB, ctx context.Context, group int, tag byte) (uint64, uint64) {
	t.Helper()
	cluster := fixture.cluster
	status := fixture.routeGate(t, ctx, group)
	leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[group].key)
	base := cluster.groups[group].bases[leader]
	client := replication.ID128{0xd7, tag}
	open := rf3SessionOpenCommand(base)
	open.AuthorityClass, open.ClientID = replication.CommandAuthorityTopology, client
	opened, err := cluster.submit(ctx, group, leader, appendRF3Command(t, open), multiGroupRF3NoFault)
	if err != nil {
		t.Fatalf("group %d drain session open: %v", group, err)
	}
	openCompletion, err := replication.OpenCompletion(opened.Completion)
	if err != nil || openCompletion.ClientEpoch == 0 {
		t.Fatalf("group %d drain session open completion=%+v err=%v", group, openCompletion, err)
	}
	gate, err := routegate.AppendCommand(nil, routegate.Command{
		Operation: routegate.OperationBeginExclusive, Epoch: status.Epoch,
		Identity: routegate.Identity(sha256.Sum256([]byte{'d', 'r', 'a', 'i', 'n', tag})),
		Binding:  routegate.Binding(sha256.Sum256([]byte{'c', 'a', 't', 'a', 'l', 'o', 'g', tag})),
	})
	if err != nil {
		t.Fatal(err)
	}
	drain := rf3Command(base, replication.CommandRouteGate, openCompletion.ClientEpoch, 2, nil)
	drain.AuthorityClass, drain.ClientID, drain.RouteGate = replication.CommandAuthorityTopology, client, gate
	drain.Fingerprint = sha256.Sum256(append([]byte("route-gate/"), gate...))
	result, err := cluster.submit(ctx, group, leader, appendRF3Command(t, drain), multiGroupRF3NoFault)
	if err != nil {
		t.Fatalf("group %d begin drain: %v", group, err)
	}
	completion, err := replication.OpenCompletion(result.Completion)
	if err != nil || completion.ResultCode != replicatedstate.ResultRouteGate {
		t.Fatalf("group %d begin drain completion=%+v err=%v", group, completion, err)
	}
	return completion.AppliedSequence, openCompletion.ClientEpoch
}

func requireRF3DrainPendingBehindPrepared(t testing.TB, name string, group int, status routegate.Status) {
	t.Helper()
	if status.Drain.State != routegate.DrainPending || status.ActivePins != 0 || status.HeldTransactions == 0 {
		t.Fatalf("%s: group %d gate %+v, want a drain pending behind a prepared transaction and no pins",
			name, group, status)
	}
}

func requireRF3DrainActive(t testing.TB, name string, group int, status routegate.Status) {
	t.Helper()
	if status.Drain.State != routegate.DrainActive || status.ActivePins != 0 || status.HeldTransactions != 0 {
		t.Fatalf("%s: group %d gate %+v, want an active drain over no pins and no prepared transaction",
			name, group, status)
	}
}

// Deadlock 1, and drain starvation: the gateway is lost after the commit
// decision, so both data groups hold a prepared participant. A drain begun
// on each group stays pending. New two-group writes meanwhile vote no and
// abort without adding a held transaction, however many arrive. The resumed
// request's apply-release waves take no pin, so they complete while the
// drains are pending, and each drain activates on the entry that releases
// its group's participant.
func TestDurableSQLRF3DrainOverPreparedTransactionLetsItFinish(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	fixture := newIntentConflictRF3(t, ctx)
	key := fixture.requestKey(0xf5, 1)
	fixture.openLane(t, ctx, key)
	fixture.gateway.client.armLostAfterDecision()
	if _, err := fixture.insertBoth(t, ctx, key, "drain-held-a", "drain-held-b"); err == nil ||
		!fixture.gateway.client.callerDisconnected() {
		t.Fatalf("did not lose the gateway after its decision: %v", err)
	}
	for group := 0; group < multiGroupRF3Groups; group++ {
		fixture.beginDrain(t, ctx, group, byte(group))
		requireRF3DrainPendingBehindPrepared(t, "after the drain began", group,
			fixture.routeGate(t, ctx, group))
	}
	fixture.gateway.client.reconnectCaller()
	held := [multiGroupRF3Groups]uint64{}
	for group := range held {
		held[group] = fixture.routeGate(t, ctx, group).HeldTransactions
	}
	for attempt := byte(0); attempt < 3; attempt++ {
		late := fixture.requestKey(0xf6+attempt, 1)
		fixture.openLane(t, ctx, late)
		suffix := string(rune('a' + attempt))
		if result, err := fixture.insertBoth(t, ctx, late, "late-a-"+suffix, "late-b-"+suffix); !errors.Is(err, gateway.ErrDurableSQLAborted) {
			t.Fatalf("write %d during the drains result=%+v err=%v, want the aborted terminal", attempt, result, err)
		}
		for group := range held {
			status := fixture.routeGate(t, ctx, group)
			requireRF3DrainPendingBehindPrepared(t, "while new writes arrive", group, status)
			if status.HeldTransactions != held[group] {
				t.Fatalf("group %d held transactions %d -> %d during the drain", group, held[group], status.HeldTransactions)
			}
		}
	}
	resumed, err := fixture.insertBoth(t, ctx, key, "drain-held-a", "drain-held-b")
	if err != nil || resumed.Result == nil || resumed.Result.RowsAffected != multiGroupRF3Groups {
		fixture.gateway.client.logRecentSettlements(t)
		t.Fatalf("resumed request=%+v err=%v", resumed, err)
	}
	for group := 0; group < multiGroupRF3Groups; group++ {
		requireRF3DrainActive(t, "after the resumed request finished", group, fixture.routeGate(t, ctx, group))
		if intent, found := fixture.pointIntent(t, ctx, group, []string{"drain-held-a", "drain-held-b"}[group]); intent || !found {
			t.Fatalf("group %d committed row intent=%v found=%v", group, intent, found)
		}
	}
	if open := fixture.openRequests(t, ctx); len(open) != 0 {
		t.Fatalf("open requests after the drains activated=%+v", open)
	}
}

// Deadlock 2: the write has prepared on group 0 and not yet on group 1 when
// a DDL begins its drains on both. Group 0's drain stays pending behind the
// prepared participant; group 1's is active at once. The write's prepare on
// group 1 takes no pin, reaches the participant, and votes no; the write
// aborts, its abort-release on group 0 releases that participant, and both
// drains are active.
func TestDurableSQLRF3DrainBetweenPreparesAbortsTheWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	fixture := newIntentConflictRF3(t, ctx)
	key := fixture.requestKey(0xf9, 1)
	fixture.openLane(t, ctx, key)
	reached, proceed := make(chan struct{}), make(chan struct{})
	var once sync.Once
	client := fixture.gateway.client
	client.mu.Lock()
	client.beforeTransaction = func(group int, operation distributedtxn.ReplicatedOperation) {
		if group != 1 || operation != distributedtxn.ReplicatedStagePrepareTarget {
			return
		}
		once.Do(func() {
			close(reached)
			<-proceed
		})
	}
	client.mu.Unlock()
	type outcome struct {
		result gateway.DurableSQLRequestResult
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		result, err := fixture.insertBoth(t, ctx, key, "between-a", "between-b")
		done <- outcome{result, err}
	}()
	select {
	case <-reached:
	case finished := <-done:
		t.Fatalf("write finished before its prepare on group 1: %+v %v", finished.result, finished.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for group := 0; group < multiGroupRF3Groups; group++ {
		fixture.beginDrain(t, ctx, group, byte(0x10+group))
	}
	requireRF3DrainPendingBehindPrepared(t, "the prepared group", 0, fixture.routeGate(t, ctx, 0))
	requireRF3DrainActive(t, "the unprepared group", 1, fixture.routeGate(t, ctx, 1))
	close(proceed)
	var finished outcome
	select {
	case finished = <-done:
	case <-ctx.Done():
		t.Fatalf("the write never finished across the drains: %v", ctx.Err())
	}
	if !errors.Is(finished.err, gateway.ErrDurableSQLAborted) || finished.result.TerminalRevision == 0 {
		t.Fatalf("write across the drains result=%+v err=%v, want the aborted terminal", finished.result, finished.err)
	}
	for group := 0; group < multiGroupRF3Groups; group++ {
		requireRF3DrainActive(t, "after the write aborted", group, fixture.routeGate(t, ctx, group))
		if intent, found := fixture.pointIntent(t, ctx, group, []string{"between-a", "between-b"}[group]); intent || found {
			t.Fatalf("group %d aborted write left intent=%v row=%v", group, intent, found)
		}
	}
	if open := fixture.openRequests(t, ctx); len(open) != 0 {
		t.Fatalf("open requests after the abort=%+v", open)
	}
}
