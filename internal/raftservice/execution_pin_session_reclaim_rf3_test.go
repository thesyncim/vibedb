package raftservice_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// pinSessionReclaimRF3 runs repeated abandoned two-group writes on one RF3
// cluster with the production recovery driver settling each of them.
type pinSessionReclaimRF3 struct {
	intentConflictRF3
	snapshot *gateway.Snapshot
	ackKey   gateway.DurableRequestAckDerivationKey
	next     atomic.Uint32
	node     atomic.Uint32
	replays  *pinSessionReclaimReplays
}

// pinSessionReclaimReplays passes the recovery driver's calls through and
// keeps each request's latest replay error for a failure report.
type pinSessionReclaimReplays struct {
	gateway.DurableRequestRecoveryRequests
	mu   sync.Mutex
	last map[requestledger.RequestKey]error
}

func (replays *pinSessionReclaimReplays) Replay(
	ctx context.Context, key gateway.DurableRequestLedgerKey,
) (gateway.DurableRequestOutcome, bool, error) {
	outcome, found, err := replays.DurableRequestRecoveryRequests.Replay(ctx, key)
	replays.mu.Lock()
	replays.last[key.RequestKey] = err
	replays.mu.Unlock()
	return outcome, found, err
}

func (replays *pinSessionReclaimReplays) lastError(key requestledger.RequestKey) error {
	replays.mu.Lock()
	defer replays.mu.Unlock()
	return replays.last[key]
}

func newPinSessionReclaimRF3(t *testing.T, ctx context.Context) *pinSessionReclaimRF3 {
	t.Helper()
	fixture := &pinSessionReclaimRF3{intentConflictRF3: newIntentConflictRF3(t, ctx)}
	catalog := multiGroupRF3DurableCatalog(t, fixture.cluster)
	fixture.snapshot, fixture.ackKey = catalog.Snapshot, catalog.AckKey
	fixture.startRecoveryDriver(t, ctx)
	return fixture
}

// startRecoveryDriver runs the production recovery driver through its own
// gateway under the internal authority, one pass a second, until the test
// ends, as gatewayruntime runs it.
func (fixture *pinSessionReclaimRF3) startRecoveryDriver(t *testing.T, ctx context.Context) {
	t.Helper()
	authority := serviceauthz.Authority{Node: [16]byte{0xa9}, Generation: 1}
	through := newMultiGroupRF3DurableGatewayWithAttempts(t, fixture.cluster, fixture.snapshot, fixture.ackKey, authority, 8)
	fixture.replays = &pinSessionReclaimReplays{
		DurableRequestRecoveryRequests: through.requests,
		last:                           make(map[requestledger.RequestKey]error),
	}
	recovery, err := gateway.NewDurableRequestRecovery(gateway.DurableRequestRecoveryOptions{
		Topology: through.topology, Requests: fixture.replays,
		Scanner: through.native, Pins: through.native, Logf: t.Logf,
	})
	if err != nil {
		t.Fatal(err)
	}
	authorized, err := serviceauthz.WithAuthority(ctx, authority)
	if err != nil {
		t.Fatal(err)
	}
	driverCtx, cancel := context.WithCancel(authorized)
	var done sync.WaitGroup
	done.Add(1)
	go func() {
		defer done.Done()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		last := ""
		for {
			select {
			case <-driverCtx.Done():
				return
			case <-ticker.C:
				err := recovery.Pass(driverCtx)
				if text := fmt.Sprint(err); err != nil && driverCtx.Err() == nil && text != last {
					t.Logf("recovery pass: %v", err)
					last = text
				} else if err == nil {
					last = ""
				}
			}
		}
	}()
	t.Cleanup(func() {
		cancel()
		done.Wait()
	})
}

func (fixture *pinSessionReclaimRF3) freshKey(t testing.TB, ctx context.Context) requestledger.RequestKey {
	t.Helper()
	lane := fixture.next.Add(1)
	key := requestledger.RequestKey{
		Scope:        requestledger.ScopeAuthenticated,
		TenantDigest: requestledger.Digest(sha256.Sum256(fixture.tenant)),
		Principal:    requestledger.PrincipalID{0xc7},
		Request:      requestledger.RequestID{0xd1, byte(lane >> 8), byte(lane)},
		IssuerEpoch:  11, IssuerSequence: 1,
		IssuerLane: requestledger.IssuerLane{0xd1, byte(lane >> 8), byte(lane)},
	}
	fixture.openLane(t, ctx, key)
	return key
}

func (fixture *pinSessionReclaimRF3) newGateway(t testing.TB) multiGroupRF3DurableGateway {
	t.Helper()
	node := fixture.node.Add(1)
	return newMultiGroupRF3DurableGatewayWithAttempts(t, fixture.cluster, fixture.snapshot, fixture.ackKey,
		serviceauthz.Authority{Node: [16]byte{0xe1, byte(node >> 8), byte(node)}, Generation: 1}, 8)
}

// ledgerSessions reads the ledger-home group's replicated session counters
// once every member has applied the same index, and requires the members to
// agree there.
func (fixture *pinSessionReclaimRF3) ledgerSessions(t testing.TB) replicatedstate.SessionCapacityState {
	t.Helper()
	group := fixture.cluster.groups[multiGroupRF3LedgerGroup]
	deadline := time.Now().Add(30 * time.Second)
	for {
		var states [multiGroupRF3Voters]replicatedstate.SessionCapacityState
		for member := range group.reads {
			capacity, err := group.reads[member].SessionCapacityState()
			if err != nil {
				t.Fatalf("member %d session capacity: %v", member, err)
			}
			states[member] = capacity
		}
		if states[0].Applied == states[1].Applied && states[1].Applied == states[2].Applied {
			if states[0] != states[1] || states[1] != states[2] {
				t.Fatalf("members disagree at one applied index: %+v", states)
			}
			return states[0]
		}
		if time.Now().After(deadline) {
			t.Fatalf("members never reached one applied index: %+v", states)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// pinSessionAbandoned is one abandoned write: its key and the gateway that
// was lost while it held the request's pin session.
type pinSessionAbandoned struct {
	key     requestledger.RequestKey
	queries []gateway.Query
	lost    multiGroupRF3DurableGateway
}

// abandonRenewedWrite seeds two rows, then loses a gateway at its commit
// decision after its pin renewer renewed the request's lease through a pin
// session, so the lost gateway leaves an active pin session behind.
func (fixture *pinSessionReclaimRF3) abandonRenewedWrite(t *testing.T, ctx context.Context) (pinSessionAbandoned, error) {
	round := fixture.next.Add(1)
	rowA, rowB := fmt.Sprintf("reclaim-%d-a", round), fmt.Sprintf("reclaim-%d-b", round)
	seedKey := fixture.freshKey(t, ctx)
	seed := fixture.newGateway(t)
	if _, err := seed.sql.Execute(fixture.callerContext(t, ctx, seedKey), seedKey, fixture.tenant, []gateway.Query{
		{SQL: `INSERT INTO orders_a VALUES (?)`, Class: gateway.ClassInteractive,
			Params: []shardservice.Param{shardservice.DocumentParam(`{"id":"` + rowA + `","group":0}`)}},
		{SQL: `INSERT INTO orders_b VALUES (?)`, Class: gateway.ClassInteractive,
			Params: []shardservice.Param{shardservice.DocumentParam(`{"id":"` + rowB + `","group":1}`)}},
	}); err != nil {
		return pinSessionAbandoned{}, fmt.Errorf("seed rows: %w", err)
	}
	update := func(table, id string) gateway.Query {
		return gateway.Query{SQL: `UPDATE ` + table + ` SET v = ? WHERE id = ?`, Class: gateway.ClassInteractive,
			Params: []shardservice.Param{shardservice.StringParam("x"), shardservice.StringParam(id)}}
	}
	key := fixture.freshKey(t, ctx)
	lost := fixture.newGateway(t)
	callerCtx, giveUp := context.WithCancel(fixture.callerContext(t, ctx, key))
	defer giveUp()
	lost.client.mu.Lock()
	lost.client.onLost = giveUp
	lost.client.mu.Unlock()
	lost.client.armLostAfterRenewal()
	queries := []gateway.Query{update("orders_a", rowA), update("orders_b", rowB)}
	if _, err := lost.sql.Execute(callerCtx, key, fixture.tenant, queries); err == nil {
		return pinSessionAbandoned{}, errors.New("abandoned write finished")
	}
	if !lost.client.callerDisconnected() {
		return pinSessionAbandoned{}, errors.New("the gateway was never lost")
	}
	if renewals := lost.client.countedPinOperations(); renewals[2] == 0 {
		return pinSessionAbandoned{}, fmt.Errorf("the lost gateway never renewed through a pin session: %v", renewals)
	}
	return pinSessionAbandoned{key: key, queries: queries, lost: lost}, nil
}

// waitSettled waits until the recovery driver has closed the request.
func (fixture *pinSessionReclaimRF3) waitSettled(t *testing.T, ctx context.Context, key requestledger.RequestKey) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for slices.ContainsFunc(fixture.openRequests(t, ctx),
		func(request requestledger.OpenRequest) bool { return request.Key == key }) {
		if time.Now().After(deadline) {
			t.Fatalf("request %x still open; last recovery replay: %v", key.Request, fixture.replays.lastError(key))
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// abandonRound abandons writes concurrent writes, each through its own lost
// gateway, and waits until the recovery driver has settled all of them.
func (fixture *pinSessionReclaimRF3) abandonRound(t *testing.T, ctx context.Context, writes int) []pinSessionAbandoned {
	t.Helper()
	abandoned := make([]pinSessionAbandoned, writes)
	failures := make([]error, writes)
	var group sync.WaitGroup
	for write := range writes {
		group.Add(1)
		go func() {
			defer group.Done()
			abandoned[write], failures[write] = fixture.abandonRenewedWrite(t, ctx)
		}()
	}
	group.Wait()
	if err := errors.Join(failures...); err != nil {
		t.Fatal(err)
	}
	for _, write := range abandoned {
		fixture.waitSettled(t, ctx, write.key)
		// The driver's settling replay ends with its own terminal session
		// cleanup; a cleanup that misread the reclaimed session would leave
		// the replay failed.
		deadline := time.Now().Add(time.Minute)
		for fixture.replays.lastError(write.key) != nil {
			if time.Now().After(deadline) {
				t.Fatalf("request %x settled but the driver's replay failed: %v",
					write.key.Request, fixture.replays.lastError(write.key))
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	return abandoned
}

// pinJournals counts a gateway's execution-pin session journal files.
func pinJournals(t testing.TB, directory string) int {
	t.Helper()
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	return len(entries)
}

// zombieReturns reconnects a lost gateway whose pin session the ledger group
// reclaimed and drives its abandoned request again: the gateway learns the
// request's settled outcome, its pin-session cleanup is refused as
// retry-retired and only removes its journal, and the group's sessions do
// not change.
func (fixture *pinSessionReclaimRF3) zombieReturns(t *testing.T, ctx context.Context, write pinSessionAbandoned) {
	t.Helper()
	if pinJournals(t, write.lost.pinSessions) == 0 {
		t.Fatal("the lost gateway left no pin-session journal to replay")
	}
	before := fixture.ledgerSessions(t)
	write.lost.client.reconnectCaller()
	result, err := write.lost.sql.Execute(fixture.callerContext(t, ctx, write.key), write.key, fixture.tenant, write.queries)
	if err != nil {
		t.Fatalf("returning gateway retry = %+v, %v", result, err)
	}
	if journals := pinJournals(t, write.lost.pinSessions); journals != 0 {
		t.Fatalf("returning gateway kept %d pin-session journal files", journals)
	}
	if after := fixture.ledgerSessions(t); after.SessionCount != before.SessionCount ||
		after.SessionSlotCount != before.SessionSlotCount {
		t.Fatalf("returning gateway changed sessions %+v -> %+v", before, after)
	}
}

// TestRF3AbandonedWritePinSessionsReturnToBaseline loses gateways that hold
// an execution-pin session mid-request, round after round on one cluster,
// and lets the production recovery driver settle each request. Every settled
// round must leave the ledger group's replicated session count, slot count,
// authority-binding count and execution-pin record count where they were
// before the round started.
//
// VIBEDB_PIN_SESSION_RECLAIM_ROUNDS (default 2) and
// VIBEDB_PIN_SESSION_RECLAIM_WRITES (default 8 per round) size the run; 12
// rounds of 8 abandon three times the 32 writes the fixture's MaxSessions of
// 32 held before abandoned sessions were reclaimed.
func TestRF3AbandonedWritePinSessionsReturnToBaseline(t *testing.T) {
	rounds := txnHistoryEnvInt(t, "VIBEDB_PIN_SESSION_RECLAIM_ROUNDS", 2)
	writes := txnHistoryEnvInt(t, "VIBEDB_PIN_SESSION_RECLAIM_WRITES", 8)
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(rounds)*2*time.Minute+2*time.Minute)
	defer cancel()
	fixture := newPinSessionReclaimRF3(t, ctx)
	var last []pinSessionAbandoned
	for round := range rounds {
		before := fixture.ledgerSessions(t)
		last = fixture.abandonRound(t, ctx, writes)
		after := fixture.ledgerSessions(t)
		t.Logf("round %d (%d abandoned writes): sessions %d -> %d, slots %d -> %d, bindings %d -> %d, pins %d -> %d",
			round, writes, before.SessionCount, after.SessionCount, before.SessionSlotCount, after.SessionSlotCount,
			before.AuthorityBindingCount, after.AuthorityBindingCount,
			before.ExecutionPinRecordCount, after.ExecutionPinRecordCount)
		if after.SessionCount != before.SessionCount || after.SessionSlotCount != before.SessionSlotCount ||
			after.AuthorityBindingCount != before.AuthorityBindingCount ||
			after.ExecutionPinRecordCount != before.ExecutionPinRecordCount {
			t.Fatalf("round %d left sessions %+v, before %+v", round, after, before)
		}
	}
	fixture.zombieReturns(t, ctx, last[0])
}
