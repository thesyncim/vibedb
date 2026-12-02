package raftservice_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// A gateway that loses its caller right after Begin abandons a request whose
// pin it acquired inside the Create. That initial lease runs for the short
// initial term on the ledger-home group's replicated clock, so a second
// gateway driving the same request takes the pin over within that term, not
// the full renewal term, and commits the write once.
func TestDurableSQLRF3RequestAbandonedAfterBeginIsTakenOverWithinInitialTerm(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	fixture := newIntentConflictRF3(t, ctx)
	catalog := multiGroupRF3DurableCatalog(t, fixture.cluster)
	replacement := newMultiGroupRF3DurableGateway(t, fixture.cluster, catalog.Snapshot, catalog.AckKey,
		serviceauthz.Authority{Node: [16]byte{0xb7}, Generation: 1})
	key := fixture.requestKey(0xf2, 1)
	fixture.openLane(t, ctx, key)
	queries := []gateway.Query{
		{SQL: `INSERT INTO orders_a VALUES (?)`, Class: gateway.ClassInteractive,
			Params: []shardservice.Param{shardservice.DocumentParam(`{"id":"abandoned-a","group":0}`)}},
		{SQL: `INSERT INTO orders_b VALUES (?)`, Class: gateway.ClassInteractive,
			Params: []shardservice.Param{shardservice.DocumentParam(`{"id":"abandoned-b","group":1}`)}},
	}
	abandoned := fixture.gateway.client
	abandoned.armLostResponse(requestledger.OperationCreateAcquireExecutionPin)
	begun := time.Now()
	if _, err := fixture.gateway.sql.Execute(fixture.callerContext(t, ctx, key), key, fixture.tenant, queries); err == nil ||
		!abandoned.callerDisconnected() {
		abandoned.logRecentSettlements(t)
		t.Fatalf("did not lose the caller after Begin: %v", err)
	}
	replacement.client.countedPinOperations()
	var result gateway.DurableSQLRequestResult
	var err error
	for {
		result, err = replacement.sql.Execute(fixture.callerContext(t, ctx, key), key, fixture.tenant, queries)
		if !errors.Is(err, gateway.ErrReplicatedLeader) || ctx.Err() != nil {
			break
		}
	}
	elapsed := time.Since(begun)
	if err != nil || result.Result == nil || result.Result.RowsAffected != 2 || result.TerminalRevision == 0 {
		replacement.client.logRecentSettlements(t)
		t.Fatalf("replacement drive=%+v err=%v", result, err)
	}
	pins := replacement.client.countedPinOperations()
	replacement.client.mu.Lock()
	commands := append([]executionpin.Command(nil), replacement.client.pinCommands...)
	replacement.client.mu.Unlock()
	if pins[executionpin.OperationRecover] != 1 || pins[executionpin.OperationAcquire] != 0 ||
		len(commands) == 0 || commands[0].Operation != executionpin.OperationRecover ||
		commands[0].ExpectedLeaseRevision != 1 {
		t.Fatalf("replacement pin proposals %v first %+v, want one takeover of the initial lease", pins, commands)
	}
	// The takeover applied only once the replicated clock passed the expiry
	// it names, so that expiry bounds the lease the abandoned gateway held:
	// one initial term past its Begin, nowhere near the full term.
	initial := uint64(gateway.DurableRequestExecutionPinInitialTerm)
	if lease := commands[0].ExpectedLeaseExpiry; lease > uint64(begun.UnixNano())+initial+uint64(time.Second) {
		t.Fatalf("abandoned lease expiry %d is %v past Begin, want at most the %v initial term",
			lease, time.Duration(lease-uint64(begun.UnixNano())), gateway.DurableRequestExecutionPinInitialTerm)
	}
	if elapsed >= gateway.DurableRequestExecutionPinTerm {
		t.Fatalf("takeover took %v, want it within the initial term, well short of the %v full term",
			elapsed, gateway.DurableRequestExecutionPinTerm)
	}
	t.Logf("abandoned after Begin, taken over and committed %v later", elapsed)
	// The lost reply isolated the member that answered it; reconnect it so
	// the row reads below find one leader per group.
	fixture.cluster.network.heal(abandoned.hiddenMember)
	for group, identifier := range []string{"abandoned-a", "abandoned-b"} {
		if intent, found := fixture.pointIntent(t, ctx, group, identifier); intent || !found {
			t.Fatalf("group %d row %q intent=%v found=%v", group, identifier, intent, found)
		}
	}
}
