package raftservice_test

import (
	"context"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// The ledger-home group's commit clock runs two minutes ahead of the
// gateway's clock, so the expiry the gateway picks for the Acquire inside its
// Create is already past on the replicated clock: apply refuses that Acquire
// and writes nothing. The gateway proposes Create alone, acquires the pin
// through its pin session with an expiry taken from the pin read's commit
// clock, and the write commits once.
func TestDurableSQLRF3RefusedCreateAcquireFallsBackToSessionAcquire(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	fixture := newIntentConflictRF3(t, ctx)
	ahead := func() int64 { return time.Now().UnixNano() + int64(2*time.Minute) }
	for member := range fixture.cluster.groups[multiGroupRF3LedgerGroup].runtimes {
		fixture.cluster.groups[multiGroupRF3LedgerGroup].runtimes[member].BindEntryClock(hlc.NewClock(ahead, 0))
	}
	key := fixture.requestKey(0xf1, 1)
	// Opening the lane applies an entry on the ledger group, so its commit
	// clock has moved ahead before the write's Create.
	fixture.openLane(t, ctx, key)
	client := fixture.gateway.client
	client.countedPinOperations()
	client.mu.Lock()
	traced := len(client.trace)
	client.mu.Unlock()
	result, err := fixture.insertBoth(t, ctx, key, "refused-acquire-a", "refused-acquire-b")
	if err != nil || result.Result == nil || result.Result.RowsAffected != 2 || result.TerminalRevision == 0 {
		client.logRecentSettlements(t)
		t.Fatalf("write after a refused Acquire=%+v err=%v", result, err)
	}
	client.mu.Lock()
	var creates []multiGroupRequestLedgerRF3Trace
	for _, trace := range client.trace[traced:] {
		if trace.operation == requestledger.OperationCreate ||
			trace.operation == requestledger.OperationCreateAcquireExecutionPin {
			creates = append(creates, trace)
		}
	}
	client.mu.Unlock()
	if len(creates) != 2 ||
		creates[0].operation != requestledger.OperationCreateAcquireExecutionPin ||
		creates[0].result.ResultCode != replicatedstate.ResultRequestLedgerNotFound ||
		creates[1].operation != requestledger.OperationCreate ||
		creates[1].result.ResultCode != replicatedstate.ResultApplied || creates[1].result.ExactDuplicate {
		t.Fatalf("Create entries %+v, want a refused Create-and-Acquire then a Create that applies", creates)
	}
	pins := client.countedPinOperations()
	if pins[executionpin.OperationAcquire] != 1 || pins[executionpin.OperationRecover] != 0 {
		t.Fatalf("pin-session operations %v, want exactly one Acquire", pins)
	}
	for group, identifier := range []string{"refused-acquire-a", "refused-acquire-b"} {
		if intent, found := fixture.pointIntent(t, ctx, group, identifier); intent || !found {
			t.Fatalf("group %d row %q intent=%v found=%v", group, identifier, intent, found)
		}
	}
}
