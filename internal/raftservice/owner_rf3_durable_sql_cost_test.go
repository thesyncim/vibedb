package raftservice_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/shardservice"
)

// The gateway round trips of one fault-free coordinated autocommit write of
// one row into each of two groups, every one on the request's critical path,
// counting only round trips a member answered for itself (a NotLeader
// redirect, an outcome-unknown reply or a transport failure is a retry of
// the same step, not a step). A change that removes round trips lowers
// these; one that adds round trips must say why.
const (
	// durableSQLTwoGroupWriteProposals counts Propose round trips: ledger
	// lifecycle CASes, payload staging and cleanup, execution-pin and
	// session commands, route-gate commands, and the six participant
	// commands.
	durableSQLTwoGroupWriteProposals = 108
	// durableSQLTwoGroupWriteRoundTrips counts every answered round trip
	// except probes: the proposals plus ledger, execution-pin and route-gate
	// reads.
	durableSQLTwoGroupWriteRoundTrips = 188
)

// TestDurableSQLRF3TwoGroupWriteRoundTrips counts the gateway round trips of
// a fault-free coordinated autocommit write of two rows in two groups on real
// RF3 owners, after a warm-up write has cached every leader. Probes are
// reported, not compared: leader-hedge probes run beside a slow proposal and
// their number depends on timing.
//
// A write whose drive restarted from the request head (a proposal that
// outlived its attempt, then transaction-recovery reads and a fresh
// execution-pin Recover) is a recovery path, not the fault-free one; it is
// reported and the write is repeated, at most twice.
func TestDurableSQLRF3TwoGroupWriteRoundTrips(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	fixture := newIntentConflictRF3(t, ctx)
	lane := byte(0xd0)
	write := func() [multiGroupRF3RoundTripOperations]int {
		t.Helper()
		key := fixture.requestKey(lane, 1)
		id := fmt.Sprintf("count-%d", lane)
		lane++
		fixture.openLane(t, ctx, key)
		fixture.gateway.client.countedRoundTrips()
		if _, err := fixture.insertBoth(t, ctx, key, id+"-a", id+"-b"); err != nil {
			t.Fatalf("write %s: %v", id, err)
		}
		return fixture.gateway.client.countedRoundTrips()
	}
	write()
	redrives := 0
	for round := 0; round < 3; round++ {
		counted := write()
		total := 0
		var shape strings.Builder
		for operation, count := range counted {
			if count == 0 {
				continue
			}
			fmt.Fprintf(&shape, " op%d=%d", operation, count)
			if operation != int(shardservice.ReplicatedProbe) {
				total += count
			}
		}
		t.Logf("round %d: %d round trips and %d probes:%s", round, total,
			counted[shardservice.ReplicatedProbe], shape.String())
		if counted[shardservice.ReplicatedTransactionRead] != 0 {
			if redrives++; redrives > 2 {
				t.Fatalf("round %d re-drove from the request head; %d of %d writes did", round, redrives, round+1)
			}
			t.Logf("round %d re-drove from the request head; repeated", round)
			round--
			continue
		}
		if proposals := counted[shardservice.ReplicatedPropose]; proposals != durableSQLTwoGroupWriteProposals {
			t.Errorf("round %d: a two-group write made %d proposals, want %d",
				round, proposals, durableSQLTwoGroupWriteProposals)
		}
		if total != durableSQLTwoGroupWriteRoundTrips {
			t.Errorf("round %d: a two-group write made %d round trips, want %d",
				round, total, durableSQLTwoGroupWriteRoundTrips)
		}
	}
}
