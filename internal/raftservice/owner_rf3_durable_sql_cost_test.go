package raftservice_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/shardservice"
)

// The gateway round trips of one fault-free coordinated autocommit write of
// one row into each of two groups, every one on the request's critical path,
// counting only round trips a member answered for itself (a NotLeader
// redirect, an outcome-unknown reply or a transport failure is a retry of
// the same step, not a step). A change that removes round trips lowers
// these; one that adds round trips must say why.
//
// The execution-pin lease lives on the ledger-home group's commit clock, so
// a fault-free write acquires its pin once, in the same ledger entry as its
// Create, and never recovers it; it opens no pin session. The only pin
// traffic that depends on elapsed time is renewal: the gateway renews the
// 5 s initial lease once 2.5 s or less remains, and a renewed 20 s lease once
// 10 s or less remains. A renewal is one Renew proposal, whose proof carries
// the renewed lease, plus the pin reads its path needs:
//   - found due at a wave's admission: none beyond the admission's own read,
//     which the Renew is built from;
//   - by the renewal driver: the driver's read. A wave being built meanwhile
//     pays nothing: its fence adopts the renewed lease from its own read;
//   - found due by a wave's side-effect fence: the admission's read and the
//     fence's repeated read after the Renew.
//
// The first renewal also opens the request's pin session, which the terminal
// then retires and releases. A write in this harness usually finishes within
// the 2.5 s before its first renewal; the counts below exclude renewal round
// trips, and the test checks each renewal's cost.
const (
	// durableSQLTwoGroupWriteProposals counts Propose round trips: ledger
	// lifecycle CASes (the execution-pin acquisition and release among
	// them), payload staging and cleanup, route-gate session and gate
	// commands, and the six participant commands.
	durableSQLTwoGroupWriteProposals = 68
	// durableSQLTwoGroupWriteRoundTrips counts every answered round trip
	// except probes: the proposals plus ledger, execution-pin and route-gate
	// reads.
	durableSQLTwoGroupWriteRoundTrips = 95
	// durableSQLPinRenewal{Min,Max}RoundTrips bound the cost of one lease renewal:
	// the Renew proposal and at most two pin reads, by path.
	durableSQLPinRenewalMinRoundTrips = 1
	durableSQLPinRenewalMaxRoundTrips = 3
	// durableSQLPinSessionProposals is the Open of the pin session a write's
	// first renewal opens, and its terminal cleanup's Retire, which the shard
	// refuses before Raft as retry-retired: the terminal entry already
	// reclaimed the session.
	durableSQLPinSessionProposals = 2
)

// durableSQLRenewalRoundTripsWithin reports whether total, the round trips of
// a write that renewed its pin renewals times, is the fault-free count plus
// the pin session its first renewal opens and each renewal's cost.
func durableSQLRenewalRoundTripsWithin(total, renewals int) bool {
	if renewals == 0 {
		return total == durableSQLTwoGroupWriteRoundTrips
	}
	base := durableSQLTwoGroupWriteRoundTrips + durableSQLPinSessionProposals
	return total >= base+renewals*durableSQLPinRenewalMinRoundTrips &&
		total <= base+renewals*durableSQLPinRenewalMaxRoundTrips
}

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
	write := func() ([multiGroupRF3RoundTripOperations]int, [8]int, time.Duration) {
		t.Helper()
		key := fixture.requestKey(lane, 1)
		id := fmt.Sprintf("count-%d", lane)
		lane++
		fixture.openLane(t, ctx, key)
		fixture.gateway.client.countedRoundTrips()
		fixture.gateway.client.countedPinOperations()
		started := time.Now()
		if _, err := fixture.insertBoth(t, ctx, key, id+"-a", id+"-b"); err != nil {
			t.Fatalf("write %s: %v", id, err)
		}
		elapsed := time.Since(started)
		return fixture.gateway.client.countedRoundTrips(), fixture.gateway.client.countedPinOperations(), elapsed
	}
	write()
	redrives := 0
	for round := 0; round < 3; round++ {
		counted, pins, elapsed := write()
		t.Logf("round %d: %v, pin acquire=%d renew=%d recover=%d release=%d", round, elapsed,
			pins[executionpin.OperationAcquire], pins[executionpin.OperationRenew],
			pins[executionpin.OperationRecover], pins[executionpin.OperationRelease])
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
		renewals := pins[executionpin.OperationRenew]
		if pins[executionpin.OperationAcquire] != 0 || pins[executionpin.OperationRecover] != 0 {
			t.Errorf("round %d: fault-free write proposed a pin-session acquisition or took its pin over: %v", round, pins)
		}
		session := 0
		if renewals != 0 {
			session = durableSQLPinSessionProposals
		}
		if proposals := counted[shardservice.ReplicatedPropose] - renewals - session; proposals != durableSQLTwoGroupWriteProposals {
			t.Errorf("round %d: a two-group write made %d proposals besides %d renewals, want %d",
				round, proposals, renewals, durableSQLTwoGroupWriteProposals)
		}
		if !durableSQLRenewalRoundTripsWithin(total, renewals) {
			t.Errorf("round %d: a two-group write with %d renewals made %d round trips, want %d plus the renewals' cost",
				round, renewals, total, durableSQLTwoGroupWriteRoundTrips)
		}
	}
}
