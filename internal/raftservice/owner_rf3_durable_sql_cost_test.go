package raftservice_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/shardservice"
)

// The gateway round trips of one fault-free coordinated autocommit write of
// one row into each of two groups, including concurrent participant proposals,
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
// entry reclaims. A write in this harness usually finishes within
// the 2.5 s before its first renewal; the counts below exclude renewal round
// trips, and the test checks each renewal's cost.
const (
	// durableSQLTwoGroupWriteProposals counts Propose round trips: ledger
	// lifecycle CASes (the execution-pin acquisition and release among
	// them), payload staging and cleanup, and the six participant commands.
	// Both commit proposals share a pending wave. Compared with serial
	// commits this saves four proposals, one ledger read and one pin read.
	durableSQLTwoGroupWriteProposals  = 28
	durableSQLTwoGroupLedgerReads     = 10
	durableSQLTwoGroupPinReads        = 9
	durableSQLTwoGroupWriteRoundTrips = durableSQLTwoGroupWriteProposals + durableSQLTwoGroupLedgerReads + durableSQLTwoGroupPinReads
	// durableSQLSingleGroupWriteProposals and
	// durableSQLSingleGroupWriteRoundTrips are the same counts for a write of
	// one row into one group, a single-target direct apply.
	durableSQLSingleGroupWriteProposals  = 22
	durableSQLSingleGroupWriteRoundTrips = 39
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
func durableSQLRenewalRoundTripsWithin(total, base, renewals int) bool {
	if renewals == 0 {
		return total == base
	}
	base += durableSQLPinSessionProposals
	return total >= base+renewals*durableSQLPinRenewalMinRoundTrips &&
		total <= base+renewals*durableSQLPinRenewalMaxRoundTrips
}

// TestDurableSQLRF3TwoGroupWriteRoundTrips counts the gateway round trips of
// a fault-free coordinated autocommit write of two rows in two groups on real
// RF3 owners, after a warm-up write has cached every leader. The fault-free
// write sends no probe.
//
// A write whose drive restarted from the request head (a proposal that
// outlived its attempt, then transaction-recovery reads and a fresh
// execution-pin Recover) is retried. A slow call can independently probe
// both followers. Verify its full proposal and read counts too, provided
// the hedge neither changed leaders nor aborted the original call.
func TestDurableSQLRF3TwoGroupWriteRoundTrips(t *testing.T) {
	countDurableSQLWrites(t, "two-group", func(fixture intentConflictRF3, ctx context.Context, key requestledger.RequestKey, id string) error {
		_, err := fixture.insertBoth(t, ctx, key, id+"-a", id+"-b")
		return err
	}, durableSQLTwoGroupWriteProposals, durableSQLTwoGroupWriteRoundTrips)
}

// TestDurableSQLRF3SingleGroupWriteRoundTrips counts the same fault-free
// write of one row into one group: a single-target direct apply.
func TestDurableSQLRF3SingleGroupWriteRoundTrips(t *testing.T) {
	countDurableSQLWrites(t, "single-group", func(fixture intentConflictRF3, ctx context.Context, key requestledger.RequestKey, id string) error {
		_, err := fixture.gateway.sql.Execute(fixture.callerContext(t, ctx, key), key, fixture.tenant, []gateway.Query{{
			SQL: `INSERT INTO orders_a VALUES (?)`, Class: gateway.ClassInteractive,
			Params: []shardservice.Param{shardservice.DocumentParam(`{"id":"` + id + `","group":0}`)},
		}})
		return err
	}, durableSQLSingleGroupWriteProposals, durableSQLSingleGroupWriteRoundTrips)
}

func leaderCallCount(c gateway.LeaderCallCounters) uint64 {
	return c.Barrier + c.Read + c.Proposal
}

// leaderHedgeSweeps returns how many sweeps one hedge can start within
// elapsed: the first after at least 50ms, each later one after twice the
// previous wait, for as long as its request is still unanswered.
func leaderHedgeSweeps(elapsed time.Duration) (sweeps uint64) {
	for wait := 50 * time.Millisecond; elapsed >= wait; wait *= 2 {
		elapsed -= wait
		sweeps++
	}
	return sweeps
}

func countDurableSQLWrites(
	t *testing.T,
	name string,
	insert func(intentConflictRF3, context.Context, requestledger.RequestKey, string) error,
	wantProposals, wantRoundTrips int,
) {
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	fixture := newIntentConflictRF3(t, ctx)
	lane := byte(0xd0)
	write := func() ([multiGroupRF3RoundTripOperations]int, [8]int, time.Duration, uint64, uint64, uint64) {
		t.Helper()
		key := fixture.requestKey(lane, 1)
		id := fmt.Sprintf("count-%d", lane)
		lane++
		fixture.openLane(t, ctx, key)
		fixture.gateway.client.countedRoundTrips()
		fixture.gateway.client.countedPinOperations()
		servingBefore := fixture.gateway.native.ReadServingSnapshot()
		started := time.Now()
		if err := insert(fixture, ctx, key, id); err != nil {
			t.Fatalf("write %s: %v", id, err)
		}
		elapsed := time.Since(started)
		servingAfter := fixture.gateway.native.ReadServingSnapshot()
		hedges := leaderCallCount(servingAfter.LeaderHedges) - leaderCallCount(servingBefore.LeaderHedges)
		hedgeWins := leaderCallCount(servingAfter.LeaderHedgeWins) - leaderCallCount(servingBefore.LeaderHedgeWins)
		hedgeAborts := leaderCallCount(servingAfter.LeaderAborts) - leaderCallCount(servingBefore.LeaderAborts)
		return fixture.gateway.client.countedRoundTrips(), fixture.gateway.client.countedPinOperations(), elapsed,
			hedges, hedgeWins, hedgeAborts
	}
	write()
	maxRedrives := 2
	if raceDetectorEnabled {
		// Under -race on shared CI runners, a slow previous round's hedge probe
		// can occasionally spill past openLane; allow two extra retries for
		// transient timing paths while still failing persistent regressions.
		maxRedrives = 4
	}
	redrives := 0
	attempts := 0
	for round := 0; round < 3; round++ {
		attempts++
		counted, pins, elapsed, hedges, hedgeWins, hedgeAborts := write()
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
		t.Logf("round %d: %d round trips and %d probes (leader hedges=%d wins=%d aborts=%d):%s", round, total,
			counted[shardservice.ReplicatedProbe], hedges, hedgeWins, hedgeAborts, shape.String())
		redrove := counted[shardservice.ReplicatedTransactionRead] != 0 || hedgeWins != 0 || hedgeAborts != 0
		probed := counted[shardservice.ReplicatedProbe] != 0
		// A paused runner can cross the hedge floor with or without -race.
		// Each sweep can contact at most the two other RF3 voters. Reject
		// probes that the hedges' sweeps cannot explain.
		hedgeOnly := !redrove && probed && uint64(counted[shardservice.ReplicatedProbe]) <= 2*hedges*leaderHedgeSweeps(elapsed)
		if redrove || (probed && !hedgeOnly) {
			if redrives++; redrives > maxRedrives {
				t.Fatalf("round %d re-drove from the request head or probed for a leader; %d of %d writes did",
					round, redrives, attempts)
			}
			t.Logf("round %d re-drove from the request head or probed for a leader; repeated", round)
			round--
			continue
		}
		if hedgeOnly {
			t.Logf("round %d: %d non-winning leader probes from %d hedges",
				round, counted[shardservice.ReplicatedProbe], hedges)
		}
		renewals := pins[executionpin.OperationRenew]
		if pins[executionpin.OperationAcquire] != 0 || pins[executionpin.OperationRecover] != 0 {
			t.Errorf("round %d: fault-free write proposed a pin-session acquisition or took its pin over: %v", round, pins)
		}
		if renewals == 0 && wantRoundTrips == durableSQLTwoGroupWriteRoundTrips {
			if ledger, pin := counted[shardservice.ReplicatedRequestLedgerRead], counted[shardservice.ReplicatedExecutionPinRead]; ledger != durableSQLTwoGroupLedgerReads || pin != durableSQLTwoGroupPinReads {
				t.Errorf("round %d: ledger reads=%d pin reads=%d, want %d and %d", round, ledger, pin, durableSQLTwoGroupLedgerReads, durableSQLTwoGroupPinReads)
			}
		}
		session := 0
		if renewals != 0 {
			session = durableSQLPinSessionProposals
		}
		if proposals := counted[shardservice.ReplicatedPropose] - renewals - session; proposals != wantProposals {
			t.Errorf("round %d: a %s write made %d proposals besides %d renewals, want %d",
				round, name, proposals, renewals, wantProposals)
		}
		if !durableSQLRenewalRoundTripsWithin(total, wantRoundTrips, renewals) {
			t.Errorf("round %d: a %s write with %d renewals made %d round trips, want %d plus the renewals' cost",
				round, name, renewals, total, wantRoundTrips)
		}
	}
}
