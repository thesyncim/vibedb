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
// one row into each of two groups, every one on the request's critical path.
// A change that removes round trips lowers these; one that adds round trips
// must say why.
const (
	// durableSQLTwoGroupWriteProposals counts Propose round trips: ledger
	// lifecycle CASes, payload staging and cleanup, execution-pin and
	// session commands, route-gate commands, and the six participant
	// commands.
	durableSQLTwoGroupWriteProposals = 108
	// durableSQLTwoGroupWriteRoundTrips counts every round trip except
	// probes: the proposals plus ledger, execution-pin and route-gate reads.
	durableSQLTwoGroupWriteRoundTrips = 188
	// A proposal or read retried behind a slow apply (seen under -race) adds
	// one or two, so both counts are compared as the fewest of three writes.
)

// TestDurableSQLRF3TwoGroupWriteRoundTrips counts the gateway round trips of
// a fault-free coordinated autocommit write of two rows in two groups on real
// RF3 owners, after a warm-up write has cached every leader. Probes are
// reported, not compared: leader-hedge probes run beside a slow proposal and
// their number depends on timing.
func TestDurableSQLRF3TwoGroupWriteRoundTrips(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	fixture := newIntentConflictRF3(t, ctx)
	write := func(lane byte, id string) [multiGroupRF3RoundTripOperations]int {
		t.Helper()
		key := fixture.requestKey(lane, 1)
		fixture.openLane(t, ctx, key)
		fixture.gateway.client.countedRoundTrips()
		if _, err := fixture.insertBoth(t, ctx, key, id+"-a", id+"-b"); err != nil {
			t.Fatalf("write %s: %v", id, err)
		}
		return fixture.gateway.client.countedRoundTrips()
	}
	write(0xd0, "warm")
	fewest, fewestProposals := -1, -1
	for round := range 3 {
		counted := write(byte(0xd1+round), fmt.Sprintf("count-%d", round))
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
		if proposals := counted[shardservice.ReplicatedPropose]; fewestProposals < 0 || proposals < fewestProposals {
			fewestProposals = proposals
		}
		if fewest < 0 || total < fewest {
			fewest = total
		}
	}
	if fewestProposals != durableSQLTwoGroupWriteProposals {
		t.Errorf("a two-group write made at fewest %d proposals, want %d",
			fewestProposals, durableSQLTwoGroupWriteProposals)
	}
	if fewest != durableSQLTwoGroupWriteRoundTrips {
		t.Errorf("a two-group write made at fewest %d round trips, want %d",
			fewest, durableSQLTwoGroupWriteRoundTrips)
	}
}

// TestDurableSQLRF3SessionCleanupUnknownKeepsTheOutcome reports the session
// Retire that cleans up after a wave as outcome unknown, as a leader that
// steps down after committing it does. A write whose waves all settled must
// keep its outcome. In this fixture the same write also succeeds with the
// cleanup replay loop removed, so this guards the outcome, not that loop
// alone.
func TestDurableSQLRF3SessionCleanupUnknownKeepsTheOutcome(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	fixture := newIntentConflictRF3(t, ctx)
	warm := fixture.requestKey(0xc0, 1)
	fixture.openLane(t, ctx, warm)
	if _, err := fixture.insertBoth(t, ctx, warm, "warm-a", "warm-b"); err != nil {
		t.Fatal(err)
	}
	key := fixture.requestKey(0xc1, 1)
	fixture.openLane(t, ctx, key)
	fixture.gateway.client.armUnknownSessionRetires(9)
	// The write has no deadline, so the drive does not wait out an unknown
	// outcome from the request head: only the cleanup's own replay can
	// settle it. The test's timeout bounds it.
	if _, err := fixture.insertBoth(t, context.WithoutCancel(ctx), key, "cleanup-a", "cleanup-b"); err != nil {
		t.Fatalf("a write whose session cleanup met an unknown outcome: %v", err)
	}
	fixture.gateway.client.mu.Lock()
	left := fixture.gateway.client.unknownSessionRetires
	fixture.gateway.client.mu.Unlock()
	if left != 0 {
		t.Fatalf("%d armed unknown session Retires were never met: the fault exercised nothing", left)
	}
	for group, id := range []string{"cleanup-a", "cleanup-b"} {
		if intent, found := fixture.pointIntent(t, ctx, group, id); intent || !found {
			t.Fatalf("group %d row %s: intent=%v found=%v", group, id, intent, found)
		}
	}
	if open := fixture.openRequests(t, ctx); len(open) != 0 {
		t.Fatalf("open requests after the write: %+v", open)
	}
}
