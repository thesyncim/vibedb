//go:build linux

package gatewayruntime

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
)

// leaderWatchTotals sums one or more gateways' leader-watch counters.
type leaderWatchTotals struct {
	hedges, wins, aborts gateway.LeaderCallCounters
}

func (totals *leaderWatchTotals) add(snapshot gateway.ReplicatedReadServingSnapshot) {
	totals.hedges = addLeaderCallCounters(totals.hedges, snapshot.LeaderHedges)
	totals.wins = addLeaderCallCounters(totals.wins, snapshot.LeaderHedgeWins)
	totals.aborts = addLeaderCallCounters(totals.aborts, snapshot.LeaderAborts)
}

// String renders the totals as barrier/read/proposal triples.
func (totals leaderWatchTotals) String() string {
	triple := func(c gateway.LeaderCallCounters) string {
		return fmt.Sprintf("%d/%d/%d", c.Barrier, c.Read, c.Proposal)
	}
	return fmt.Sprintf("leader_watch_hedges=%s leader_watch_hedge_wins=%s leader_watch_aborts=%s proposal_aborts=%d",
		triple(totals.hedges), triple(totals.wins), triple(totals.aborts), totals.aborts.Proposal)
}

// requireNoLeaderProposalAborts scrapes one gateway's /metrics and fails the
// test if its leader watch aborted a proposal. A proposal that may still
// commit must never become an unknown outcome because another member was
// seen leading a newer term, as happens in every planned leadership move.
// It returns the gateway's counters for the evidence line.
func requireNoLeaderProposalAborts(t *testing.T, ctx context.Context, address, where string) gateway.ReplicatedReadServingSnapshot {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		snapshot, err := staleReadScrape(ctx, address)
		if err == nil {
			if snapshot.LeaderAborts.Proposal != 0 {
				t.Fatalf("%s: leader watch aborted %d proposals (gateway %s, aborts %+v)",
					where, snapshot.LeaderAborts.Proposal, address, snapshot.LeaderAborts)
			}
			return snapshot
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: scrape %s: %v", where, address, err)
		}
		if err := fusedWaitRetry(ctx, 50*time.Millisecond); err != nil {
			t.Fatalf("%s: scrape %s: %v", where, address, err)
		}
	}
}

func addLeaderCallCounters(a, b gateway.LeaderCallCounters) gateway.LeaderCallCounters {
	return gateway.LeaderCallCounters{Barrier: a.Barrier + b.Barrier, Read: a.Read + b.Read, Proposal: a.Proposal + b.Proposal}
}
