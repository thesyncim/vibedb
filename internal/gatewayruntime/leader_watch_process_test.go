//go:build linux

package gatewayruntime

import (
	"context"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
)

// requireNoLeaderProposalAborts scrapes one gateway's /metrics and fails the
// test if its leader watch aborted a proposal. A proposal that may still
// commit must never become an unknown outcome because another member was
// seen leading a newer term, as happens in every planned leadership move.
// It returns the watch's abort counters for the evidence line.
func requireNoLeaderProposalAborts(t *testing.T, ctx context.Context, address, where string) gateway.LeaderCallCounters {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		snapshot, err := staleReadScrape(ctx, address)
		if err == nil {
			if snapshot.LeaderAborts.Proposal != 0 {
				t.Fatalf("%s: leader watch aborted %d proposals (gateway %s, aborts %+v)",
					where, snapshot.LeaderAborts.Proposal, address, snapshot.LeaderAborts)
			}
			return snapshot.LeaderAborts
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
