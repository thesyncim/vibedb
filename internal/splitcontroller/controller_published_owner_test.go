package splitcontroller

import (
	"testing"

	"github.com/thesyncim/vibedb/gateway"
)

// The split published its catalog generation while the source leader moved
// to a member that never held the cutover certificate. The evidence owner
// still holds it, as a follower. A successor reads only the owner: the drain
// wait needs no leader and proceeds; the retained prune needs the leader and
// waits until the restore hands leadership back to the owner, then runs.
func TestPublishedSplitResumesFromTheCertificateOwner(t *testing.T) {
	var plan *Plan
	var boundaries []flowBoundary
	runRealProofFlow(t, func(recorded *Plan, boundary flowBoundary) {
		plan = recorded
		boundaries = append(boundaries, boundary)
	})
	drain, prune := -1, -1
	for index, boundary := range boundaries {
		if boundary.observed.Catalog.Generation() != plan.next {
			continue
		}
		switch {
		case boundary.action.Kind == ActionAwaitCatalogDrain && drain < 0:
			drain = index
		case boundary.action.Kind == ActionPruneRetained && prune < 0:
			prune = index
		}
	}
	if drain < 0 || prune < 0 {
		t.Fatalf("flow has no published drain (%d) or prune (%d) boundary", drain, prune)
	}
	const owner, leader = 1, 3

	t.Run("publish row, drain next", func(t *testing.T) {
		boundary := boundaries[drain]
		harness := newOwnerHarness(t, plan, boundary, Action{Kind: ActionPublishCatalog, CatalogGeneration: plan.next}, owner)
		// The row's catalog is the target generation, as after the publish.
		if harness.row.CatalogGeneration != plan.next {
			t.Fatalf("row catalog generation=%d", harness.row.CatalogGeneration)
		}
		harness.observer.view = followerView(boundary.observed, owner, leader)
		pass := harness.pass(t)
		action, ok := rowAction(harness.journal.record)
		if pass.Barriers != ([BarrierReasonCount]uint16{}) || !ok || action.Kind != ActionAwaitCatalogDrain ||
			SplitRowPhase(harness.journal.record) != PhaseDrain || SplitRowOwner(harness.journal.record) != owner {
			t.Fatalf("published drain pass=%+v cursor=%v", pass, harness.journal.record.Cursor)
		}
	})

	t.Run("leader without the certificate stands in for no one", func(t *testing.T) {
		boundary := boundaries[drain]
		harness := newOwnerHarness(t, plan, boundary, Action{Kind: ActionPublishCatalog, CatalogGeneration: plan.next}, owner)
		stranger := withoutSourceEvidence(boundary.observed)
		stranger.SourceStatus.MemberID, stranger.SourceStatus.LeaderID = leader, leader
		harness.observer.view = testView(stranger)
		if pass := harness.pass(t); pass.Barriers[BarrierSourceOwnerUnreachable] != 1 ||
			len(harness.router.sent()) != 0 {
			t.Fatalf("certificate-less leader pass=%+v", pass)
		}
	})

	t.Run("drain row, prune waits for the owner to lead", func(t *testing.T) {
		boundary := boundaries[prune]
		harness := newOwnerHarness(t, plan, boundary, Action{Kind: ActionAwaitCatalogDrain, CatalogGeneration: plan.next}, owner)
		harness.observer.view = followerView(boundary.observed, owner, leader)
		harness.restorer.restore = func(calls int) {
			if calls == 2 {
				harness.observer.view = testView(boundary.observed)
			}
		}
		waiting := harness.pass(t)
		if waiting.Barriers[BarrierSourceOwnerNotLeader] != 1 || len(harness.router.sent()) != 0 {
			t.Fatalf("prune before restore pass=%+v", waiting)
		}
		resumed := harness.pass(t)
		action, ok := rowAction(harness.journal.record)
		if resumed.Triggered != 1 || !ok || action.Kind != ActionPruneRetained ||
			SplitRowPhase(harness.journal.record) != PhasePrune || len(harness.router.sent()) != 1 ||
			harness.journal.record.Cursor[gateway.SplitCursorBarrier] != 0 {
			t.Fatalf("prune after restore pass=%+v cursor=%v frames=%d", resumed, harness.journal.record.Cursor, len(harness.router.sent()))
		}
	})
}
