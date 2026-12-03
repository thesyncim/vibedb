package raftservice_test

import (
	"context"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// A gateway lost right before its commit decision leaves the two-group write
// prepared on both data groups. Each group's prepared participant must still
// hold that group's route gate: a schema or topology drain needs the gate
// with no active pins, so a pin here is what keeps a drain from landing
// between the prepare and the apply-release.
func TestDurableSQLRF3PreparedTransactionHoldsRouteGates(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	fixture := newIntentConflictRF3(t, ctx)
	key := fixture.requestKey(0xf4, 1)
	fixture.openLane(t, ctx, key)
	fixture.gateway.client.armLostBeforeDecision()
	if _, err := fixture.insertBoth(t, ctx, key, "gate-held-a", "gate-held-b"); err == nil ||
		!fixture.gateway.client.callerDisconnected() {
		t.Fatalf("did not lose the gateway before its decision: %v", err)
	}
	cluster := fixture.cluster
	for group := 0; group < multiGroupRF3Groups; group++ {
		if intent, _ := fixture.pointIntent(t, ctx, group, []string{"gate-held-a", "gate-held-b"}[group]); !intent {
			t.Fatalf("group %d holds no prepared intent", group)
		}
		leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[group].key)
		state := mustRF3State(t, ctx, cluster.owners[leader], cluster.groups[group].key)
		result, lease, err := cluster.owners[leader].ReadRouteGate(ctx, raftservice.RouteGateReadRequest{
			Fence: state.Fence(), Capability: serviceauthz.CapabilityDataWrite,
			MinimumApplied: state.Status.Applied,
		})
		if lease != nil {
			lease.Release()
		}
		if err != nil {
			t.Fatalf("group %d route gate read: %v", group, err)
		}
		if result.Status.ActivePins+result.Status.HeldTransactions == 0 {
			t.Fatalf("group %d route gate %+v is not held while its participant is prepared", group, result.Status)
		}
	}
}
