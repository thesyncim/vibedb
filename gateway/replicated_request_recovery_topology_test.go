package gateway

import "testing"

// TestDurableRequestRecoveryTopologyDemandCoversEveryRange: a topology
// barrier names a data group, not the ledger range homing the request that
// pins it. Its demand passes over every range, counts its attempts under its
// own trigger, and two demands supply the two reads that settle an abandoned
// head.
func TestDurableRequestRecoveryTopologyDemandCoversEveryRange(t *testing.T) {
	targets := durableFaultTargets(t)
	ledger := newRecoveryTypedLedger(16)
	service, _, topology := newRecoveryTypedService(t, targets, ledger)
	planning := durableFaultRequest(t, targets)
	recoveryPlanningHead(t, ledger, service, planning, 0)
	ledger.advance(8)
	scanner := &recoveryListScanner{list: ledger.list, applied: ledger.appliedIndex}
	recovery := newTestDurableRequestRecovery(t, topology, service, scanner, nil, 8)

	demand := service.RecoveryDemand()
	demand.DemandTopology()
	demand.DemandTopology() // collapses into the pending one
	if pending := len(demand.TopologyDemands()); pending != 1 {
		t.Fatalf("pending topology demands=%d, want 1", pending)
	}
	<-demand.TopologyDemands()

	for range 2 {
		before := scanner.scanCount()
		if err := recovery.DemandTopology(t.Context()); err != nil {
			t.Fatal(err)
		}
		if scans := scanner.scanCount() - before; scans != len(topology.Current().Ranges) {
			t.Fatalf("scans per topology demand=%d, want every range (%d)", scans, len(topology.Current().Ranges))
		}
	}
	snapshot := recovery.Snapshot()
	if snapshot.Attempts[DurableRequestRecoveryTopologyDemand] != 1 ||
		snapshot.Attempts[DurableRequestRecoveryCapacityDemand] != 0 ||
		snapshot.Resolved[DurableRequestRecoveryExpired] != 1 || ledger.openCount() != 0 {
		t.Fatalf("snapshot=%+v open=%d", snapshot, ledger.openCount())
	}
	if DurableRequestRecoveryTopologyDemand.String() != "topology_barrier" {
		t.Fatalf("trigger label=%q", DurableRequestRecoveryTopologyDemand)
	}
}
