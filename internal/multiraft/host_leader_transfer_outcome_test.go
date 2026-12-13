package multiraft

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
)

// Host reports each admitted transfer's settled outcome: completed for a
// ready transferee, not effective after the tick bound for one that never
// answers, and a typed guard error for a guard it never admitted.
func TestHostReportsLeaderTransferOutcome(t *testing.T) {
	newHost := func(int) (*Host, error) { return NewHost(testHostLimits()) }
	t.Run("completed", func(t *testing.T) {
		cluster, voters, _ := holdTransferCluster(t, newHost)
		hosts, group := cluster.hosts, cluster.group
		guard := admitHostTransfer(t, hosts[0], group, voters[1])
		cluster.driveUntil(func() bool {
			_, settled, err := hosts[0].LeaderTransferOutcome(group, guard)
			if err != nil {
				t.Fatal(err)
			}
			return settled
		})
		outcome, _, _ := hosts[0].LeaderTransferOutcome(group, guard)
		if outcome.Result != raftmember.LeaderTransferCompleted {
			t.Fatalf("ready transferee outcome = %+v", outcome)
		}
	})
	t.Run("not-effective", func(t *testing.T) {
		cluster, voters, _ := holdTransferCluster(t, newHost)
		hosts, group := cluster.hosts, cluster.group
		guard := admitHostTransfer(t, hosts[0], group, voters[1])
		// The transferee stops running: it never answers MsgTimeoutNow.
		cluster.inactive[1] = true
		cluster.driveUntilWithLeaderTicks(func() bool {
			_, settled, err := hosts[0].LeaderTransferOutcome(group, guard)
			if err != nil {
				t.Fatal(err)
			}
			return settled
		})
		outcome, _, _ := hosts[0].LeaderTransferOutcome(group, guard)
		if outcome.Result != raftmember.LeaderTransferNotEffective ||
			outcome.Ticks != raftmember.LeaderTransferAbortTicks {
			t.Fatalf("unresponsive transferee outcome = %+v", outcome)
		}
	})
	t.Run("unknown-guard", func(t *testing.T) {
		cluster, _, _ := holdTransferCluster(t, newHost)
		_, settled, err := cluster.hosts[0].LeaderTransferOutcome(cluster.group, raftmember.LeaderTransferGuard{})
		if settled || !errors.Is(err, raftmember.ErrLeaderTransferGuard) {
			t.Fatalf("unknown guard outcome settled=%t err=%v", settled, err)
		}
	})
}

func admitHostTransfer(t *testing.T, host *Host, group raftmember.GroupKey, target uint64) raftmember.LeaderTransferGuard {
	t.Helper()
	guard, err := host.PrepareLeaderTransfer(group, target)
	if err != nil {
		t.Fatal(err)
	}
	if err := host.CheckLeaderTransferReady(group, guard); err != nil {
		t.Fatal(err)
	}
	if err := host.TransferLeader(group, guard); err != nil {
		t.Fatal(err)
	}
	return guard
}
