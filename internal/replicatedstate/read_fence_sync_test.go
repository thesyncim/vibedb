package replicatedstate

import (
	"testing"

	"github.com/thesyncim/vibedb/store/durable"
)

func readFenceMachineSyncs(f normalBatchFixture) uint64 {
	total := uint64(0)
	for _, c := range []*durable.Collection{f.system.Collection, f.user.Collection} {
		s := c.Stats()
		total += s.DeviceDataBarrierSyncs + s.DeviceRootSyncs +
			s.MaterializationBarrierSyncs + s.MaterializationRootSyncs +
			s.JournalRecordSyncs + s.JournalHeaderSyncs
	}
	g := f.group.Stats()
	return total + g.MarkerSyncs + g.CertificateSyncs
}

func readFenceMachineCheckpoints(f normalBatchFixture) uint64 {
	g := f.group.Stats()
	return g.Checkpoints + g.PhysicalCheckpoints
}

// TestReplicatedApplySessionPrefixChecksDoNotSync applies session opens, each
// of which runs the apply-time session-slot prefix check over the live system
// collection and a completion lookup, on journal-backed and WAL-backed groups.
// Neither may sync unless the group itself checkpointed during that apply
// (cadence, pressure, or structural certification); the per-apply counts are
// reported.
func TestReplicatedApplySessionPrefixChecksDoNotSync(t *testing.T) {
	for _, mode := range []struct {
		name    string
		fixture func(testing.TB) normalBatchFixture
	}{
		{"journal", func(tb testing.TB) normalBatchFixture { return newNormalBatchFixture(tb, 64, 8) }},
		{"wal", func(tb testing.TB) normalBatchFixture { return newWALBackedBatchFixture(tb, 4096) }},
	} {
		t.Run(mode.name, func(t *testing.T) {
			f := mode.fixture(t)
			if _, err := f.machine.InstallSnapshot(f.bootstrap); err != nil {
				t.Fatalf("InstallSnapshot: %v", err)
			}
			if err := f.group.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
			const sessions = 96
			syncingApplies, checkpointingApplies, syncs := 0, 0, uint64(0)
			for i := range sessions {
				before := readFenceMachineSyncs(f)
				checkpoints := readFenceMachineCheckpoints(f)
				prototype := commandValue(f.binding, 1)
				prototype.ClientID = id128(byte(1 + i))
				applySessionOpen(t, f.machine, uint64(2+i), prototype)
				synced := readFenceMachineSyncs(f) - before
				checkpointed := readFenceMachineCheckpoints(f) != checkpoints
				syncs += synced
				if synced != 0 {
					syncingApplies++
				}
				if checkpointed {
					checkpointingApplies++
				}
				if synced != 0 && !checkpointed {
					t.Fatalf("session open %d synced %d times without a group checkpoint", i, synced)
				}
			}
			t.Logf("mode=%s session-open applies=%d applies-that-synced=%d applies-with-group-checkpoint=%d total-syncs=%d",
				mode.name, sessions, syncingApplies, checkpointingApplies, syncs)
		})
	}
}
