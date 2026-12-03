package replicatedstate

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/replication"
)

// An identity releases its data session and opens a topology session. The
// release deleted its authority binding, so the new class is admitted, with
// a later epoch. Neither the released data epoch's commands (its exact
// bytes or its next sequence) nor a data-class command naming the new
// topology epoch is admitted or applies.
func TestAReleasedDataIdentityOpeningATopologySessionKeepsItsOldEpochRefused(t *testing.T) {
	fixture := newSessionReleaseFixture(t, 4, 4)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	client := id128(0x52)
	write := commandValue(fixture.binding, 1)
	write.ClientID = client
	_, _, oldEpoch := applySessionOpen(t, fixture.machine, 2, write)
	write.ClientEpoch = oldEpoch
	oldWrite := applySessionReleaseCommand(t, fixture.machine, 3, write)
	retirement := sessionRetirement(commandValue(fixture.binding, 2))
	retirement.ClientID, retirement.ClientEpoch = client, oldEpoch
	applySessionReleaseCommand(t, fixture.machine, 4, retirement)
	applySessionReleaseCommand(t, fixture.machine, 5, sessionRelease(retirement))
	if fixture.machine.state.AuthorityBindingCount != 0 {
		t.Fatal("release kept the identity's binding")
	}
	topology := commandValue(fixture.binding, 1)
	topology.ClientID = client
	topology.AuthorityClass = replication.CommandAuthorityTopology
	_, _, topologyEpoch := applySessionOpen(t, fixture.machine, 6, topology)
	if topologyEpoch <= oldEpoch || fixture.machine.state.AuthorityBindingCount != 1 ||
		fixture.machine.state.SessionCount != 1 {
		t.Fatalf("topology epoch %d over %d; state %+v", topologyEpoch, oldEpoch, fixture.machine.state)
	}
	before := fixture.machine.state
	stale := commandValue(fixture.binding, 3)
	stale.ClientID, stale.ClientEpoch = client, oldEpoch
	inject := commandValue(fixture.binding, 3)
	inject.ClientID, inject.ClientEpoch = client, topologyEpoch
	for name, raw := range map[string][]byte{
		"the released data write's exact bytes":     oldWrite,
		"the released data epoch's next sequence":   encodeCommand(t, stale),
		"a data-class command naming the new epoch": encodeCommand(t, inject),
	} {
		if err := fixture.machine.AdmitCommand(raw); err == nil {
			t.Fatalf("%s admitted", name)
		}
		// Apply refuses it too: either no entry applies or the entry
		// changes no data and no session.
		_, _ = fixture.machine.ApplyNormal(normalMeta(fixture.machine.state.Applied+1), raw)
	}
	after := fixture.machine.state
	if after.DataChainDigest != before.DataChainDigest || after.SessionCount != 1 ||
		after.SessionSlotCount != before.SessionSlotCount {
		t.Fatalf("a stale or cross-class command applied: %+v", after)
	}
}
