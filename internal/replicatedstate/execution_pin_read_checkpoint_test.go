package replicatedstate

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"google.golang.org/protobuf/proto"
)

// TestExecutionPinReadsDoNotCertify reads execution pins over an uncertified
// suffix. The read answers from memory: it neither checkpoints the group nor
// changes the publication, and later replicated work still settles.
func TestExecutionPinReadsDoNotCertify(t *testing.T) {
	for _, operation := range []string{"read", "lookup", "scan"} {
		t.Run(operation, func(t *testing.T) {
			fixture := newNormalBatchFixture(t, 32, 8)
			machine := fixture.machine
			if _, err := machine.InstallSnapshot(fixture.bootstrap); err != nil {
				t.Fatal(err)
			}
			applySessionOpen(t, machine, 2, executionPinSessionPrototype(fixture.binding, id128(0xd0)))
			group := machine.checkpointGroup
			beforeGroup := group.Stats()
			if beforeGroup.AppliedIndex != 2 || beforeGroup.CheckpointAppliedIndex != 1 {
				t.Fatalf("precondition: applied %d certified %d, want an uncertified suffix 2 over 1",
					beforeGroup.AppliedIndex, beforeGroup.CheckpointAppliedIndex)
			}
			before := machine.Published()
			pin := executionpin.PinID{1}
			switch operation {
			case "read":
				got, err := machine.ExecutionPinRead(pin, before.Applied)
				if err != nil || got.Found || got.Fence.Applied != before.Applied {
					t.Fatalf("read over uncertified suffix: found=%t applied=%d err=%v", got.Found, got.Fence.Applied, err)
				}
			case "lookup":
				_, found, err := machine.LookupExecutionPin(pin)
				if err != nil || found {
					t.Fatalf("lookup over uncertified suffix: found=%t err=%v", found, err)
				}
			case "scan":
				page, err := machine.ScanActiveExecutionPins(executionpin.ID{1}, executionpin.PinID{}, 1, 1)
				rows := page.Records
				if err != nil || len(rows) != 0 {
					t.Fatalf("scan over uncertified suffix: rows=%d err=%v", len(rows), err)
				}
			}
			if afterGroup := group.Stats(); afterGroup != beforeGroup {
				t.Fatalf("read touched the checkpoint group: before=%+v after=%+v", beforeGroup, afterGroup)
			}
			after := machine.Published()
			if machine.poison.Load() != nil || machine.applyCut.Len() != 0 ||
				after.Applied != before.Applied || after.DataChainDigest != before.DataChainDigest ||
				after.ReplicaSetVersion != before.ReplicaSetVersion || !proto.Equal(after.ConfState, before.ConfState) {
				t.Fatalf("read changed logical publication, retained leases, or poisoned machine: before=%+v after=%+v cut=%d poison=%v", before, after, machine.applyCut.Len(), machine.poisonError())
			}
			// Later pin work still applies. This group seals no request, so
			// the Acquire is refused and leaves no pin.
			binding := executionPinTestBinding()
			pinID, err := executionpin.DerivePinID(binding)
			if err != nil {
				t.Fatal(err)
			}
			acquire := executionPinCommand(fixture.binding, id128(0xd0), 2, 2, executionpin.Command{
				Operation: executionpin.OperationAcquire, Binding: binding, PinID: pinID,
				AuthorityNode: executionpin.ID(id128(0xd0)), AuthorityGeneration: 7,
				NextController: executionpin.ID(id128(0xe0)), NextControllerEpoch: 1, NextLeaseExpiry: 97,
			})
			if _, err = machine.ApplyNormal(normalMeta(3), acquire); err != nil {
				t.Fatal(err)
			}
			if outer, _ := openExecutionPinProof(t, machine, acquire); outer.ResultCode != ResultIndexConflict {
				t.Fatalf("acquire without a sealed request = %d", outer.ResultCode)
			}
			got, err := machine.ExecutionPinRead(pinID, machine.Published().Applied)
			if err != nil || got.Found || got.Fence.Applied != 3 {
				t.Fatalf("pin read after uncertified read: found=%t applied=%d err=%v", got.Found, got.Fence.Applied, err)
			}
		})
	}
}

func TestExecutionPinReadCutOnlyLeasesSystemRelation(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	machine := fixture.machine
	machine.mu.Lock()
	defer machine.mu.Unlock()
	check := func() {
		snapshot, err := machine.executionPinReadCutLocked()
		if err != nil || snapshot == nil || machine.applyCut.Len() != 1 {
			panic("invalid system-only read cut")
		}
		for _, relation := range machine.relations {
			if _, found := machine.applyCut.CollectionHandle(relation.target.Collection); found {
				panic("pin read leased an unrelated relation")
			}
		}
		if err := machine.applyCut.Close(); err != nil {
			panic(err)
		}
	}
	check() // Warm the fixed reusable snapshot storage, including checkpoint pressure.
	if allocations := testing.AllocsPerRun(100, check); allocations != 0 {
		t.Fatalf("system-only pin read cut allocated %g times", allocations)
	}
}
