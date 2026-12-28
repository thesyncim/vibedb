package durable

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestEffectiveRecoveryFloorIncludesExactRootBanksAndReaders(t *testing.T) {
	leases, err := storeio.NewGenerationLeases(storeio.GenerationLeaseOptions{MaxLeases: 2})
	if err != nil {
		t.Fatal(err)
	}
	collection := &Table{
		tableResources: tableResources{
			leases:     leases,
			readEpochs: storeio.NewReadEpochs(),
		},
	}
	if err := collection.installExactRootRecoveryFloor(5); err != nil {
		t.Fatal(err)
	}
	if got := collection.effectiveRecoveryFloor(12); got != 5 {
		t.Fatalf("exact-root floor = %d, want 5", got)
	}
	if err := collection.installExactRootRecoveryFloor(4); err == nil {
		t.Fatal("accepted exact-root floor regression")
	}
	if err := collection.installExactRootRecoveryFloor(7); err != nil {
		t.Fatal(err)
	}
	if got := collection.effectiveRecoveryFloor(12); got != 7 {
		t.Fatalf("advanced exact-root floor = %d, want 7", got)
	}
	lease, err := leases.Acquire(3)
	if err != nil {
		t.Fatal(err)
	}
	if got := collection.effectiveRecoveryFloor(12); got != 3 {
		t.Fatalf("snapshot floor = %d, want 3", got)
	}
	lease.Release()
	epoch, ok := collection.readEpochs.Enter(4)
	if !ok {
		t.Fatal("failed to enter direct-read epoch")
	}
	if got := collection.effectiveRecoveryFloor(12); got != 4 {
		t.Fatalf("direct-read floor = %d, want 4", got)
	}
	epoch.Exit()
	collection.clearExactRootRecoveryFloor()
	if got := collection.effectiveRecoveryFloor(12); got != 12 {
		t.Fatalf("ordinary floor = %d, want 12", got)
	}
	if !collection.exactRootTailReclaimEnabled() {
		t.Fatal("ordinary store without exact-root floor should allow tail reclaim")
	}
	if got, ok := collection.safeTruncateFileEnd(4 << 20); !ok || got != 4<<20 {
		t.Fatalf("ordinary safeTruncateFileEnd = (%d, %v), want (4MiB, true)", got, ok)
	}

	// Installing only a generation floor without a protected FileEnd must fail
	// closed for both tail trimming and ftruncate.
	if err := collection.installExactRootRecoveryFloor(9); err != nil {
		t.Fatal(err)
	}
	if collection.exactRootTailReclaimEnabled() {
		t.Fatal("exact-root floor without protected FileEnd must fail closed")
	}
	if _, ok := collection.safeTruncateFileEnd(4 << 20); ok {
		t.Fatal("safeTruncateFileEnd succeeded without protected FileEnd")
	}

	// Installing floor + MaxFileEnd enables safe truncation down to max(maxDurable, protected).
	if err := collection.installExactRootRecoveryFloorAndFileEnd(9, 10<<20); err != nil {
		t.Fatal(err)
	}
	if !collection.exactRootTailReclaimEnabled() {
		t.Fatal("exact-root floor with protected FileEnd should enable tail reclaim")
	}
	if got, ok := collection.safeTruncateFileEnd(2 << 20); !ok || got != 10<<20 {
		t.Fatalf("safeTruncateFileEnd below protected = (%d, %v), want (10MiB, true)", got, ok)
	}
	if got, ok := collection.safeTruncateFileEnd(12 << 20); !ok || got != 12<<20 {
		t.Fatalf("safeTruncateFileEnd above protected = (%d, %v), want (12MiB, true)", got, ok)
	}
	// Regression on generation floor must still be rejected without lowering protection.
	if err := collection.installExactRootRecoveryFloorAndFileEnd(8, 1<<20); err == nil {
		t.Fatal("accepted exact-root floor regression with FileEnd")
	}
	if got, ok := collection.safeTruncateFileEnd(2 << 20); !ok || got != 10<<20 {
		t.Fatalf("failed regression mutated protected FileEnd: (%d, %v)", got, ok)
	}
	// Advancing floor allows lowering protected FileEnd once old roots are retired.
	if err := collection.installExactRootRecoveryFloorAndFileEnd(11, 2<<20); err != nil {
		t.Fatal(err)
	}
	if got, ok := collection.safeTruncateFileEnd(2 << 20); !ok || got != 2<<20 {
		t.Fatalf("advanced safeTruncateFileEnd = (%d, %v), want (2MiB, true)", got, ok)
	}
	collection.clearExactRootRecoveryFloor()
	if collection.exactRootProtectedFileEnd.Load() != 0 {
		t.Fatal("clearExactRootRecoveryFloor did not clear protected FileEnd")
	}
}

func TestPrimaryEpochReusesOverlayOnlyAfterReadersLeave(t *testing.T) {
	leases, err := storeio.NewGenerationLeases(storeio.GenerationLeaseOptions{MaxLeases: 1})
	if err != nil {
		t.Fatal(err)
	}
	c := &Table{tableResources: tableResources{leases: leases, readEpochs: storeio.NewReadEpochs()}}
	state := new(fileStoreState)
	state.root.Generation = 12
	c.visibleState.Store(state)
	if err := c.installExactRootRecoveryFloor(5); err != nil {
		t.Fatal(err)
	}
	old := newPrimaryExactEpoch(1)
	old.ensureOverlayLocked()
	old.baseGen = 6
	c.primaryEpochRetired = []retiredPrimaryExactEpoch{{epoch: old, gen: 10}}
	lease, err := leases.Acquire(7)
	if err != nil {
		t.Fatal(err)
	}
	c.recyclePrimaryExactEpochsLocked()
	if old.baseGen != 6 {
		t.Fatal("snapshot lost its resident index")
	}
	reader, ok := c.readEpochs.Enter(9)
	if !ok {
		t.Fatal("enter read epoch")
	}
	lease.Release()
	c.recyclePrimaryExactEpochsLocked()
	if old.baseGen != 6 {
		t.Fatal("recycled during direct read")
	}
	reader.Exit()
	if got := c.takePrimaryExactEpochLocked(1); got != old || got.baseGen != 0 || !got.overlayAllocated() {
		t.Fatal("expected a reset epoch with warm overlay")
	}
	if got := c.effectiveRecoveryFloor(12); got != 5 {
		t.Fatalf("disk reclaim floor advanced to %d", got)
	}
}
