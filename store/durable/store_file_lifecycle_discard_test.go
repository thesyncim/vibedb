package durable

import (
	"errors"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestCloseDiscardNil(t *testing.T) {
	var table *Table
	if err := table.CloseDiscard(); err != nil {
		t.Fatalf("nil CloseDiscard = %v, want nil", err)
	}
}

func TestCloseDiscardRejectsActiveSnapshotAndRetriesCleanly(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "close-discard-lease-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	table, err := Create(file, testFileStoreOptions())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := table.Put([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatal(err)
	}
	snap, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}

	err = table.CloseDiscard()
	if !errors.Is(err, storeio.ErrLeasesActive) {
		_ = snap.Close()
		_ = table.CloseDiscard()
		t.Fatalf("CloseDiscard with active snapshot = %v, want ErrLeasesActive", err)
	}
	if table.CloseCompleted() {
		_ = snap.Close()
		t.Fatal("CloseDiscard completed while snapshot lease was active")
	}
	if table.closePhase != closePhaseOpen {
		_ = snap.Close()
		t.Fatalf("CloseDiscard advanced closePhase to %d while lease active", table.closePhase)
	}

	// Snapshot remains readable until released.
	got, found, err := snap.AppendRaw(nil, []byte("k1"))
	if err != nil || !found || string(got) != `{"v":1}` {
		_ = snap.Close()
		t.Fatalf("snapshot read after blocked CloseDiscard = (%q, %v, %v)", got, found, err)
	}

	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	if err := table.CloseDiscard(); err != nil {
		t.Fatalf("retry CloseDiscard after snapshot release = %v", err)
	}
	if !table.CloseCompleted() || table.closePhase != closePhaseUnlocked {
		t.Fatalf("completed CloseDiscard state = completed %v phase %d",
			table.CloseCompleted(), table.closePhase)
	}
	// Idempotent after completion.
	if err := table.CloseDiscard(); err != nil {
		t.Fatalf("repeated CloseDiscard = %v, want nil", err)
	}
	if err := table.Close(); err != nil {
		t.Fatalf("Close after CloseDiscard = %v, want nil", err)
	}
}

func TestCloseDiscardSkipsPersistenceAndReleasesResources(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "close-discard-dirty-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	opts := testFileStoreOptions()
	opts.Durability = DurabilityBufferedVisible
	table, err := Create(file, opts)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := table.Put([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := table.Put([]byte("k2"), []byte(`{"v":2}`)); err != nil {
		t.Fatal(err)
	}

	if err := table.CloseDiscard(); err != nil {
		t.Fatalf("CloseDiscard on dirty table = %v", err)
	}
	if !table.CloseCompleted() || table.closePhase != closePhaseUnlocked {
		t.Fatalf("CloseDiscard state = completed %v phase %d",
			table.CloseCompleted(), table.closePhase)
	}
	if table.writerLocked {
		t.Fatal("CloseDiscard left writer lock held")
	}

	// Verify dirty buffered rows were NOT flushed to disk by CloseDiscard.
	reopenFile, err := os.OpenFile(file.Name(), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer reopenFile.Close()
	reopened, err := Open(reopenFile, opts)
	if err != nil {
		t.Fatalf("reopen after CloseDiscard = %v", err)
	}
	defer reopened.Close()
	if _, found, err := reopened.AppendRaw(nil, []byte("k1")); err != nil || found {
		t.Fatalf("reopened Get(k1) = (found=%v, err=%v), want not found (dirty writes discarded)", found, err)
	}
}

func TestCloseDiscardRejectsActiveCheckpointGroupOwner(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "close-discard-group-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	table, err := Create(file, testFileStoreOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		table.checkpointGroup.Store(nil)
		_ = table.Close()
	}()
	table.checkpointGroup.Store(new(CheckpointGroup))

	if err := table.CloseDiscard(); !errors.Is(err, ErrCheckpointGroupOwned) {
		t.Fatalf("CloseDiscard on active checkpoint group owner = %v, want ErrCheckpointGroupOwned", err)
	}
	if table.CloseCompleted() {
		t.Fatal("CloseDiscard completed on active checkpoint group owner")
	}
}

func TestCloseDiscardFallsBackToCloseForRetiredCheckpointGroup(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "close-discard-retired-group-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	table, err := Create(file, testFileStoreOptions())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := table.Put([]byte("persisted"), []byte(`{"ok":true}`)); err != nil {
		t.Fatal(err)
	}
	table.checkpointGroupRetired.Store(true)

	if err := table.CloseDiscard(); err != nil {
		t.Fatalf("CloseDiscard on retired checkpoint group = %v", err)
	}
	if !table.CloseCompleted() || table.closePhase != closePhaseUnlocked {
		t.Fatalf("state = completed %v phase %d", table.CloseCompleted(), table.closePhase)
	}

	// Reopening confirms normal Close persistence ran for retired group member.
	reopenFile, err := os.OpenFile(file.Name(), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer reopenFile.Close()
	reopened, err := Open(reopenFile, testFileStoreOptions())
	if err != nil {
		t.Fatalf("reopen after retired-group fallback = %v", err)
	}
	defer reopened.Close()
	got, found, err := reopened.AppendRaw(nil, []byte("persisted"))
	if err != nil || !found || string(got) != `{"ok":true}` {
		t.Fatalf("reopened Get = (%q, %v, %v), want persisted row", got, found, err)
	}
}
