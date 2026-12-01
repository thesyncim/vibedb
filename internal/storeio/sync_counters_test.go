package storeio

import (
	"os"
	"testing"
)

// TestSyncCountersCountEveryDurableSyncByRole pins the exact per-role counts
// of the portable Device and the recovery journal: one data barrier only when
// a commit carries data pages, one root sync per commit, one record sync per
// journal Sync, and one header sync per recycle that rewrites the header.
func TestSyncCountersCountEveryDurableSyncByRole(t *testing.T) {
	var counters SyncCounters
	file, err := os.CreateTemp(t.TempDir(), "sync-counters")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	pageSize := os.Getpagesize()
	device, err := OpenDevice(file, DeviceOptions{
		Backend: BackendPortable, BufferCount: 2, BufferSize: pageSize,
		SyncCounters: &counters,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer device.Close()
	copy(deviceBuffer(t, device, 0), "page")
	copy(deviceBuffer(t, device, 1), "root")
	page := Write{Offset: int64(pageSize), Length: 4, Buffer: 0}
	root := Write{Offset: 0, Length: 4, Buffer: 1}
	if err := device.Commit([]Write{page}, root); err != nil {
		t.Fatal(err)
	}
	if got, want := counters.Snapshot(), (SyncCounts{DataBarriers: 1, RootSyncs: 1}); got != want {
		t.Fatalf("data commit counts = %+v, want %+v", got, want)
	}
	if err := device.Commit(nil, root); err != nil {
		t.Fatal(err)
	}
	if got, want := counters.Snapshot(), (SyncCounts{DataBarriers: 1, RootSyncs: 2}); got != want {
		t.Fatalf("root-only commit counts = %+v, want %+v", got, want)
	}

	rj, _ := createTestJournal(t, 2<<20)
	defer rj.Close()
	rj.SetSyncCounters(&counters)
	if _, err := rj.Append(1, 2, []byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := rj.Sync(false); err != nil {
		t.Fatal(err)
	}
	if err := rj.Recycle(2, false); err != nil {
		t.Fatal(err)
	}
	// An empty journal already at the requested base writes no header.
	if err := rj.Recycle(2, false); err != nil {
		t.Fatal(err)
	}
	want := SyncCounts{DataBarriers: 1, RootSyncs: 2, JournalSyncs: 1, JournalHeaderSyncs: 1}
	if got := counters.Snapshot(); got != want {
		t.Fatalf("journal counts = %+v, want %+v", got, want)
	}
	var disabled *SyncCounters
	if got := disabled.Snapshot(); got != (SyncCounts{}) {
		t.Fatalf("nil counters snapshot = %+v", got)
	}
}
