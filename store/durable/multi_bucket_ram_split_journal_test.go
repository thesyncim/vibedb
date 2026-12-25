package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/store"
)

// A batch that splits leaves in RAM names the generation after the root it was
// planned from. Reserving journal room for that batch can checkpoint, which
// moves the root and rebases the journal past the planned generation. This
// fills the journal to its last sectors before every splitting batch, then
// closes and reopens the table to check the flushed split leaves too.
func TestMultiBucketRAMSplitAtJournalCapacity(t *testing.T) {
	prev := pageio.DefaultWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	path := filepath.Join(t.TempDir(), "ram_split_capacity.db")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{
		Durability:      DurabilitySync,
		RecoveryJournal: true,
		Indexes:         []store.IndexDefinition{{Name: "by_grp", Paths: []string{"/grp"}}},
	}
	tbl, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	defer func() {
		if tbl != nil {
			_ = tbl.Close()
		}
	}()

	const lanes, laneSpan = 6, int64(1) << 20
	var next [lanes]int64
	total := uint64(0)
	entries := make([]TypedInsertEntry, 0, 512)
	insert := func(lane0, laneN, each int) {
		t.Helper()
		before := tbl.Generation()
		entries = entries[:0]
		for lane := lane0; lane < lane0+laneN; lane++ {
			for range each {
				next[lane]++
				id := int64(lane)*laneSpan + next[lane]
				entries = append(entries, TypedInsertEntry{
					Key:    orderedkey.AppendInt64Ascending(nil, id),
					Doc:    fmt.Appendf(nil, `{"grp":%d,"id":%d}`, id%64+1, id),
					Before: before,
				})
			}
		}
		pub, errs := make([]bool, len(entries)), make([]error, len(entries))
		tbl.SubmitTypedInsertBatch(entries, pub, errs)
		for i := range entries {
			if !pub[i] || errs[i] != nil {
				t.Fatalf("after %d rows: published=%v err=%v", total, pub[i], errs[i])
			}
		}
		total += uint64(len(entries))
	}
	for lane := range lanes {
		for range 5 {
			insert(lane, 1, 200)
		}
	}
	const each = 200
	for round := range 12 {
		// Refill a leaf no insert below touches.
		key := orderedkey.AppendInt64Ascending(nil, 1)
		for n := 0; tbl.journal.Cursor()+16<<10 < tbl.journal.MaxCapacity(); n++ {
			if _, err := tbl.Put(key, fmt.Appendf(nil, `{"grp":1,"id":1,"n":%d}`, n)); err != nil {
				t.Fatal(err)
			}
			if n > 20000 {
				t.Fatal("journal never filled")
			}
		}
		insert(1+round%(lanes-2), 2, each)
	}
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}
	tbl = nil
	f, err = os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if tbl, err = Open(f, opts); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	if got, want := snap.state.root.DocumentCount, total; got != want {
		t.Fatalf("documents after reopen = %d, want %d", got, want)
	}
}

// Leaves of several tablets can split in RAM between two checkpoints. Each
// tablet is flushed by its own commit, and the rows must survive a reopen.
func TestMultiBucketRAMSplitSpansTablets(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ram_split_tablets.db")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{
		Durability:      DurabilitySync,
		RecoveryJournal: true,
		Indexes:         []store.IndexDefinition{{Name: "by_grp", Paths: []string{"/grp"}}},
	}
	tbl, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	defer func() {
		if tbl != nil {
			_ = tbl.Close()
		}
	}()

	const lanes, laneSpan = 8, int64(1) << 20
	var next [lanes]int64
	total := 0
	insert := func(each int) {
		t.Helper()
		var entries []TypedInsertEntry
		before := tbl.Generation()
		for lane := range lanes {
			for range each {
				next[lane]++
				id := int64(lane)*laneSpan + next[lane]
				entries = append(entries, TypedInsertEntry{
					Key:    orderedkey.AppendInt64Ascending(nil, id),
					Doc:    fmt.Appendf(nil, `{"grp":%d,"id":%d}`, id%64+1, id),
					Before: before,
				})
			}
		}
		pub, errs := make([]bool, len(entries)), make([]error, len(entries))
		tbl.SubmitTypedInsertBatch(entries, pub, errs)
		for i := range entries {
			if !pub[i] || errs[i] != nil {
				t.Fatalf("after %d rows: published=%v err=%v", total, pub[i], errs[i])
			}
		}
		total += len(entries)
	}
	for range 40 {
		insert(30)
	}

	// Move the upper lanes into a second tablet, as a full tablet would.
	func() {
		tbl.writer.Lock()
		defer tbl.writer.Unlock()
		if err := tbl.checkpointBufferedLocked(); err != nil {
			t.Fatal(err)
		}
		state, key := tbl.state.Load(), orderedkey.AppendInt64Ascending(nil, 1)
		route, err := tbl.currentPrimaryResidentRoute(state, key)
		if err != nil {
			t.Fatal(err)
		}
		var at filePrimaryMutationPath
		if err := tbl.acquirePrimaryRoutingPath(&at, state, key, route); err != nil {
			t.Fatal(err)
		}
		defer at.Release()
		leaves, err := tbl.enumeratePathTabletLeaves(&at)
		if err != nil {
			t.Fatal(err)
		}
		if err := tbl.structuralSplitPrimaryMacroTablet(state, &at, leaves); err != nil {
			t.Fatal(err)
		}
	}()

	tablets := 0
	for range 200 {
		insert(30)
		tablets = max(tablets, len(tbl.primaryUnifiedOverlay.ramSplits))
	}
	if tablets < 2 {
		t.Fatalf("at most %d tablets split in RAM at once, want 2", tablets)
	}

	check := func() {
		t.Helper()
		snap, err := tbl.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snap.Close()
		if got := snap.state.root.DocumentCount; got != uint64(total) {
			t.Fatalf("documents = %d, want %d", got, total)
		}
		for lane := range lanes {
			for n := int64(1); n <= next[lane]; n++ {
				id := int64(lane)*laneSpan + n
				want := fmt.Sprintf(`{"grp":%d,"id":%d}`, id%64+1, id)
				got, ok, err := tbl.AppendRaw(nil, orderedkey.AppendInt64Ascending(nil, id))
				if err != nil || !ok || string(got) != want {
					t.Fatalf("row %d = %q, %v, %v; want %q", id, got, ok, err, want)
				}
			}
		}
	}
	check()
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}
	tbl = nil
	if f, err = os.OpenFile(path, os.O_RDWR, 0o600); err != nil {
		t.Fatal(err)
	}
	if tbl, err = Open(f, opts); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	check()
}
