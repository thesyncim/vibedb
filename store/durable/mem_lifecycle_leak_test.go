package durable

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/storemem"
)

// ownProcess runs the test again in a process of its own, where no other test
// maps or frees memory. It reports whether this is that process.
func ownProcess(t *testing.T) bool {
	t.Helper()
	const env = "VIBEDB_TEST_OWN_PROCESS"
	if os.Getenv(env) == t.Name() {
		return true
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), env+"="+t.Name())
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	return false
}

func TestMemLifecycleCreatePutUpdateQueryFlushReopenClose(t *testing.T) {
	if !ownProcess(t) {
		return
	}
	if err := storeio.DrainPooledArenas(); err != nil {
		t.Fatalf("initial DrainPooledArenas: %v", err)
	}
	defer func() { _ = storeio.DrainPooledArenas() }()

	disable := memlife.EnableDebugTracking()
	defer disable()
	before := memlife.Snapshot()

	path := filepath.Join(t.TempDir(), "memlife.db")
	opts := testFileStoreOptions()
	opts.Durability = DurabilityBufferedVisible
	opts.ResidentBytes = 4 << 20 // Exercise the pooled-arena tier (>= 3 MiB).

	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	tbl, err := Create(f, opts)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	for i := range 64 {
		key := []byte(fmt.Sprintf("k-%04d", i))
		val := []byte(fmt.Sprintf(`{"id":%d,"state":"new"}`, i))
		if _, err := tbl.Put(key, val); err != nil {
			t.Fatalf("Put(%s): %v", key, err)
		}
	}
	for i := range 32 {
		key := []byte(fmt.Sprintf("k-%04d", i))
		val := []byte(fmt.Sprintf(`{"id":%d,"state":"updated"}`, i))
		if _, err := tbl.Put(key, val); err != nil {
			t.Fatalf("Update(%s): %v", key, err)
		}
	}

	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	got, found, err := snap.AppendRaw(nil, []byte("k-0005"))
	if err != nil || !found || string(got) != `{"id":5,"state":"updated"}` {
		_ = snap.Close()
		_ = tbl.Close()
		t.Fatalf("snapshot read = (%q, %v, %v)", got, found, err)
	}
	// Active snapshot must block Close cleanly without losing resource tracking.
	if err := tbl.Close(); !errors.Is(err, storeio.ErrLeasesActive) {
		_ = snap.Close()
		_ = tbl.Close()
		t.Fatalf("Close with active snapshot = %v, want ErrLeasesActive", err)
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("snap.Close: %v", err)
	}
	if err := tbl.Flush(); err != nil && !errors.Is(err, ErrClosed) {
		t.Fatalf("Flush: %v", err)
	}
	if err := tbl.Close(); err != nil {
		t.Fatalf("Close retry: %v", err)
	}
	// Repeated Close stays idempotent.
	if err := tbl.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	// Reopen, read, expire (delete), flush, and close.
	rf, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer rf.Close()

	reopened, err := Open(rf, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	snap2, err := reopened.Snapshot()
	if err != nil {
		_ = reopened.Close()
		t.Fatalf("reopened.Snapshot: %v", err)
	}
	got2, found2, err := snap2.AppendRaw(nil, []byte("k-0005"))
	if err != nil || !found2 || string(got2) != `{"id":5,"state":"updated"}` {
		_ = snap2.Close()
		_ = reopened.Close()
		t.Fatalf("reopened read = (%q, %v, %v)", got2, found2, err)
	}
	if err := snap2.Close(); err != nil {
		t.Fatalf("snap2.Close: %v", err)
	}
	for i := range 32 {
		key := []byte(fmt.Sprintf("k-%04d", i))
		if _, err := reopened.Delete(key); err != nil {
			_ = reopened.Close()
			t.Fatalf("Delete(%s): %v", key, err)
		}
	}
	if err := reopened.Flush(); err != nil {
		_ = reopened.Close()
		t.Fatalf("reopened.Flush: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("reopened.Close: %v", err)
	}

	if err := storeio.DrainPooledArenas(); err != nil {
		t.Fatalf("final DrainPooledArenas: %v", err)
	}
	memlife.AssertDeltaZero(t, before, memlife.TagStoreMem, memlife.TagStoreIOArena, memlife.TagScratchLease)
	if got := storemem.MappedBytes(); got != 0 {
		t.Fatalf("storemem.MappedBytes() = %d, want 0", got)
	}
	if got := storeio.ArenaMappedBytes(); got != 0 {
		t.Fatalf("storeio.ArenaMappedBytes() = %d, want 0", got)
	}
}

func TestMemLifecycleCloseDiscardAndErrorPaths(t *testing.T) {
	if !ownProcess(t) {
		return
	}
	if err := storeio.DrainPooledArenas(); err != nil {
		t.Fatalf("initial DrainPooledArenas: %v", err)
	}
	defer func() { _ = storeio.DrainPooledArenas() }()

	disable := memlife.EnableDebugTracking()
	defer disable()
	before := memlife.Snapshot()

	// 1. CloseDiscard path with active-snapshot rejection + retry.
	path := filepath.Join(t.TempDir(), "discard.db")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	opts := testFileStoreOptions()
	opts.Durability = DurabilityBufferedVisible
	opts.ResidentBytes = 4 << 20
	tbl, err := Create(f, opts)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := tbl.Put([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if err := tbl.CloseDiscard(); !errors.Is(err, storeio.ErrLeasesActive) {
		_ = snap.Close()
		_ = tbl.CloseDiscard()
		t.Fatalf("CloseDiscard with active snapshot = %v, want ErrLeasesActive", err)
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("snap.Close: %v", err)
	}
	if err := tbl.CloseDiscard(); err != nil {
		t.Fatalf("CloseDiscard retry: %v", err)
	}
	if err := tbl.CloseDiscard(); err != nil {
		t.Fatalf("second CloseDiscard: %v", err)
	}

	// 2. Error unwind path on corrupt file Open.
	corruptPath := filepath.Join(t.TempDir(), "corrupt.db")
	if err := os.WriteFile(corruptPath, []byte("not-a-valid-vibedb-file"), 0o600); err != nil {
		t.Fatal(err)
	}
	cf, err := os.OpenFile(corruptPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer cf.Close()
	if bad, err := Open(cf, opts); err == nil {
		_ = bad.Close()
		t.Fatal("Open on corrupt file succeeded unexpectedly")
	}

	if err := storeio.DrainPooledArenas(); err != nil {
		t.Fatalf("final DrainPooledArenas: %v", err)
	}
	memlife.AssertDeltaZero(t, before, memlife.TagStoreMem, memlife.TagStoreIOArena, memlife.TagScratchLease)
	if got := storemem.MappedBytes(); got != 0 {
		t.Fatalf("storemem.MappedBytes() = %d, want 0", got)
	}
	if got := storeio.ArenaMappedBytes(); got != 0 {
		t.Fatalf("storeio.ArenaMappedBytes() = %d, want 0", got)
	}
}

func TestCowBranchArenaTwoSidedCoalesce(t *testing.T) {
	s := NewCowBranchStore()
	if err := s.CreateBranch(1); err != nil {
		t.Fatal(err)
	}
	// Allocate 4 distinct leaves laid out contiguously: [A][B][C][D].
	leaves := []struct {
		id uint64
		p  []byte
	}{
		{1, []byte("aaaaaaaa")},
		{2, []byte("bbbbbbbb")},
		{3, []byte("cccccccc")},
		{4, []byte("dddddddd")},
	}
	for _, lf := range leaves {
		if _, _, err := s.PutLeaf(1, lf.id, lf.p); err != nil {
			t.Fatalf("PutLeaf(%d): %v", lf.id, err)
		}
	}
	// Free A (left) and C (right), leaving B (middle) and D (tail) live.
	if _, err := s.DeleteLeaf(1, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DeleteLeaf(1, 3); err != nil {
		t.Fatal(err)
	}
	// Free B (bridges A and C) — must coalesce into a single free span.
	if _, err := s.DeleteLeaf(1, 2); err != nil {
		t.Fatal(err)
	}
	if got := len(s.freeSpans); got != 1 {
		t.Fatalf("len(freeSpans) after bridging free = %d, want 1 (%+v)", got, s.freeSpans)
	}
	// Free D (tail) — must trim the entire payload arena back to 0 bytes.
	if _, err := s.DeleteLeaf(1, 4); err != nil {
		t.Fatal(err)
	}
	if st := s.Stats(); st.ArenaBytes != 0 || st.UniquePayloadBytes != 0 || st.LiveLeaves != 0 {
		t.Fatalf("Stats after deleting all leaves = %+v, want all zero", st)
	}
	if len(s.freeSpans) != 0 {
		t.Fatalf("len(freeSpans) after full delete = %d, want 0", len(s.freeSpans))
	}
}
