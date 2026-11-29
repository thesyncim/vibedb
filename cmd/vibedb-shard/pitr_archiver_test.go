package main

import (
	"context"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/pitr"
	"github.com/thesyncim/vibejson"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type mockPITRWALSource struct {
	mu      sync.Mutex
	first   uint64
	entries []*raftpb.Entry
	commit  uint64
}

func (m *mockPITRWALSource) Append(data []byte, committed bool) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.first == 0 {
		m.first = 1
	}
	idx := uint64(len(m.entries) + 1)
	m.entries = append(m.entries, &raftpb.Entry{
		Term:  proto.Uint64(1),
		Index: proto.Uint64(idx),
		Type:  raftpb.EntryNormal.Enum(),
		Data:  append([]byte(nil), data...),
	})
	if committed {
		m.commit = idx
	}
	return idx
}

func (m *mockPITRWALSource) CompactTo(firstIdx uint64) {
	m.mu.Lock()
	m.first = firstIdx
	m.mu.Unlock()
}

func (m *mockPITRWALSource) CommitTo(idx uint64) {
	m.mu.Lock()
	m.commit = idx
	m.mu.Unlock()
}

func (m *mockPITRWALSource) FirstIndex() (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.first == 0 {
		return 1, nil
	}
	return m.first, nil
}

func (m *mockPITRWALSource) LogBounds() (uint64, uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return uint64(len(m.entries)), m.commit, nil
}

func (m *mockPITRWALSource) Entries(lo, hi, _ uint64) ([]*raftpb.Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	first := m.first
	if first == 0 {
		first = 1
	}
	if lo < first {
		return nil, errors.New("raft: requested index is unavailable due to compaction")
	}
	if lo < 1 || lo >= hi || int(lo) > len(m.entries) {
		return nil, nil
	}
	end := int(hi) - 1
	if end > len(m.entries) {
		end = len(m.entries)
	}
	out := make([]*raftpb.Entry, 0, end-int(lo)+1)
	for i := int(lo) - 1; i < end; i++ {
		out = append(out, m.entries[i])
	}
	return out, nil
}

func TestPITRFlagsDisabledAndValidation(t *testing.T) {
	fs := flag.NewFlagSet("test-disabled", flag.ContinueOnError)
	b := registerPITRFlags(fs)
	if err := fs.Parse(nil); err != nil {
		t.Fatalf("Parse(nil): %v", err)
	}
	cfg, err := b.config()
	if err != nil {
		t.Fatalf("config(): %v", err)
	}
	if cfg != nil {
		t.Fatalf("expected nil config when disabled, got %+v", cfg)
	}

	// Mutually exclusive flags must fail.
	fs2 := flag.NewFlagSet("test-conflict", flag.ContinueOnError)
	b2 := registerPITRFlags(fs2)
	if err := fs2.Parse([]string{"-pitr-archive-dir", "/tmp/a", "-pitr-s3-bucket", "my-bucket"}); err != nil {
		t.Fatalf("Parse(conflict): %v", err)
	}
	if _, err := b2.config(); err == nil {
		t.Fatal("expected error for mutually exclusive dir and s3 bucket")
	}

	// Non-positive interval must fail.
	fs3 := flag.NewFlagSet("test-interval", flag.ContinueOnError)
	b3 := registerPITRFlags(fs3)
	if err := fs3.Parse([]string{"-pitr-archive-dir", "/tmp/a", "-pitr-interval", "0s"}); err != nil {
		t.Fatalf("Parse(interval): %v", err)
	}
	if _, err := b3.config(); err == nil {
		t.Fatal("expected error for zero pitr-interval")
	}
}

func TestPITRShardArchiverContinuousWALAndShutdownFlush(t *testing.T) {
	ctx := context.Background()
	archiveDir := t.TempDir()
	wal := &mockPITRWALSource{}

	var mu sync.Mutex
	curTime := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return curTime
	}
	advance := func(d time.Duration) time.Time {
		mu.Lock()
		defer mu.Unlock()
		curTime = curTime.Add(d)
		return curTime
	}

	// Start archiver with fast background ticker.
	runCtx, cancel := context.WithCancel(ctx)
	archiver, err := newPITRShardArchiver(runCtx, rf3PITRConfig{
		Store:             pitr.StoreConfig{ArchiveDir: archiveDir},
		Interval:          15 * time.Millisecond,
		MaxSegmentRecords: 2,
		NodeID:            "node-1",
		Now:               nowFn,
	}, []pitrGroupSource{{Name: "users/s0/gen-1", Log: wal}})
	if err != nil {
		t.Fatalf("newPITRShardArchiver: %v", err)
	}
	archiver.Start(runCtx)

	// Commit 2 entries at T1 (good writes).
	t1 := advance(10 * time.Second)
	wal.Append([]byte("good-mutation-1"), true)
	wal.Append([]byte("good-mutation-2"), true)

	// Wait for background ticker to archive at least 2 records.
	store, err := pitr.NewFileStore(archiveDir)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st, err := pitr.InspectArchive(ctx, store)
		if err == nil && st.LatestLSN >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Append a 3rd committed entry at T2 (bad write) and immediately simulate SIGTERM
	// via context cancel + Close(flushCtx) to verify shutdown flush captures it cleanly.
	advance(20 * time.Second)
	wal.Append([]byte("BAD-MUTATION-AT-T2"), true)
	cancel()

	flushCtx, cancelFlush := context.WithTimeout(ctx, 5*time.Second)
	defer cancelFlush()
	if err := archiver.Close(flushCtx); err != nil {
		t.Fatalf("archiver.Close: %v", err)
	}

	// Verify full archive chain after shutdown flush.
	status, err := pitr.InspectArchive(ctx, store)
	if err != nil {
		t.Fatalf("InspectArchive after shutdown flush: %v", err)
	}
	if !status.ChainVerified || status.BackupCount != 1 || status.LatestLSN != 3 || status.TotalRecords != 3 {
		t.Fatalf("unexpected archive status: %+v", status)
	}

	// Restore to T1+1s (before bad write at T2): MUST contain only LSN 1..2!
	outDir := filepath.Join(t.TempDir(), "restore-t1")
	res, err := pitr.RestoreToDir(ctx, store, pitr.TargetTime(t1.Add(time.Second).UnixNano()), outDir)
	if err != nil {
		t.Fatalf("RestoreToDir(T1): %v", err)
	}
	if res.Recovery.RecoveredLSN != 2 || res.Recovery.RecordsReplayed != 2 {
		t.Fatalf("expected RecoveredLSN=2 RecordsReplayed=2, got %+v", res.Recovery)
	}
	rawState, err := os.ReadFile(res.StatePath)
	if err != nil {
		t.Fatalf("read state.vibejson: %v", err)
	}
	var stateDoc pitr.RestoredState
	if err := vibejson.Unmarshal(rawState, &stateDoc); err != nil {
		t.Fatalf("unmarshal state.vibejson: %v", err)
	}
	if len(stateDoc.Entries) != 2 {
		t.Fatalf("expected 2 entries at T1, got %d: %+v", len(stateDoc.Entries), stateDoc.Entries)
	}
	for _, e := range stateDoc.Entries {
		if e.Value == "BAD-MUTATION-AT-T2" {
			t.Fatalf("bad T2 mutation leaked into T1 restore: %+v", e)
		}
	}

	// Restart a second archiver against the same archive directory AND the same WAL
	// source (still holding entries 1..3), append entry 4, and verify zero duplicate
	// WAL entries are archived across restart!
	advance(10 * time.Second)
	wal.Append([]byte("post-restart-wal-4"), true)
	archiver2, err := newPITRShardArchiver(ctx, rf3PITRConfig{
		Store:             pitr.StoreConfig{ArchiveDir: archiveDir},
		Interval:          time.Hour,
		MaxSegmentRecords: 4,
		NodeID:            "node-1",
		Now:               nowFn,
	}, []pitrGroupSource{{Name: "users/s0/gen-1", Log: wal}})
	if err != nil {
		t.Fatalf("newPITRShardArchiver(restart): %v", err)
	}
	if err := archiver2.Close(ctx); err != nil {
		t.Fatalf("archiver2.Close: %v", err)
	}

	status2, err := pitr.InspectArchive(ctx, store)
	if err != nil {
		t.Fatalf("InspectArchive after restart: %v", err)
	}
	if !status2.ChainVerified || status2.LatestLSN != 4 || status2.TotalRecords != 4 {
		t.Fatalf("expected exactly 4 total records after WAL restart (no duplicates), got: %+v", status2)
	}

	// Simulate crash before meta/wal_cursors.vibejson was persisted: delete the cursor
	// object, append entry 5, restart with the SAME WAL source, and verify cursor
	// recovery from the last archived WAL segment still prevents duplicates!
	if err := store.Delete(ctx, pitrWALCursorObjectKey); err != nil {
		t.Fatalf("delete cursor file: %v", err)
	}
	advance(10 * time.Second)
	wal.Append([]byte("post-crash-wal-5"), true)
	archiver3, err := newPITRShardArchiver(ctx, rf3PITRConfig{
		Store:             pitr.StoreConfig{ArchiveDir: archiveDir},
		Interval:          time.Hour,
		MaxSegmentRecords: 4,
		NodeID:            "node-1",
		Now:               nowFn,
	}, []pitrGroupSource{{Name: "users/s0/gen-1", Log: wal}})
	if err != nil {
		t.Fatalf("newPITRShardArchiver(crash-restart): %v", err)
	}
	if err := archiver3.Close(ctx); err != nil {
		t.Fatalf("archiver3.Close: %v", err)
	}
	status3, err := pitr.InspectArchive(ctx, store)
	if err != nil {
		t.Fatalf("InspectArchive after crash-restart: %v", err)
	}
	if !status3.ChainVerified || status3.LatestLSN != 5 || status3.TotalRecords != 5 {
		t.Fatalf("expected exactly 5 total records after crash-restart (no duplicates), got: %+v", status3)
	}

	// Tamper with the last segment on disk and verify fail-closed detection.
	lastSeg := status3.Segments[len(status3.Segments)-1].Key
	segPath := filepath.Join(archiveDir, filepath.FromSlash(lastSeg))
	raw, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("read segment: %v", err)
	}
	raw[len(raw)-2] ^= 0x55
	if err := os.WriteFile(segPath, raw, 0o600); err != nil {
		t.Fatalf("write tampered segment: %v", err)
	}
	if _, err := pitr.InspectArchive(ctx, store); !errors.Is(err, pitr.ErrCorrupted) {
		t.Fatalf("expected ErrCorrupted on tampered segment, got %v", err)
	}
}

func TestPITRShardArchiverCompactionAndDynamicRegisterGroup(t *testing.T) {
	ctx := context.Background()
	store := pitr.NewMemoryStore()
	wal1 := &mockPITRWALSource{}
	wal1.Append([]byte("e1"), true)
	wal1.Append([]byte("e2"), true)

	archiver, err := newPITRShardArchiver(ctx, rf3PITRConfig{
		StoreOverride:     store,
		Interval:          time.Hour,
		MaxSegmentRecords: 8,
		NodeID:            "node-compact",
	}, []pitrGroupSource{{Name: "orders/s0/gen-1", Log: wal1}})
	if err != nil {
		t.Fatalf("newPITRShardArchiver: %v", err)
	}
	if n, err := archiver.Flush(ctx); err != nil || n != 2 {
		t.Fatalf("initial Flush: n=%d err=%v", n, err)
	}

	// Simulate Raft compaction skipping index 3..4 before next flush, with index 5 committed.
	wal1.Append([]byte("e3"), true)
	wal1.Append([]byte("e4"), true)
	wal1.Append([]byte("e5"), true)
	wal1.CompactTo(5)
	if n, err := archiver.Flush(ctx); err != nil || n != 1 {
		t.Fatalf("post-compaction Flush: want n=1 err=nil, got n=%d err=%v", n, err)
	}

	// Dynamically register a new group (e.g. after SIGHUP reload / split adoption).
	wal2 := &mockPITRWALSource{}
	wal2.Append([]byte("child-1"), true)
	archiver.RegisterGroup(pitrGroupSource{Name: "orders/s1/gen-2", Log: wal2})
	if err := archiver.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	status, err := pitr.InspectArchive(ctx, store)
	if err != nil {
		t.Fatalf("InspectArchive: %v", err)
	}
	if !status.ChainVerified || status.TotalRecords != 4 || status.LatestLSN != 4 {
		t.Fatalf("unexpected archive status after compaction + RegisterGroup: %+v", status)
	}
}

func TestStripRF3RuntimeOpsClearsPITRForManifestReload(t *testing.T) {
	m := rf3Manifest{
		PITR: &rf3PITRConfig{
			Store: pitr.StoreConfig{ArchiveDir: "/tmp/pitr"},
		},
	}
	stripped := stripRF3RuntimeOps(m)
	if stripped.PITR != nil {
		t.Fatalf("expected stripRF3RuntimeOps to clear PITR runtime config, got %+v", stripped.PITR)
	}
}
