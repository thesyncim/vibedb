package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/pitr"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"go.etcd.io/raft/v3"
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

// CompactTo truncates the log so firstIdx becomes its first index.
func (m *mockPITRWALSource) CompactTo(firstIdx uint64) {
	m.mu.Lock()
	m.first = firstIdx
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
	first := max(m.first, 1)
	if lo < first {
		return nil, raft.ErrCompacted
	}
	if lo < 1 || lo >= hi || int(lo) > len(m.entries) {
		return nil, nil
	}
	end := min(int(hi)-1, len(m.entries))
	out := make([]*raftpb.Entry, 0, end-int(lo)+1)
	for i := int(lo) - 1; i < end; i++ {
		out = append(out, m.entries[i])
	}
	return out, nil
}

// RetainedBytes is the payload of entries not yet truncated.
func (m *mockPITRWALSource) RetainedBytes() (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var n uint64
	for i := max(m.first, 1) - 1; i < uint64(len(m.entries)); i++ {
		n += uint64(len(m.entries[i].Data))
	}
	return n, nil
}

// outageStore fails every write while down.
type outageStore struct {
	pitr.ObjectStore
	down atomic.Bool
}

var errStoreOutage = errors.New("archive store unavailable")

func (s *outageStore) Put(ctx context.Context, key string, data []byte) error {
	if s.down.Load() {
		return errStoreOutage
	}
	return s.ObjectStore.Put(ctx, key, data)
}

func (s *outageStore) Head(ctx context.Context, key string) (pitr.ObjectInfo, error) {
	if s.down.Load() {
		return pitr.ObjectInfo{}, errStoreOutage
	}
	return s.ObjectStore.Head(ctx, key)
}

func TestPITRStableSourcesZeroAlloc(t *testing.T) {
	const group = "orders/s0/gen-1"
	first, reopened := new(mockPITRWALSource), new(mockPITRWALSource)
	a := pitrShardArchiver{
		runtime: newPITRRuntime(0, nil),
		static:  []pitrGroupSource{{Name: group, LogKey: 3, Log: first}},
	}
	if a.cursors.advanceString(group, 0) || a.cursors.next.Len() != 0 ||
		!a.cursors.advanceString(group, 42) || a.cursors.advanceString(group, 41) {
		t.Fatal("cursor must start positive and advance monotonically")
	}
	if err := a.reconcileLocked(); err != nil {
		t.Fatal(err)
	}
	holds := a.runtime.holds.Load()
	hold := (*holds)[3]
	if hold == nil || hold.next.Load() != 42 {
		t.Fatal("hold did not start at the durable cursor")
	}
	a.static[0].Log = reopened
	next := uint64(42)
	if allocs := testing.AllocsPerRun(100, func() {
		if err := a.reconcileLocked(); err != nil {
			t.Fatal(err)
		}
		next++
		if !a.cursors.advanceString(group, next) || a.cursors.advanceString(group, next) {
			t.Fatal("cursor must advance once per new index")
		}
		hold.next.Store(next)
	}); allocs != 0 {
		t.Fatalf("stable source reconciliation and cursor update allocated %v times per run", allocs)
	}
	if a.sources[0].Log != reopened || a.sources[0].hold != hold || a.runtime.holds.Load() != holds {
		t.Fatal("reopening a log must refresh the view and preserve the checkpoint hold")
	}
	a.static[0].LogKey = 4
	if err := a.reconcileLocked(); err != nil {
		t.Fatal(err)
	}
	replaced := *a.runtime.holds.Load()
	if replaced[3] != nil || replaced[4] == nil || replaced[4] == hold || replaced[4].next.Load() != next {
		t.Fatal("a new log key must get a new hold seeded from the group cursor")
	}
}

func TestPITRFlagsDisabledAndValidation(t *testing.T) {
	fs := flag.NewFlagSet("test-disabled", flag.ContinueOnError)
	b := registerPITRFlags(fs)
	if err := fs.Parse(nil); err != nil {
		t.Fatalf("Parse(nil): %v", err)
	}
	cfg, err := b.config()
	if err != nil || cfg != nil || b.set() {
		t.Fatalf("disabled config = %+v, %v", cfg, err)
	}
	for _, args := range [][]string{
		{"-pitr-archive-dir", "/tmp/a", "-pitr-s3-bucket", "my-bucket"},
		{"-pitr-archive-dir", "/tmp/a", "-pitr-interval", "0s"},
		{"-pitr-archive-dir", "/tmp/a", "-pitr-retention-ceiling-bytes", "0"},
	} {
		fs := flag.NewFlagSet("test-invalid", flag.ContinueOnError)
		b := registerPITRFlags(fs)
		if err := fs.Parse(args); err != nil {
			t.Fatalf("Parse(%v): %v", args, err)
		}
		if _, err := b.config(); err == nil {
			t.Fatalf("config accepted %v", args)
		}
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
	config := func(interval time.Duration, maxRecords int) rf3PITRConfig {
		return rf3PITRConfig{Store: pitr.StoreConfig{ArchiveDir: archiveDir}, Interval: interval, MaxSegmentRecords: maxRecords, NodeID: "node-1", Now: nowFn}
	}
	sources := []pitrGroupSource{{Name: "users/s0/gen-1", Log: wal}}

	runCtx, cancel := context.WithCancel(ctx)
	archiver, err := newPITRShardArchiver(runCtx, config(15*time.Millisecond, 2), sources)
	if err != nil {
		t.Fatalf("newPITRShardArchiver: %v", err)
	}
	archiver.Start(runCtx)

	t1 := advance(10 * time.Second)
	wal.Append([]byte("good-mutation-1"), true)
	wal.Append([]byte("good-mutation-2"), true)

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

	// A third entry at T2, then shutdown: the final flush captures it.
	advance(20 * time.Second)
	wal.Append([]byte("BAD-MUTATION-AT-T2"), true)
	cancel()
	flushCtx, cancelFlush := context.WithTimeout(ctx, 5*time.Second)
	defer cancelFlush()
	if err := archiver.Close(flushCtx); err != nil {
		t.Fatalf("archiver.Close: %v", err)
	}

	status, err := pitr.InspectArchive(ctx, store)
	if err != nil {
		t.Fatalf("InspectArchive after shutdown flush: %v", err)
	}
	if !status.ChainVerified || !status.Continuous || status.BackupCount != 1 || status.LatestLSN != 3 || status.TotalRecords != 3 {
		t.Fatalf("unexpected archive status: %+v", status)
	}
	if len(status.Owners) != 1 || status.Owners[0] != "node-1" {
		t.Fatalf("owners = %v", status.Owners)
	}
	if len(status.Groups) != 1 || status.Groups[0].FirstIndex != 1 || status.Groups[0].LastIndex != 3 {
		t.Fatalf("groups = %+v", status.Groups)
	}

	// Export through T1+1s: exactly the two entries read before T2.
	outDir := filepath.Join(t.TempDir(), "export-t1")
	res, err := pitr.ExportToDir(ctx, store, pitr.TargetTime(t1.Add(time.Second).UnixNano()), outDir)
	if err != nil {
		t.Fatalf("ExportToDir(T1): %v", err)
	}
	if res.Recovery.RecoveredLSN != 2 || res.Recovery.RecordsReplayed != 2 {
		t.Fatalf("expected RecoveredLSN=2 RecordsReplayed=2, got %+v", res.Recovery)
	}
	raw, err := os.ReadFile(res.RecordsPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := pitr.NewSegmentDecoder().Decode(raw, func(rec pitr.WALRecord) error {
		if string(rec.Value) == "BAD-MUTATION-AT-T2" {
			t.Fatalf("T2 entry leaked into T1 export: %+v", rec)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Restart against the same archive and log: no duplicates.
	advance(10 * time.Second)
	wal.Append([]byte("post-restart-wal-4"), true)
	archiver2, err := newPITRShardArchiver(ctx, config(time.Hour, 4), sources)
	if err != nil {
		t.Fatalf("newPITRShardArchiver(restart): %v", err)
	}
	if err := archiver2.Close(ctx); err != nil {
		t.Fatalf("archiver2.Close: %v", err)
	}
	if status2, err := pitr.InspectArchive(ctx, store); err != nil || !status2.Continuous || status2.LatestLSN != 4 || status2.TotalRecords != 4 {
		t.Fatalf("after restart: %+v err=%v", status2, err)
	}

	// Lose the cursor document (crash before it was written): cursor
	// recovery scans the archived segments and still archives no duplicate.
	if err := store.Delete(ctx, pitrWALCursorObjectKey); err != nil {
		t.Fatalf("delete cursor file: %v", err)
	}
	advance(10 * time.Second)
	wal.Append([]byte("post-crash-wal-5"), true)
	archiver3, err := newPITRShardArchiver(ctx, config(time.Hour, 4), sources)
	if err != nil {
		t.Fatalf("newPITRShardArchiver(crash-restart): %v", err)
	}
	if err := archiver3.Close(ctx); err != nil {
		t.Fatalf("archiver3.Close: %v", err)
	}
	status3, err := pitr.InspectArchive(ctx, store)
	if err != nil || !status3.Continuous || status3.LatestLSN != 5 || status3.TotalRecords != 5 {
		t.Fatalf("after crash-restart: %+v err=%v", status3, err)
	}

	lastSeg := status3.Segments[len(status3.Segments)-1].Key
	segPath := filepath.Join(archiveDir, filepath.FromSlash(lastSeg))
	raw, err = os.ReadFile(segPath)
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

// A store outage outlasting the retention ceiling: the checkpoint hold keeps
// the log until the ceiling is exceeded, then truncation proceeds, and the
// truncated range is archived as an explicit gap that status, metrics and
// export all report.
func TestPITRArchiverStoreOutageBeyondCeilingRecordsGap(t *testing.T) {
	ctx := context.Background()
	store := &outageStore{ObjectStore: pitr.NewMemoryStore()}
	wal := &mockPITRWALSource{}
	wal.Append([]byte("entry-1"), true)
	const logKey = 9
	archiver, err := newPITRShardArchiver(ctx, rf3PITRConfig{
		StoreOverride: store, Interval: time.Hour, MaxSegmentRecords: 8, NodeID: "node-outage",
		RetentionCeilingBytes: 20,
	}, []pitrGroupSource{{Name: "orders/s0/gen-1", LogKey: logKey, Log: wal, RetainedBytes: wal.RetainedBytes}})
	if err != nil {
		t.Fatal(err)
	}
	r := archiver.runtime
	if n, err := archiver.Flush(ctx); err != nil || n != 1 {
		t.Fatalf("initial flush: n=%d err=%v", n, err)
	}
	if r.holdCheckpoint(logKey, 1) {
		t.Fatal("checkpoint at an archived index was held")
	}

	store.down.Store(true)
	wal.Append([]byte("entry-2"), true)
	if _, err := archiver.Flush(ctx); !errors.Is(err, errStoreOutage) {
		t.Fatalf("flush during outage: %v", err)
	}
	if !r.holdCheckpoint(logKey, 2) {
		t.Fatal("checkpoint past the archive cursor was not held below the ceiling")
	}
	// The outage outlasts the ceiling: retained bytes 28 > 20.
	wal.Append([]byte("entry-3"), true)
	wal.Append([]byte("entry-4"), true)
	if _, err := archiver.Flush(ctx); !errors.Is(err, errStoreOutage) {
		t.Fatalf("flush during outage: %v", err)
	}
	if r.holdCheckpoint(logKey, 4) {
		t.Fatal("checkpoint held although retained log bytes exceed the ceiling")
	}
	if r.flushFailures.Load() != 2 || r.lagEntries.Load() != 3 {
		t.Fatalf("failures=%d lag=%d", r.flushFailures.Load(), r.lagEntries.Load())
	}
	// Truncation proceeds through index 4; the store comes back.
	wal.CompactTo(5)
	wal.Append([]byte("entry-5"), true)
	store.down.Store(false)
	if n, err := archiver.Flush(ctx); err != nil || n != 2 {
		t.Fatalf("flush after outage: n=%d err=%v", n, err)
	}
	if r.gaps.Load() != 1 || r.gapEntries.Load() != 3 || r.lagEntries.Load() != 0 || r.released.Load() {
		t.Fatalf("gaps=%d gapEntries=%d lag=%d released=%v", r.gaps.Load(), r.gapEntries.Load(), r.lagEntries.Load(), r.released.Load())
	}
	var metrics bytes.Buffer
	r.writePrometheus(&metrics)
	for _, want := range []string{"vibedb_pitr_gaps_total 1\n", "vibedb_pitr_gap_entries_total 3\n", "vibedb_pitr_flush_failures_total 2\n", "vibedb_pitr_retention_ceiling_releases_total 1\n"} {
		if !strings.Contains(metrics.String(), want) {
			t.Fatalf("metrics missing %q:\n%s", want, metrics.String())
		}
	}

	status, err := pitr.InspectArchive(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	if !status.ChainVerified || status.Continuous || len(status.Gaps) != 1 {
		t.Fatalf("status = %+v", status)
	}
	if gap := status.Gaps[0]; !gap.Recorded || gap.Group != "orders/s0/gen-1" || gap.FromIndex != 2 || gap.ToIndex != 4 || gap.LSN != 2 {
		t.Fatalf("gap = %+v", gap)
	}
	if _, err := pitr.ExportToDir(ctx, store, pitr.TargetLatest(), filepath.Join(t.TempDir(), "x")); !errors.Is(err, pitr.ErrArchiveGap) {
		t.Fatalf("export past the gap: %v", err)
	}
	if res, err := pitr.ExportToDir(ctx, store, pitr.TargetLSN(1), filepath.Join(t.TempDir(), "y")); err != nil || res.Recovery.RecoveredLSN != 1 {
		t.Fatalf("export before the gap: %+v %v", res, err)
	}

	// A restart does not record the same gap again.
	archiver2, err := newPITRShardArchiver(ctx, rf3PITRConfig{StoreOverride: store, Interval: time.Hour, NodeID: "node-outage"},
		[]pitrGroupSource{{Name: "orders/s0/gen-1", LogKey: logKey, Log: wal}})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := archiver2.Flush(ctx); err != nil || n != 0 {
		t.Fatalf("restart flush: n=%d err=%v", n, err)
	}
}

// On a healthy store a large retained log never releases the hold: a held
// checkpoint waits only until the archiver passes its index, and no gap
// is recorded.
func TestPITRArchiverHealthyStoreAboveCeilingKeepsHold(t *testing.T) {
	ctx := context.Background()
	store := pitr.NewMemoryStore()
	wal := &mockPITRWALSource{}
	for range 8 {
		wal.Append([]byte("a-large-entry"), true)
	}
	const logKey = 4
	archiver, err := newPITRShardArchiver(ctx, rf3PITRConfig{
		StoreOverride: store, Interval: time.Hour, NodeID: "node-healthy", RetentionCeilingBytes: 1,
	}, []pitrGroupSource{{Name: "g", LogKey: logKey, Log: wal, RetainedBytes: wal.RetainedBytes}})
	if err != nil {
		t.Fatal(err)
	}
	r := archiver.runtime
	if !r.holdCheckpoint(logKey, 1) {
		t.Fatal("checkpoint past an empty archive cursor was not held")
	}
	if _, err := archiver.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	wal.Append([]byte("a-large-entry"), true)
	if r.released.Load() || !r.holdCheckpoint(logKey, 9) {
		t.Fatal("healthy archiver released the hold because the retained log exceeds the ceiling")
	}
	if r.holdCheckpoint(logKey, 8) {
		t.Fatal("checkpoint at an archived index was held")
	}
	if _, err := archiver.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if r.holdCheckpoint(logKey, 9) || r.gaps.Load() != 0 {
		t.Fatalf("after catching up: held=%v gaps=%d", r.holdCheckpoint(logKey, 9), r.gaps.Load())
	}
}

// Groups registered in the node store after the archiver started (dynamic
// placement, split children) are archived without a restart; retired groups
// are dropped.
func TestPITRArchiverDiscoversGroupsRegisteredOnNodeStore(t *testing.T) {
	ctx := context.Background()
	var material [32]byte
	for i := range material {
		material[i] = byte(0x31 + i)
	}
	key := raftstore.Key{ID: "pitr-discovery-key", Material: material, Wrapped: []byte("wrapped")}
	nodeID := raftstore.NodeIdentity{ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2}, NodeID: [16]byte{3}}
	opts := raftstore.NodeStoreOptions{SegmentBytes: 2 << 20, MaxWaveBytes: 256 << 10, MaxSegmentEvents: 256, RecentWaves: 64, MaxEntriesPerGroup: 64, ReaderSlots: 2, MaxGroups: 16}
	snapshot := func(index uint64) *raftpb.Snapshot {
		term := uint64(1)
		return &raftpb.Snapshot{Data: []byte("pitr-discovery"), Metadata: &raftpb.SnapshotMetadata{Index: &index, Term: &term, ConfState: &raftpb.ConfState{Voters: []uint64{1}}}}
	}
	descriptor := func(group byte, shard string) raftstore.GroupDescriptor {
		return raftstore.GroupDescriptor{TopologyRecoveryEpoch: 1, AllocationGeneration: 1, MemberID: 1,
			GroupID: [16]byte{group}, ShardIncarnation: [16]byte{group}, StoreID: [16]byte{group}, Distribution: "data", Shard: shard}
	}
	store, err := raftstore.CreateNodeStore(filepath.Join(t.TempDir(), "node"), nodeID, key,
		[]raftstore.NodeBootstrap{{Descriptor: descriptor(1, "s0"), Snapshot: snapshot(5)}}, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	archiver, err := newPITRShardArchiverWithDiscovery(ctx, rf3PITRConfig{StoreOverride: pitr.NewMemoryStore(), Interval: time.Hour, NodeID: "node-discovery"},
		nil, nodeStorePITRDiscovery(store))
	if err != nil {
		t.Fatal(err)
	}
	names := func() []string {
		archiver.mu.Lock()
		defer archiver.mu.Unlock()
		var out []string
		for _, s := range archiver.sources {
			out = append(out, s.Name)
		}
		return out
	}
	if got := names(); len(got) != 1 || got[0] != "data/s0/gen-1" {
		t.Fatalf("startup sources = %v", got)
	}

	child := descriptor(2, "s1")
	if _, err := store.RegisterGroupWithSnapshot(child, snapshot(9)); err != nil {
		t.Fatal(err)
	}
	if _, err := archiver.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if got := names(); len(got) != 2 || got[1] != "data/s1/gen-1" {
		t.Fatalf("sources after registration = %v", got)
	}
	view, ok := store.GroupByID(child.GroupID)
	if !ok {
		t.Fatal("registered group missing")
	}
	registered, err := view.Descriptor()
	if err != nil {
		t.Fatal(err)
	}
	if holds := archiver.runtime.holds.Load(); holds == nil || (*holds)[registered.LogKey] == nil {
		t.Fatalf("no checkpoint hold published for registered log key %d", registered.LogKey)
	}
	if !archiver.runtime.holdCheckpoint(registered.LogKey, 10) {
		t.Fatal("checkpoint of an unarchived index of the registered group was not held")
	}

	if err := store.RetireGroup(child.GroupID); err != nil {
		t.Fatal(err)
	}
	if _, err := archiver.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if got := names(); len(got) != 1 || got[0] != "data/s0/gen-1" {
		t.Fatalf("sources after retirement = %v", got)
	}
}

func TestPITRArchiverRefusesPrefixOwnedByAnotherIdentity(t *testing.T) {
	ctx := context.Background()
	store := pitr.NewMemoryStore()
	if _, err := newPITRShardArchiver(ctx, rf3PITRConfig{StoreOverride: store, Interval: time.Hour, NodeID: "cluster-01/node-a"}, nil); err != nil {
		t.Fatal(err)
	}
	_, err := newPITRShardArchiver(ctx, rf3PITRConfig{StoreOverride: store, Interval: time.Hour, NodeID: "cluster-01/node-b"}, nil)
	if !errors.Is(err, pitr.ErrArchiveOwnedByOther) {
		t.Fatalf("second identity: %v, want ErrArchiveOwnedByOther", err)
	}
	if _, err := newPITRShardArchiver(ctx, rf3PITRConfig{StoreOverride: store, Interval: time.Hour, NodeID: "cluster-01/node-a"}, nil); err != nil {
		t.Fatalf("owner restart: %v", err)
	}
	if _, err := newPITRShardArchiver(ctx, rf3PITRConfig{StoreOverride: store, Interval: time.Hour}, nil); err == nil {
		t.Fatal("archiver started without an identity")
	}
}

func TestPITRArchiverTimeTargetBeyondTailIsOutOfRange(t *testing.T) {
	ctx := context.Background()
	store := pitr.NewMemoryStore()
	wal := &mockPITRWALSource{}
	wal.Append([]byte("e1"), true)
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	archiver, err := newPITRShardArchiver(ctx, rf3PITRConfig{StoreOverride: store, Interval: time.Hour, NodeID: "n", Now: func() time.Time { return now }},
		[]pitrGroupSource{{Name: "orders/s0/gen-1", Log: wal}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := archiver.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	_, err = pitr.NewReplayer(store).Recover(ctx, pitr.TargetTime(now.Add(24*time.Hour).UnixNano()), nil, nil)
	if !errors.Is(err, pitr.ErrTargetOutOfRange) || !strings.Contains(err.Error(), now.Format(time.RFC3339Nano)) {
		t.Fatalf("err = %v, want ErrTargetOutOfRange naming %s", err, now.Format(time.RFC3339Nano))
	}
}

// Every committed index is archived, including entries without data, so
// per-group continuity is verifiable.
func TestPITRArchiverArchivesEmptyEntries(t *testing.T) {
	ctx := context.Background()
	store := pitr.NewMemoryStore()
	wal := &mockPITRWALSource{}
	wal.Append(nil, true)
	wal.Append([]byte("x"), true)
	archiver, err := newPITRShardArchiver(ctx, rf3PITRConfig{StoreOverride: store, Interval: time.Hour, NodeID: "n"},
		[]pitrGroupSource{{Name: "g", Log: wal}})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := archiver.Flush(ctx); err != nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	status, err := pitr.InspectArchive(ctx, store)
	if err != nil || !status.Continuous || len(status.Groups) != 1 || status.Groups[0].Entries != 2 {
		t.Fatalf("status=%+v err=%v", status, err)
	}
}

func TestLegacyServeRefusesPITRFlags(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	saved := os.Stderr
	os.Stderr = w
	code := runServe([]string{
		"-store", "/nonexistent/vibedb-store", "-distribution", "d", "-shard", "s",
		"-allocation-generation", "1", "-epoch", "1", "-routing-version", "1",
		"-pitr-archive-dir", t.TempDir(),
	})
	os.Stderr = saved
	_ = w.Close()
	out, _ := io.ReadAll(r)
	if code != 2 || !strings.Contains(string(out), errPITRLegacyServe.Error()) {
		t.Fatalf("legacy serve with PITR flags: code=%d stderr=%q", code, out)
	}
}

func TestRF3ReloadIgnoresPITRRuntimeConfig(t *testing.T) {
	next, err := parseRF3Manifest([]byte(canonicalRF3Manifest))
	if err != nil {
		t.Fatal(err)
	}
	current := next
	current.PITR = &rf3PITRConfig{Store: pitr.StoreConfig{ArchiveDir: "/tmp/pitr"}}
	if err := validateRF3GroupTransition(current, next); err != nil {
		t.Fatalf("reload with process-only PITR settings: %v", err)
	}
	if current.PITR == nil {
		t.Fatal("reload cleared the active PITR configuration")
	}
}
