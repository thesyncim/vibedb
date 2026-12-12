package raftstore

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore/seglog"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func dirSegmentStats(t *testing.T, logDir string) (count int, totalBytes int64) {
	t.Helper()
	err := filepath.WalkDir(logDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		if strings.HasPrefix(d.Name(), "segment-") && strings.HasSuffix(d.Name(), ".dat") {
			info, statErr := d.Info()
			if statErr != nil {
				return statErr
			}
			count++
			totalBytes += info.Size()
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return count, totalBytes
}

func TestReadyTailEveryOffsetTruncationVsInteriorAndPrefixCorruption(t *testing.T) {
	// Build a WAL with Ready #1 and Ready #2 synced AFTER the current slot
	// anchor (simulating crash before current-slot rewrite).
	makeBaseImage := func(t *testing.T, withSecond bool) (string, Options, int64, int, int64, int, uint64) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "tail.wal")
		options := testOptions()
		options.allowSmallBounds = true
		options.MaxRecordBytes = 64 << 10
		options.MaxLiveBytes = 64 << 10
		options.MaxFileBytes = 4 << 20
		options.ops.sync = func(*os.File) error { return nil }
		store, err := Create(path, testIdentity(), testKey(), testBootstrap(), options)
		if err != nil {
			t.Fatal(err)
		}
		inc, err := store.BeginIncarnation()
		if err != nil {
			t.Fatal(err)
		}
		r1Off := store.current.walEnd
		_, payload1, _, delta1, err := store.prepareBatchLocked(raftmodel.PersistBatch{
			NodeIncarnation: inc, ReadyID: 1, HardState: hard(2, 2),
			Entries: []*pb.Entry{entry(2, 2, "committed-ready-1")}, MustSync: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		rec1, digest1, _, err := marshalRecord(recordKindReady, 1, store.current.recordSequence+1, inc, 1, store.current.chainDigest, payload1, store.header, store.options)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.file.WriteAt(rec1, r1Off); err != nil {
			t.Fatal(err)
		}
		commitImageDelta(&store.image, delta1)
		r2Off := r1Off + int64(len(rec1))
		r2Len := 0
		if withSecond {
			_, payload2, _, _, err := store.prepareBatchLocked(raftmodel.PersistBatch{
				NodeIncarnation: inc, ReadyID: 2, HardState: hard(2, 3),
				Entries: []*pb.Entry{entry(3, 2, "committed-ready-2")}, MustSync: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			rec2, _, _, err := marshalRecord(recordKindReady, 1, store.current.recordSequence+2, inc, 2, digest1, payload2, store.header, store.options)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.file.WriteAt(rec2, r2Off); err != nil {
				t.Fatal(err)
			}
			r2Len = len(rec2)
		}
		if err := store.file.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
		return path, options, r1Off, len(rec1), r2Off, r2Len, inc
	}

	// 1. Truncating trailing Ready #2 at representative and boundary offsets
	//    across the entire frame (prefix 0..159, header/body/checksum 160..total-1)
	//    must recover Ready #1 cleanly.
	t.Run("torn_tail_truncation_recovers_prior_ready", func(t *testing.T) {
		srcPath, options, _, _, r2Off, r2Len, _ := makeBaseImage(t, true)
		origRec2 := make([]byte, r2Len)
		rf, err := os.Open(srcPath)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = rf.ReadAt(origRec2, r2Off); err != nil {
			_ = rf.Close()
			t.Fatal(err)
		}
		if err = rf.Close(); err != nil {
			t.Fatal(err)
		}
		blankRec2 := make([]byte, r2Len)
		cuts := make([]int, 0, recordPrefixBytes+20)
		for c := 0; c <= recordPrefixBytes+16; c++ {
			cuts = append(cuts, c)
		}
		cuts = append(cuts, 256, 511, 512, 1024, 2048, r2Len-16, r2Len-9, r2Len-8, r2Len-1)
		for _, cut := range cuts {
			f, openErr := os.OpenFile(srcPath, os.O_RDWR, 0)
			if openErr != nil {
				t.Fatal(openErr)
			}
			if _, openErr = f.WriteAt(blankRec2, r2Off); openErr == nil && cut > 0 {
				_, openErr = f.WriteAt(origRec2[:cut], r2Off)
			}
			if closeErr := f.Close(); openErr == nil {
				openErr = closeErr
			}
			if openErr != nil {
				t.Fatalf("install cut %d: %v", cut, openErr)
			}
			reopened, openErr := Open(srcPath, testIdentity(), testBootstrap().TopologyRecoveryEpoch, testKey(), options)
			if openErr != nil {
				t.Fatalf("cut %d/%d open failed: %v", cut, r2Len, openErr)
			}
			last, lastErr := reopened.LastIndex()
			hs, _, hsErr := reopened.InitialState()
			_ = reopened.Close()
			if lastErr != nil || hsErr != nil || last != 2 || hs.GetCommit() != 2 {
				t.Fatalf("cut %d/%d state mismatch: last=%d hs=%+v errs=%v/%v", cut, r2Len, last, hs, lastErr, hsErr)
			}
		}
	})

	// 2. Interior Ready #1 prefix bitflip, zeroed granule, or body corruption
	//    when Ready #2 follows MUST FAIL CLOSED with ErrCorrupt.
	t.Run("interior_ready_tail_corruption_fails_closed", func(t *testing.T) {
		for name, corrupt := range map[string]func(rec1 []byte){
			"prefix_magic_bitflip": func(rec1 []byte) { rec1[0] ^= 0x01 },
			"prefix_seq_bitflip":   func(rec1 []byte) { rec1[32] ^= 0x01 },
			"prefix_len_corrupt":   func(rec1 []byte) { rec1[16] ^= 0xff },
			"prefix_zeroed_hole":   func(rec1 []byte) { clear(rec1[:recordPrefixBytes]) },
			"body_bitflip":         func(rec1 []byte) { rec1[recordPrefixBytes+20] ^= 0x80 },
		} {
			t.Run(name, func(t *testing.T) {
				path, options, r1Off, r1Len, _, _, _ := makeBaseImage(t, true)
				rec1 := make([]byte, r1Len)
				f, err := os.OpenFile(path, os.O_RDWR, 0)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = f.ReadAt(rec1, r1Off); err != nil {
					_ = f.Close()
					t.Fatal(err)
				}
				corrupt(rec1)
				if _, err = f.WriteAt(rec1, r1Off); err != nil {
					_ = f.Close()
					t.Fatal(err)
				}
				if err = f.Close(); err != nil {
					t.Fatal(err)
				}
				opened, openErr := Open(path, testIdentity(), testBootstrap().TopologyRecoveryEpoch, testKey(), options)
				if opened != nil {
					_ = opened.Close()
				}
				if !errors.Is(openErr, ErrCorrupt) {
					t.Fatalf("interior %s: openErr=%v, want ErrCorrupt", name, openErr)
				}
			})
		}
	})

	// 3. Single tail Ready record whose prefix suffered a bitflip while its
	//    keyID/ciphertext body in the same 512-byte sector is populated MUST
	//    fail closed with ErrCorrupt (never silently dropping Ready #1).
	t.Run("tail_ready_prefix_bitflip_fails_closed", func(t *testing.T) {
		path, options, r1Off, r1Len, _, _, _ := makeBaseImage(t, false)
		origRec1 := make([]byte, r1Len)
		rf, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = rf.ReadAt(origRec1, r1Off); err != nil {
			_ = rf.Close()
			t.Fatal(err)
		}
		if err = rf.Close(); err != nil {
			t.Fatal(err)
		}
		for _, off := range []int{0, 8, 16, 32, 88, 132, 150} {
			mut := append([]byte(nil), origRec1...)
			mut[off] ^= 0x01
			f, err := os.OpenFile(path, os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = f.WriteAt(mut, r1Off); err != nil {
				_ = f.Close()
				t.Fatal(err)
			}
			if err = f.Close(); err != nil {
				t.Fatal(err)
			}
			opened, openErr := Open(path, testIdentity(), testBootstrap().TopologyRecoveryEpoch, testKey(), options)
			if opened != nil {
				_ = opened.Close()
			}
			if !errors.Is(openErr, ErrCorrupt) {
				t.Fatalf("tail prefix bitflip at +%d: openErr=%v, want ErrCorrupt", off, openErr)
			}
		}
	})
}

func TestNodeStoreLiveWALReclamationAfterRetirementAndReplacement(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "node")
	options := NodeStoreOptions{
		SegmentBytes:       2 << 20,
		MaxWaveBytes:       256 << 10,
		MaxSegmentEvents:   512,
		RecentWaves:        256,
		MaxEntriesPerGroup: 128,
		ReaderSlots:        4,
		MaxGroups:          16,
	}
	d1 := testGroupDescriptor(1)
	d2 := testGroupDescriptor(2)
	d3 := testGroupDescriptor(3)
	store, err := CreateNodeStore(dir, testNodeIdentity(), testKey(), []NodeBootstrap{
		{Descriptor: d1, Snapshot: nodeSnapshot(1, 1, 1)},
		{Descriptor: d2, Snapshot: nodeSnapshot(2, 1, 1)},
		{Descriptor: d3, Snapshot: nodeSnapshot(3, 1, 1)},
	}, options)
	if err != nil {
		t.Fatal(err)
	}
	store.SetDataSyncForTesting(func(*os.File) error { return nil })
	store.engine.SetReclaimMinSegments(2)
	if _, err := store.BeginIncarnations([]uint64{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	cpDir := filepath.Join(dir, nodeCheckpointDir)
	logDir := filepath.Join(dir, nodeLogDir)
	g2Meta0, _ := store.engine.Metadata(2)
	g2InitialCP := nodeCheckpointName(2, g2Meta0.Checkpoint.ID)
	g3Meta0, _ := store.engine.Metadata(3)
	g3InitialCP := nodeCheckpointName(3, g3Meta0.Checkpoint.ID)

	// Persist entries for all 3 groups into sealed segment 1, including an
	// uncommitted entry on group 2 (index 3 > Hard.Commit 2) and group 3.
	payload := string(bytes.Repeat([]byte("R"), 32<<10))
	if err := store.PersistWave([]NodeReady{
		{
			GroupID: 1,
			Batch: raftmodel.PersistBatch{
				NodeIncarnation: 1, ReadyID: 1, MustSync: true,
				Entries:   []*pb.Entry{typedEntry(2, 2, pb.EntryNormal, payload)},
				HardState: hard(2, 2),
			},
		},
		{
			GroupID: 2,
			Batch: raftmodel.PersistBatch{
				NodeIncarnation: 1, ReadyID: 1, MustSync: true,
				Entries: []*pb.Entry{
					typedEntry(2, 2, pb.EntryNormal, payload),
					typedEntry(3, 2, pb.EntryNormal, payload), // uncommitted tail!
				},
				HardState: hard(2, 2),
			},
		},
		{
			GroupID: 3,
			Batch: raftmodel.PersistBatch{
				NodeIncarnation: 1, ReadyID: 1, MustSync: true,
				Entries: []*pb.Entry{
					typedEntry(2, 2, pb.EntryNormal, payload),
					typedEntry(3, 2, pb.EntryNormal, payload), // uncommitted tail!
				},
				HardState: hard(2, 2),
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	// Warm coordinates for group 3 so we also prove replacement evicts coordinates.
	if _, err := store.Group(3).FirstIndex(); err != nil {
		t.Fatal(err)
	}
	// Rotate & seal segment 1 (pinned by groups 1, 2, 3).
	if err := store.engine.Rotate(nil); err != nil {
		t.Fatal(err)
	}
	if err := store.engine.WaitSeal(); err != nil {
		t.Fatal(err)
	}

	// Write more segments on group 1 so there are >= 3 sealed segments on disk.
	for i := uint64(3); i <= 5; i++ {
		if err := store.Group(1).Persist(raftmodel.PersistBatch{
			NodeIncarnation: 1, ReadyID: i - 1, MustSync: true,
			Entries:   []*pb.Entry{typedEntry(i, 2, pb.EntryNormal, payload)},
			HardState: hard(2, i),
		}); err != nil {
			t.Fatal(err)
		}
		if err := store.engine.Rotate(nil); err != nil {
			t.Fatal(err)
		}
		if err := store.engine.WaitSeal(); err != nil {
			t.Fatal(err)
		}
	}

	// Checkpoint descriptor catalog & active group 1 so only retired/replaced
	// groups 2 and 3 would pin segment 1 if unpinning were broken.
	if err := store.CheckpointDescriptorCatalog(); err != nil {
		t.Fatal(err)
	}
	if err := store.publishGroupCheckpointSequenced(1, nodeSnapshot(1, 5, 2)); err != nil {
		t.Fatal(err)
	}

	// Retire group 2 directly: must delete its checkpoint AND unpin its sealed WAL runs.
	if err := store.RetireGroup(d2.GroupID); err != nil {
		t.Fatalf("RetireGroup(d2): %v", err)
	}
	if _, err := os.Stat(filepath.Join(cpDir, g2InitialCP)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retired group 2 checkpoint %s still exists: %v", g2InitialCP, err)
	}

	// Replace group 3 through a sequencer: must delete old group 3's checkpoint,
	// evict old group 3's coordinates, AND unpin its sealed WAL runs.
	q, err := NewNodeSubmissionSequencer(store, 16)
	if err != nil {
		t.Fatal(err)
	}
	old3Desc, err := store.Group(3).Descriptor()
	if err != nil {
		t.Fatal(err)
	}
	new3Desc := old3Desc
	new3Desc.LogKey, new3Desc.MemberID, new3Desc.StoreID = 0, 9, [16]byte{0x99}
	new3Snap := nodeSnapshot(3, 5, 2)
	new3Snap.Metadata.ConfState = &pb.ConfState{Voters: []uint64{2, 3, 9}}
	var sub Submission
	if err := sub.Initialize(); err != nil {
		t.Fatal(err)
	}
	if err := sub.PrepareReplaceGroupWithSnapshotAt(old3Desc, new3Desc, new3Snap, 7); err != nil {
		t.Fatal(err)
	}
	if _, err := q.TrySubmit(&sub); err != nil {
		t.Fatal(err)
	}
	if _, err := sub.Wait(); err != nil {
		t.Fatalf("replace group 3: %v", err)
	}
	if _, err := os.Stat(filepath.Join(cpDir, g3InitialCP)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("replaced group 3 old checkpoint %s still exists: %v", g3InitialCP, err)
	}
	// Verify ReclaimCheckpoints does NOT resurrect protection for old group 3.
	if err := store.ReclaimCheckpoints(); err != nil {
		t.Fatal(err)
	}
	store.coordinateMu.RLock()
	_, oldCoordPresent := store.coordinates[old3Desc.LogKey]
	store.coordinateMu.RUnlock()
	if oldCoordPresent {
		t.Fatal("replaced group's old coordinates were not evicted")
	}

	// Checkpoint updated descriptor catalog, seal the truncation waves, and
	// verify live WAL segment reclamation actually shrinks segment count & bytes!
	if err := store.CheckpointDescriptorCatalog(); err != nil {
		t.Fatal(err)
	}
	if err := store.engine.Rotate(nil); err != nil {
		t.Fatal(err)
	}
	if err := store.engine.WaitSeal(); err != nil {
		t.Fatal(err)
	}

	beforeCount, beforeBytes := dirSegmentStats(t, logDir)
	if err := store.ReclaimDeadNodeLogPrefix(); err != nil {
		t.Fatalf("ReclaimDeadNodeLogPrefix blocked after retire/replace: %v", err)
	}
	afterCount, afterBytes := dirSegmentStats(t, logDir)
	if afterCount >= beforeCount || afterBytes >= beforeBytes {
		t.Fatalf("live WAL reclamation did not drop disk usage: before=%d files/%dB after=%d files/%dB",
			beforeCount, beforeBytes, afterCount, afterBytes)
	}

	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify active group 1 and replaced group 3 recover intact while
	// retired group 2 stays absent and old group 3's historical Descriptor remains queryable.
	reopened, err := OpenNodeStore(dir, testNodeIdentity(), testKey(), options)
	if err != nil {
		t.Fatalf("OpenNodeStore after live reclaim: %v", err)
	}
	defer reopened.Close()
	if _, ok := reopened.GroupByID(d2.GroupID); ok {
		t.Fatal("retired group 2 reappeared after reopen")
	}
	gotSnap1, err := reopened.Group(1).Snapshot()
	if err != nil || gotSnap1.GetMetadata().GetIndex() != 5 {
		t.Fatalf("group 1 snapshot after reopen: %+v err=%v", gotSnap1, err)
	}
	cur3, ok := reopened.GroupByID(d3.GroupID)
	if !ok {
		t.Fatal("replaced group 3 missing after reopen")
	}
	gotSnap3, err := cur3.Snapshot()
	if err != nil || !proto.Equal(gotSnap3, new3Snap) {
		t.Fatalf("replaced group 3 snapshot mismatch: err=%v", err)
	}
	if histDesc, err := reopened.Group(old3Desc.LogKey).Descriptor(); err != nil || histDesc != old3Desc {
		t.Fatalf("replaced historical descriptor mismatch: %+v err=%v", histDesc, err)
	}
}

func TestNodeStoreCrashAfterDescriptorCatalogSweepsOrphansOnOpen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "node")
	options := NodeStoreOptions{
		SegmentBytes:       2 << 20,
		MaxWaveBytes:       256 << 10,
		MaxSegmentEvents:   256,
		RecentWaves:        64,
		MaxEntriesPerGroup: 64,
		ReaderSlots:        2,
		MaxGroups:          8,
	}
	store, err := CreateNodeStore(dir, testNodeIdentity(), testKey(), []NodeBootstrap{
		{Descriptor: testGroupDescriptor(1), Snapshot: nodeSnapshot(1, 1, 1)},
	}, options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.BeginIncarnations([]uint64{1}); err != nil {
		t.Fatal(err)
	}
	if err := store.Group(1).Persist(raftmodel.PersistBatch{
		NodeIncarnation: 1, ReadyID: 1, MustSync: true,
		Entries:   []*pb.Entry{typedEntry(2, 2, pb.EntryNormal, "durable-entry")},
		HardState: hard(2, 2),
	}); err != nil {
		t.Fatal(err)
	}

	// Simulate crash right after descriptor catalog rename (before log reference).
	injected := errors.New("crash before descriptor log reference")
	store.descriptorCheckpointHookTest = func(phase DescriptorCheckpointPhase) error {
		if phase == DescriptorCheckpointBeforeLogReference {
			return injected
		}
		return nil
	}
	if err := store.CheckpointDescriptorCatalog(); !errors.Is(err, injected) {
		t.Fatalf("CheckpointDescriptorCatalog = %v, want injected", err)
	}
	// Also plant a crashed descriptor catalog temp file.
	cpDir := filepath.Join(dir, nodeCheckpointDir)
	orphanCatalogTmp := filepath.Join(cpDir, "."+descriptorCatalogName([16]byte{0x12, 0x34})+".tmp")
	if err := os.WriteFile(orphanCatalogTmp, []byte("partial-catalog"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify both the unreferenced catalog and temp file exist before OpenNodeStore.
	beforeEntries, err := os.ReadDir(cpDir)
	if err != nil {
		t.Fatal(err)
	}
	catalogArtifactsBefore := 0
	for _, ent := range beforeEntries {
		if isDescriptorCatalogArtifact(ent.Name()) {
			catalogArtifactsBefore++
		}
	}
	if catalogArtifactsBefore != 2 {
		t.Fatalf("expected 2 orphan descriptor catalog artifacts before open, got %d", catalogArtifactsBefore)
	}

	reopened, err := OpenNodeStore(dir, testNodeIdentity(), testKey(), options)
	if err != nil {
		t.Fatalf("OpenNodeStore: %v", err)
	}
	defer reopened.Close()

	afterEntries, err := os.ReadDir(cpDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, ent := range afterEntries {
		if isDescriptorCatalogArtifact(ent.Name()) {
			t.Fatalf("orphan descriptor catalog artifact %s survived OpenNodeStore", ent.Name())
		}
	}
	hs, _, err := reopened.Group(1).InitialState()
	if err != nil || hs.GetTerm() != 2 || hs.GetCommit() != 2 {
		t.Fatalf("recovered HardState mismatch: %+v err=%v", hs, err)
	}
	ents, err := reopened.Group(1).Entries(2, 3, 1<<20)
	if err != nil || len(ents) != 1 || string(ents[0].GetData()) != "durable-entry" {
		t.Fatalf("recovered entries mismatch: %+v err=%v", ents, err)
	}
}

func TestNodeStoreReadWorkspaceBoundsAndCheckpointIndexZeroAlloc(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "node")
	options := NodeStoreOptions{
		SegmentBytes:       8 << 20,
		MaxWaveBytes:       2 << 20,
		MaxSegmentEvents:   512,
		RecentWaves:        64,
		MaxEntriesPerGroup: 64,
		ReaderSlots:        2,
		MaxGroups:          8,
	}
	store, err := CreateNodeStore(dir, testNodeIdentity(), testKey(), []NodeBootstrap{
		{Descriptor: testGroupDescriptor(1), Snapshot: nodeSnapshot(1, 5, 2)},
	}, options)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.SetDataSyncForTesting(func(*os.File) error { return nil })
	if _, err := store.BeginIncarnations([]uint64{1}); err != nil {
		t.Fatal(err)
	}

	// Write one large incompressible entry (> maxRetainedReadWorkspaceBufBytes),
	// rotate to force a cold read, and verify putReadWorkspace drops oversized
	// scratch buffers instead of pinning them forever in readSlots.
	large := make([]byte, 512<<10)
	for i := range large {
		large[i] = byte((i*73 + (i >> 3) ^ (i >> 7)) & 0xff)
	}
	view := store.Group(1)
	if err := view.Persist(raftmodel.PersistBatch{
		NodeIncarnation: 1, ReadyID: 1, MustSync: true,
		Entries:   []*pb.Entry{typedEntry(6, 2, pb.EntryNormal, string(large))},
		HardState: hard(2, 6),
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.engine.Rotate(nil); err != nil {
		t.Fatal(err)
	}
	if err := store.engine.WaitSeal(); err != nil {
		t.Fatal(err)
	}
	got, err := view.Entries(6, 7, 4<<20)
	if err != nil || len(got) != 1 || !bytes.Equal(got[0].GetData(), large) {
		t.Fatalf("cold large read failed: len=%d err=%v", len(got), err)
	}
	ws := store.getReadWorkspace()
	cipherCap, plainCap, lz4Cap := cap(ws.cipherBuf), cap(ws.plainBuf), cap(ws.lz4Buf)
	store.putReadWorkspace(ws)
	if cipherCap > maxRetainedReadWorkspaceBufBytes || plainCap > maxRetainedReadWorkspaceBufBytes || lz4Cap > maxRetainedReadWorkspaceBufBytes {
		t.Fatalf("oversized read workspace retained: cipher=%d plain=%d lz4=%d max=%d",
			cipherCap, plainCap, lz4Cap, maxRetainedReadWorkspaceBufBytes)
	}

	// Warm coordinates and verify CheckpointIndex() matches Snapshot() with 0 allocs.
	if _, err := view.FirstIndex(); err != nil {
		t.Fatal(err)
	}
	wantSnap, err := view.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	gotIdx, err := view.CheckpointIndex()
	if err != nil || gotIdx != wantSnap.GetMetadata().GetIndex() {
		t.Fatalf("CheckpointIndex=%d err=%v, want %d", gotIdx, err, wantSnap.GetMetadata().GetIndex())
	}
	allocs := testing.AllocsPerRun(1000, func() {
		idx, err := view.CheckpointIndex()
		if err != nil || idx != 5 {
			panic(fmt.Sprintf("CheckpointIndex=%d err=%v", idx, err))
		}
	})
	if allocs != 0 {
		t.Fatalf("CheckpointIndex allocated %v times, want 0", allocs)
	}

	// Verify legacy Store.SnapshotIndex() also allocates 0 bytes.
	_, legacyStore, _ := createTestStore(t)
	defer legacyStore.Close()
	legacySnap, err := legacyStore.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	legacyAllocs := testing.AllocsPerRun(1000, func() {
		idx, err := legacyStore.SnapshotIndex()
		if err != nil || idx != legacySnap.GetMetadata().GetIndex() {
			panic(fmt.Sprintf("SnapshotIndex=%d err=%v", idx, err))
		}
	})
	if legacyAllocs != 0 {
		t.Fatalf("Store.SnapshotIndex allocated %v times, want 0", legacyAllocs)
	}
}

func BenchmarkNodeGroupCheckpointIndexVsSnapshot(b *testing.B) {
	dir := filepath.Join(b.TempDir(), "node")
	options := NodeStoreOptions{
		SegmentBytes:       4 << 20,
		MaxWaveBytes:       256 << 10,
		MaxSegmentEvents:   256,
		RecentWaves:        64,
		MaxEntriesPerGroup: 64,
		ReaderSlots:        2,
		MaxGroups:          8,
	}
	snap := nodeSnapshot(1, 10, 2)
	snap.Data = bytes.Repeat([]byte("S"), 64<<10)
	store, err := CreateNodeStore(dir, testNodeIdentity(), testKey(), []NodeBootstrap{
		{Descriptor: testGroupDescriptor(1), Snapshot: snap},
	}, options)
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()
	view := store.Group(1)
	if _, err := view.FirstIndex(); err != nil {
		b.Fatal(err)
	}

	b.Run("CheckpointIndex", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			idx, err := view.CheckpointIndex()
			if err != nil || idx != 10 {
				b.Fatalf("CheckpointIndex=%d err=%v", idx, err)
			}
		}
	})
	b.Run("Snapshot", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			got, err := view.Snapshot()
			if err != nil || got.GetMetadata().GetIndex() != 10 {
				b.Fatalf("Snapshot err=%v", err)
			}
		}
	})
}

var _ = seglog.ErrBounds
