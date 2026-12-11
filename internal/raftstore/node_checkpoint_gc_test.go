package raftstore

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore/seglog"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestParseGroupCheckpointArtifactStrict(t *testing.T) {
	id := [16]byte{0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x10, 0x32, 0x54, 0x76, 0x98, 0xba, 0xdc, 0xfe}
	finalName := nodeCheckpointName(42, id)
	group, gotID, isTemp, ok := parseGroupCheckpointArtifact(finalName)
	if !ok || isTemp || group != 42 || gotID != id {
		t.Fatalf("parse final %q = (%d, %x, temp=%v, ok=%v)", finalName, group, gotID, isTemp, ok)
	}
	tmpName := "." + finalName + ".tmp"
	group, gotID, isTemp, ok = parseGroupCheckpointArtifact(tmpName)
	if !ok || !isTemp || group != 42 || gotID != id {
		t.Fatalf("parse tmp %q = (%d, %x, temp=%v, ok=%v)", tmpName, group, gotID, isTemp, ok)
	}

	for _, reject := range []string{
		descriptorCatalogName(id),
		"." + descriptorCatalogName(id) + ".tmp",
		"README.txt",
		"000000000000002a-0123456789ABCDEF1032547698badcfe.chk", // uppercase hex
		"000000000000002a-short.chk",
		".000000000000002a-0123456789abcdef1032547698badcfe.chk", // leading dot without .tmp
		"000000000000002a-0123456789abcdef1032547698badcfe.chk.tmp",
		"",
	} {
		if _, _, _, ok := parseGroupCheckpointArtifact(reject); ok {
			t.Fatalf("unexpectedly accepted non-group artifact %q", reject)
		}
	}
}

func TestNodeCheckpointGCReclaimsSupersededRetiredAndOrphanTempFiles(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "node")
	options := NodeStoreOptions{
		SegmentBytes:       4 << 20,
		MaxWaveBytes:       1 << 20,
		MaxSegmentEvents:   512,
		RecentWaves:        128,
		MaxEntriesPerGroup: 64,
		ReaderSlots:        2,
		MaxGroups:          16,
	}
	d1 := testGroupDescriptor(1)
	d2 := testGroupDescriptor(2)
	d3 := testGroupDescriptor(3)
	store, err := CreateNodeStore(dir, testNodeIdentity(), testKey(), []NodeBootstrap{
		{Descriptor: d1, Snapshot: nodeSnapshot(1, 1, 1)},
		{Descriptor: d2, Snapshot: nodeSnapshot(2, 1, 1)},
	}, options)
	if err != nil {
		t.Fatal(err)
	}
	store.SetDataSyncForTesting(func(*os.File) error { return nil })
	if _, err := store.BeginIncarnations([]uint64{1, 2}); err != nil {
		t.Fatal(err)
	}
	inc3, err := store.RegisterGroupWithSnapshot(d3, nodeSnapshot(3, 1, 1))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.CheckpointDescriptorCatalog(); err != nil {
		t.Fatal(err)
	}
	catalogMeta, _ := store.engine.Metadata(nodeDescriptorGroup)
	catalogFile := descriptorCatalogName(catalogMeta.Checkpoint.ID)

	cpDir := filepath.Join(dir, nodeCheckpointDir)
	g1Meta0, _ := store.engine.Metadata(1)
	g1FirstFile := nodeCheckpointName(1, g1Meta0.Checkpoint.ID)
	g3Meta, _ := store.engine.Metadata(inc3.GroupID)
	g3File := nodeCheckpointName(inc3.GroupID, g3Meta.Checkpoint.ID)

	// Persist entries on group 1 and advance through multiple checkpoints.
	for i := uint64(2); i <= 6; i++ {
		if err := store.Group(1).Persist(raftmodel.PersistBatch{
			NodeIncarnation: 1,
			ReadyID:         i - 1,
			Entries:         []*pb.Entry{typedEntry(i, 2, pb.EntryNormal, fmt.Sprintf("v-%d", i))},
			HardState:       hard(2, i),
			MustSync:        true,
		}); err != nil {
			t.Fatal(err)
		}
	}
	snap1A := nodeSnapshot(1, 3, 2)
	snap1A.Data = []byte("snap-1-a")
	if err := store.publishGroupCheckpointSequenced(1, snap1A); err != nil {
		t.Fatal(err)
	}
	g1MetaA, _ := store.engine.Metadata(1)
	g1FileA := nodeCheckpointName(1, g1MetaA.Checkpoint.ID)
	if _, err := os.Stat(filepath.Join(cpDir, g1FirstFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("superseded initial checkpoint %s still exists: %v", g1FirstFile, err)
	}

	snap1B := nodeSnapshot(1, 5, 2)
	snap1B.Data = []byte("snap-1-b")
	if err := store.publishGroupCheckpointSequenced(1, snap1B); err != nil {
		t.Fatal(err)
	}
	g1MetaB, _ := store.engine.Metadata(1)
	g1FileB := nodeCheckpointName(1, g1MetaB.Checkpoint.ID)
	if _, err := os.Stat(filepath.Join(cpDir, g1FileA)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("superseded checkpoint %s still exists: %v", g1FileA, err)
	}
	if _, err := os.Stat(filepath.Join(cpDir, g1FileB)); err != nil {
		t.Fatalf("active checkpoint %s missing: %v", g1FileB, err)
	}

	// Also verify snapshot-carrying PersistWave reclaims its superseded checkpoint.
	snap1C := nodeSnapshot(1, 6, 2)
	snap1C.Data = []byte("snap-1-c")
	if err := store.Group(1).Persist(raftmodel.PersistBatch{
		NodeIncarnation: 1,
		ReadyID:         6,
		Snapshot:        snap1C,
		HardState:       hard(2, 6),
		MustSync:        true,
	}); err != nil {
		t.Fatal(err)
	}
	g1MetaC, _ := store.engine.Metadata(1)
	g1FileC := nodeCheckpointName(1, g1MetaC.Checkpoint.ID)
	if _, err := os.Stat(filepath.Join(cpDir, g1FileB)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("superseded checkpoint %s after snapshot Persist still exists: %v", g1FileB, err)
	}

	// Retire group 3 and verify its checkpoint file is immediately reclaimed.
	if err := store.RetireGroup(d3.GroupID); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(cpDir, g3File)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retired group checkpoint %s still exists: %v", g3File, err)
	}

	// Plant orphaned .chk.tmp, unreferenced .chk, and an unrelated marker file,
	// then run MaintainNodeLog() through a sequencer.
	orphanFinal := nodeCheckpointName(1, [16]byte{0xde, 0xad, 0xbe, 0xef})
	orphanTmp := "." + nodeCheckpointName(2, [16]byte{0xba, 0xad, 0xf0, 0x0d}) + ".tmp"
	foreignName := "keep-unrelated-file.note"
	for _, name := range []string{orphanFinal, orphanTmp, foreignName} {
		if err := os.WriteFile(filepath.Join(cpDir, name), []byte("junk"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	q, err := NewNodeSubmissionSequencer(store, 8)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.MaintainNodeLog(); err != nil && !errors.Is(err, seglog.ErrBounds) {
		t.Fatalf("MaintainNodeLog: %v", err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}

	for _, gone := range []string{orphanFinal, orphanTmp} {
		if _, err := os.Stat(filepath.Join(cpDir, gone)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("orphan %s survived MaintainNodeLog: %v", gone, err)
		}
	}
	g2Meta, _ := store.engine.Metadata(2)
	g2File := nodeCheckpointName(2, g2Meta.Checkpoint.ID)
	// Descriptor catalog may have advanced during MaintainNodeLog; re-read latest ID.
	catalogMeta2, _ := store.engine.Metadata(nodeDescriptorGroup)
	catalogFile2 := descriptorCatalogName(catalogMeta2.Checkpoint.ID)
	for _, kept := range []string{g1FileC, g2File, catalogFile2, foreignName} {
		if _, err := os.Stat(filepath.Join(cpDir, kept)); err != nil {
			t.Fatalf("expected file %s missing after GC (initial catalog %s): %v", kept, catalogFile, err)
		}
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Plant crash orphans before OpenNodeStore and verify startup recovery reclaims them.
	startupOrphanFinal := nodeCheckpointName(99, [16]byte{0xaa, 0xbb})
	startupOrphanTmp := "." + nodeCheckpointName(1, [16]byte{0xcc, 0xdd}) + ".tmp"
	for _, name := range []string{startupOrphanFinal, startupOrphanTmp} {
		if err := os.WriteFile(filepath.Join(cpDir, name), []byte("crash-orphan"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	reopened, err := OpenNodeStore(dir, testNodeIdentity(), testKey(), options)
	if err != nil {
		t.Fatalf("OpenNodeStore: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	for _, gone := range []string{startupOrphanFinal, startupOrphanTmp} {
		if _, err := os.Stat(filepath.Join(cpDir, gone)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("startup orphan %s survived OpenNodeStore: %v", gone, err)
		}
	}
	gotSnap1, err := reopened.Group(1).Snapshot()
	if err != nil || !proto.Equal(gotSnap1, snap1C) {
		t.Fatalf("recovered group 1 snapshot mismatch: err=%v", err)
	}
	gotSnap2, err := reopened.Group(2).Snapshot()
	if err != nil || !proto.Equal(gotSnap2, nodeSnapshot(2, 1, 1)) {
		t.Fatalf("recovered group 2 snapshot mismatch: err=%v", err)
	}
}

func TestNodeCheckpointGCPreservesInFlightPublishAndConcurrentReaders(t *testing.T) {
	for _, pausePhase := range []CheckpointPhase{CheckpointTempWritten, CheckpointRenamed, CheckpointBeforeLogReference} {
		t.Run(fmt.Sprintf("phase_%d", pausePhase), func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "node")
			options := NodeStoreOptions{
				SegmentBytes:       4 << 20,
				MaxWaveBytes:       1 << 20,
				MaxSegmentEvents:   256,
				RecentWaves:        64,
				MaxEntriesPerGroup: 64,
				ReaderSlots:        2,
				MaxGroups:          8,
			}
			store, err := CreateNodeStore(dir, testNodeIdentity(), testKey(), []NodeBootstrap{
				{Descriptor: testGroupDescriptor(10), Snapshot: nodeSnapshot(10, 1, 1)},
			}, options)
			if err != nil {
				t.Fatal(err)
			}
			store.SetDataSyncForTesting(func(*os.File) error { return nil })
			if _, err := store.BeginIncarnations([]uint64{1}); err != nil {
				t.Fatal(err)
			}
			if err := store.Group(1).Persist(raftmodel.PersistBatch{
				NodeIncarnation: 1,
				ReadyID:         1,
				Entries:         []*pb.Entry{typedEntry(2, 2, pb.EntryNormal, "entry-2")},
				HardState:       hard(2, 2),
				MustSync:        true,
			}); err != nil {
				t.Fatal(err)
			}

			entered := make(chan struct{})
			release := make(chan struct{})
			var once sync.Once
			store.SetCheckpointPhaseHookForTesting(func(got CheckpointPhase) error {
				if got == pausePhase {
					once.Do(func() { close(entered) })
					<-release
				}
				return nil
			})

			snap := nodeSnapshot(10, 2, 2)
			snap.Data = []byte(fmt.Sprintf("in-flight-snapshot-phase-%d", pausePhase))
			pubDone := make(chan error, 1)
			go func() {
				pubDone <- store.publishGroupCheckpointSequenced(1, snap)
			}()

			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				close(release)
				t.Fatal("timed out waiting for checkpoint hook")
			}

			// Run GC multiple times while publishCheckpoint is paused mid-flight
			// BEFORE the log reference exists in seglog!
			for i := 0; i < 3; i++ {
				if err := store.ReclaimCheckpoints(); err != nil {
					close(release)
					<-pubDone
					t.Fatalf("ReclaimCheckpoints during in-flight publish: %v", err)
				}
			}

			close(release)
			if err := <-pubDone; err != nil {
				t.Fatalf("publishGroupCheckpointSequenced failed after concurrent GC: %v", err)
			}
			store.SetCheckpointPhaseHookForTesting(nil)

			got, err := store.Group(1).Snapshot()
			if err != nil || !proto.Equal(got, snap) {
				t.Fatalf("Snapshot after in-flight GC: err=%v", err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := OpenNodeStore(dir, testNodeIdentity(), testKey(), options)
			if err != nil {
				t.Fatalf("OpenNodeStore: %v", err)
			}
			defer func() { _ = reopened.Close() }()
			got2, err := reopened.Group(1).Snapshot()
			if err != nil || !proto.Equal(got2, snap) {
				t.Fatalf("reopened Snapshot mismatch: err=%v", err)
			}
		})
	}

	// Stress concurrent Snapshot/InitialState readers racing rapid checkpoint
	// advancement and explicit ReclaimCheckpoints calls under -race.
	t.Run("concurrent_readers_and_gc", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "node")
		options := NodeStoreOptions{
			SegmentBytes:       4 << 20,
			MaxWaveBytes:       1 << 20,
			MaxSegmentEvents:   512,
			RecentWaves:        128,
			MaxEntriesPerGroup: 128,
			ReaderSlots:        2,
			MaxGroups:          8,
		}
		store, err := CreateNodeStore(dir, testNodeIdentity(), testKey(), []NodeBootstrap{
			{Descriptor: testGroupDescriptor(10), Snapshot: nodeSnapshot(10, 1, 1)},
		}, options)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = store.Close() }()
		store.SetDataSyncForTesting(func(*os.File) error { return nil })
		if _, err := store.BeginIncarnations([]uint64{1}); err != nil {
			t.Fatal(err)
		}
		entries := make([]*pb.Entry, 40)
		for i := range entries {
			entries[i] = typedEntry(uint64(i+2), 2, pb.EntryNormal, fmt.Sprintf("e-%d", i))
		}
		if err := store.Group(1).Persist(raftmodel.PersistBatch{
			NodeIncarnation: 1,
			ReadyID:         1,
			Entries:         entries,
			HardState:       hard(2, 41),
			MustSync:        true,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.Group(1).FirstIndex(); err != nil {
			t.Fatal(err)
		}

		stop := make(chan struct{})
		errCh := make(chan error, 8)
		var wg sync.WaitGroup
		for r := 0; r < 4; r++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				view := store.Group(1)
				for {
					select {
					case <-stop:
						return
					default:
					}
					if _, err := view.Snapshot(); err != nil {
						errCh <- fmt.Errorf("Snapshot: %v", err)
						return
					}
					if _, _, err := view.InitialState(); err != nil {
						errCh <- fmt.Errorf("InitialState: %v", err)
						return
					}
				}
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if err := store.ReclaimCheckpoints(); err != nil {
					errCh <- fmt.Errorf("ReclaimCheckpoints: %v", err)
					return
				}
			}
		}()

		for idx := uint64(2); idx <= 30; idx++ {
			snap := nodeSnapshot(10, idx, 2)
			snap.Data = []byte(fmt.Sprintf("checkpoint-data-%d", idx))
			if err := store.publishGroupCheckpointSequenced(1, snap); err != nil {
				close(stop)
				wg.Wait()
				t.Fatalf("publishGroupCheckpointSequenced(%d): %v", idx, err)
			}
		}

		close(stop)
		wg.Wait()
		close(errCh)
		for e := range errCh {
			t.Fatal(e)
		}

		// After final GC, exactly 1 group checkpoint file must remain.
		if err := store.ReclaimCheckpoints(); err != nil {
			t.Fatal(err)
		}
		files, err := os.ReadDir(filepath.Join(dir, nodeCheckpointDir))
		if err != nil {
			t.Fatal(err)
		}
		groupFiles := 0
		for _, f := range files {
			if _, _, _, ok := parseGroupCheckpointArtifact(f.Name()); ok {
				groupFiles++
			}
		}
		if groupFiles != 1 {
			t.Fatalf("remaining group checkpoint files = %d, want 1", groupFiles)
		}
	})
}
