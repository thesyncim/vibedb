package raftstore

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore/seglog"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestNodeStoreColdEntriesBoundedPreallocSlabIsolationAndWireSizeParity(t *testing.T) {
	if got := entriesInitialCap(0, 64<<10); got != 0 {
		t.Fatalf("entriesInitialCap(0, 64K) = %d, want 0", got)
	}
	if got := entriesInitialCap(1_000_000, 64<<10); got != 1024 {
		t.Fatalf("entriesInitialCap(1M, 64K) = %d, want 1024", got)
	}
	if got := entriesInitialCap(1_000_000, 0); got != 16 {
		t.Fatalf("entriesInitialCap(1M, 0) = %d, want 16", got)
	}
	if got := entriesInitialCap(5, math.MaxUint64); got != 5 {
		t.Fatalf("entriesInitialCap(5, MaxUint64) = %d, want 5", got)
	}
	if got := entriesInitialCap(1_000_000, math.MaxUint64); got > 4096 {
		t.Fatalf("entriesInitialCap(1M, MaxUint64) = %d, want <= 4096", got)
	}

	dir := filepath.Join(t.TempDir(), "node")
	options := NodeStoreOptions{
		SegmentBytes:       4 << 20,
		MaxWaveBytes:       1 << 20,
		MaxSegmentEvents:   2048,
		RecentWaves:        512,
		MaxEntriesPerGroup: 512,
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

	// Mix raw incompressible, LZ4-compressible, escaped-magic, empty, and large (>16KiB) payloads.
	magicPayload := append(append([]byte(nil), nodeExtentMagic[:]...), []byte("raw-magic-payload")...)
	emptyEntry := typedEntry(3, 2, pb.EntryNormal, "")
	emptyEntry.Data = nil
	wantEntries := []*pb.Entry{
		typedEntry(2, 2, pb.EntryNormal, "short-a"),
		emptyEntry,
		typedEntry(4, 2, pb.EntryConfChange, string(bytes.Repeat([]byte("compress-me-"), 80))),
		typedEntry(5, 2, pb.EntryConfChangeV2, string(magicPayload)),
		typedEntry(6, 2, pb.EntryNormal, string(bytes.Repeat([]byte("L"), 20<<10))),
		typedEntry(7, 2, pb.EntryNormal, "short-b"),
	}
	if err := store.Group(1).Persist(raftmodel.PersistBatch{
		NodeIncarnation: 1,
		ReadyID:         1,
		Entries:         wantEntries,
		HardState:       hard(2, 7),
		MustSync:        true,
	}); err != nil {
		t.Fatal(err)
	}
	// Rotate & seal so all reads go through the cold sealed path.
	if err := store.engine.Rotate(nil); err != nil {
		t.Fatal(err)
	}
	if err := store.engine.WaitSeal(); err != nil {
		t.Fatal(err)
	}

	view := store.Group(1)
	// Test exact maxSize cutoffs against proto.Size for every prefix boundary.
	cumSize := uint64(0)
	for i, e := range wantEntries {
		sz := uint64(proto.Size(e))
		if got := entryWireBytes(e.GetType(), e.GetTerm(), e.GetIndex(), len(e.GetData())); got != sz {
			t.Fatalf("entry %d entryWireBytes=%d != proto.Size=%d", i, got, sz)
		}
		cumSize += sz
		got, err := view.Entries(2, 8, cumSize)
		if err != nil {
			t.Fatalf("Entries(maxSize=%d): %v", cumSize, err)
		}
		if len(got) != i+1 {
			t.Fatalf("Entries(maxSize=%d) len=%d want=%d", cumSize, len(got), i+1)
		}
		for j := range got {
			if !proto.Equal(got[j], wantEntries[j]) {
				t.Fatalf("entry %d mismatch at cutoff %d", j, i)
			}
			// Verify 3-index slice cap prevents caller append from aliasing next entry.
			if cap(got[j].Data) != len(got[j].Data) {
				t.Fatalf("entry %d cap=%d != len=%d", j, cap(got[j].Data), len(got[j].Data))
			}
		}
	}

	// Verify caller mutation/append on one entry does not corrupt sibling entries in the same slab.
	all, err := view.Entries(2, 8, math.MaxUint64)
	if err != nil || len(all) != len(wantEntries) {
		t.Fatalf("Entries all: len=%d err=%v", len(all), err)
	}
	all[0].Data = append(all[0].Data, []byte("-MUTATED-")...)
	if !bytes.Equal(all[2].Data, wantEntries[2].Data) || !bytes.Equal(all[5].Data, wantEntries[5].Data) {
		t.Fatal("append to slab-packed entry corrupted sibling entry payload")
	}
}

func TestNodeStoreConcurrentPersistWaveAndUnlockedColdReads(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "node")
	options := NodeStoreOptions{
		SegmentBytes:       4 << 20,
		MaxWaveBytes:       1 << 20,
		MaxSegmentEvents:   4096,
		RecentWaves:        1024,
		MaxEntriesPerGroup: 512,
		ReaderSlots:        2,
		MaxGroups:          8,
	}
	store, err := CreateNodeStore(dir, testNodeIdentity(), testKey(), []NodeBootstrap{
		{Descriptor: testGroupDescriptor(10), Snapshot: nodeSnapshot(10, 1, 1)},
		{Descriptor: testGroupDescriptor(20), Snapshot: nodeSnapshot(20, 1, 1)},
	}, options)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	store.SetDataSyncForTesting(func(*os.File) error { return nil })
	store.engine.SetReclaimMinSegments(2)
	if _, err := store.BeginIncarnations([]uint64{1, 2}); err != nil {
		t.Fatal(err)
	}

	// Populate sealed history on group 1 so cold reads span multiple sealed segments.
	var g1Ready, g2Ready uint64
	g1Last := uint64(1)
	g2Last := uint64(1)
	for seg := 0; seg < 3; seg++ {
		entries := make([]*pb.Entry, 16)
		for i := range entries {
			g1Last++
			entries[i] = typedEntry(g1Last, 2, pb.EntryNormal, fmt.Sprintf("g1-entry-%04d-%s", g1Last, string(bytes.Repeat([]byte{'x'}, 120))))
		}
		g1Ready++
		if err := store.Group(1).Persist(raftmodel.PersistBatch{
			NodeIncarnation: 1,
			ReadyID:         g1Ready,
			Entries:         entries,
			HardState:       hard(2, g1Last),
			MustSync:        true,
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

	stop := make(chan struct{})
	errCh := make(chan error, 16)
	var wg sync.WaitGroup

	// Concurrent cold readers exercising Entries, ReadEntryInto, Term, Snapshot, InitialState.
	for worker := 0; worker < 6; worker++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			view1 := store.Group(1)
			view2 := store.Group(2)
			cipherBuf := make([]byte, options.MaxWaveBytes)
			plainBuf := make([]byte, options.MaxWaveBytes)
			for iter := 0; ; iter++ {
				select {
				case <-stop:
					return
				default:
				}
				first, err := view1.FirstIndex()
				if err != nil {
					errCh <- fmt.Errorf("FirstIndex: %v", err)
					return
				}
				last, err := view1.LastIndex()
				if err != nil {
					errCh <- fmt.Errorf("LastIndex: %v", err)
					return
				}
				if last >= first {
					hi := min(first+20, last+1)
					got, err := view1.Entries(first, hi, 4<<10)
					if err != nil && !errors.Is(err, raft.ErrCompacted) && !errors.Is(err, raft.ErrUnavailable) && !errors.Is(err, seglog.ErrBackpressure) {
						errCh <- fmt.Errorf("Entries(%d,%d): %v", first, hi, err)
						return
					}
					for _, e := range got {
						wantPrefix := fmt.Sprintf("g1-entry-%04d-", e.GetIndex())
						if !bytes.HasPrefix(e.GetData(), []byte(wantPrefix)) {
							errCh <- fmt.Errorf("entry %d corrupted payload prefix %q", e.GetIndex(), string(e.GetData()[:min(len(e.GetData()), 24)]))
							return
						}
					}
					target := first + uint64((id+iter)%int(last-first+1))
					borrowed, err := view1.ReadEntryInto(target, cipherBuf, plainBuf)
					if err != nil && !errors.Is(err, raft.ErrCompacted) && !errors.Is(err, raft.ErrUnavailable) && !errors.Is(err, seglog.ErrBackpressure) {
						errCh <- fmt.Errorf("ReadEntryInto(%d): %v", target, err)
						return
					}
					if err == nil {
						wantPrefix := fmt.Sprintf("g1-entry-%04d-", target)
						if !bytes.HasPrefix(borrowed.Data, []byte(wantPrefix)) {
							errCh <- fmt.Errorf("ReadEntryInto(%d) corrupted payload", target)
							return
						}
					}
					if _, err := view1.Term(target); err != nil && !errors.Is(err, raft.ErrCompacted) && !errors.Is(err, raft.ErrUnavailable) && !errors.Is(err, seglog.ErrBackpressure) {
						errCh <- fmt.Errorf("Term(%d): %v", target, err)
						return
					}
				}
				if _, err := view1.Snapshot(); err != nil {
					errCh <- fmt.Errorf("Snapshot(1): %v", err)
					return
				}
				if _, _, err := view2.InitialState(); err != nil {
					errCh <- fmt.Errorf("InitialState(2): %v", err)
					return
				}
			}
		}(worker)
	}

	// Writer continuously persists waves on groups 1 and 2, publishes checkpoints,
	// rotates segments, and reclaims dead prefixes concurrently with cold readers.
	for step := 0; step < 30; step++ {
		g1Last++
		g2Last++
		g1Ready++
		g2Ready++
		err := store.PersistWave([]NodeReady{
			{
				GroupID: 1,
				Batch: raftmodel.PersistBatch{
					NodeIncarnation: 1,
					ReadyID:         g1Ready,
					Entries:         []*pb.Entry{typedEntry(g1Last, 2, pb.EntryNormal, fmt.Sprintf("g1-entry-%04d-live", g1Last))},
					HardState:       hard(2, g1Last),
					MustSync:        true,
				},
			},
			{
				GroupID: 2,
				Batch: raftmodel.PersistBatch{
					NodeIncarnation: 1,
					ReadyID:         g2Ready,
					Entries:         []*pb.Entry{typedEntry(g2Last, 2, pb.EntryNormal, fmt.Sprintf("g2-entry-%04d-live", g2Last))},
					HardState:       hard(2, g2Last),
					MustSync:        true,
				},
			},
		})
		if err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("PersistWave step=%d: %v", step, err)
		}
		if step%10 == 9 {
			if err := store.publishGroupCheckpointSequenced(1, nodeSnapshot(10, g1Last-5, 2)); err != nil {
				close(stop)
				wg.Wait()
				t.Fatalf("publishGroupCheckpointSequenced(1): %v", err)
			}
			if err := store.publishGroupCheckpointSequenced(2, nodeSnapshot(20, g2Last-5, 2)); err != nil {
				close(stop)
				wg.Wait()
				t.Fatalf("publishGroupCheckpointSequenced(2): %v", err)
			}
			for {
				if rotErr := store.engine.Rotate(nil); errors.Is(rotErr, seglog.ErrBackpressure) {
					_ = store.engine.WaitSeal()
					time.Sleep(time.Millisecond)
					continue
				} else if rotErr != nil {
					close(stop)
					wg.Wait()
					t.Fatalf("Rotate: %v", rotErr)
				}
				break
			}
			if err := store.engine.WaitSeal(); err != nil {
				close(stop)
				wg.Wait()
				t.Fatalf("WaitSeal: %v", err)
			}
			_ = store.ReclaimDeadNodeLogPrefix()
		}
	}

	close(stop)
	wg.Wait()
	close(errCh)
	for rErr := range errCh {
		t.Fatal(rErr)
	}
}
