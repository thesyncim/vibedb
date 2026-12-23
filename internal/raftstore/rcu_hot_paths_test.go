package raftstore

import (
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
)

func TestStoreAndNodeStoreRCUZeroAllocs(t *testing.T) {
	// Standalone Store RCU zero-alloc gates.
	path := filepath.Join(t.TempDir(), "rcu.wal")
	options := testOptions()
	options.allowSmallBounds = true
	options.MaxRecordBytes = 64 << 10
	options.MaxLiveBytes = 64 << 10
	options.MaxFileBytes = 4 << 20
	options.ops.sync = func(*os.File) error { return nil }
	s, err := Create(path, testIdentity(), testKey(), testBootstrap(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	inc, err := s.BeginIncarnation()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Persist(raftmodel.PersistBatch{
		NodeIncarnation: inc, ReadyID: 1, HardState: hard(2, 2),
		Entries: []*pb.Entry{entry(2, 2, "rcu-entry")}, MustSync: true,
	}); err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(100, func() {
		_ = s.Metrics()
		_, _ = s.DurableCommit()
		_, _, _ = s.LogBounds()
		_, _ = s.LastIndex()
		_, _ = s.FirstIndex()
		_, _ = s.Term(2)
		_, _ = s.SnapshotIndex()
		_ = s.TopologyRecoveryEpoch()
		_ = s.RecoveredTornCurrentSlot()
		_ = s.SyncCount()
		_, _ = s.FrozenLogView()
		_, _ = s.CapacityProfile()
		_, _ = s.ReserveReadyCount(4)
		_ = s.RemainingBytes()
	}); a != 0 {
		t.Fatalf("Store RCU reads allocated %v times warm, want 0", a)
	}

	// NodeStore + GroupView RCU zero-alloc gates.
	dir := filepath.Join(t.TempDir(), "node")
	nopts := NodeStoreOptions{
		SegmentBytes:       1 << 20,
		MaxWaveBytes:       256 << 10,
		MaxSegmentEvents:   512,
		RecentWaves:        256,
		MaxEntriesPerGroup: 128,
		ReaderSlots:        4,
		MaxGroups:          16,
	}
	d1 := testGroupDescriptor(1)
	ns, err := CreateNodeStore(dir, testNodeIdentity(), testKey(), []NodeBootstrap{
		{Descriptor: d1, Snapshot: nodeSnapshot(1, 1, 1)},
	}, nopts)
	if err != nil {
		t.Fatal(err)
	}
	defer ns.Close()
	ns.SetDataSyncForTesting(func(*os.File) error { return nil })
	if _, err := ns.BeginIncarnations([]uint64{1}); err != nil {
		t.Fatal(err)
	}
	gv := ns.Group(1)
	checkZero := func(name string, fn func()) {
		if a := testing.AllocsPerRun(100, fn); a != 0 {
			t.Errorf("%s allocated %v times warm, want 0", name, a)
		}
	}
	checkZero("GroupByID", func() {
		if _, ok := ns.GroupByID(d1.GroupID); !ok {
			t.Fatal("GroupByID miss")
		}
	})
	checkZero("Descriptor", func() {
		if _, err := gv.Descriptor(); err != nil {
			t.Fatal(err)
		}
	})
	checkZero("NodeIncarnation", func() {
		if _, err := gv.NodeIncarnation(); err != nil {
			t.Fatal(err)
		}
	})
	checkZero("NodeIdentity", func() {
		if _, err := gv.NodeIdentity(); err != nil {
			t.Fatal(err)
		}
	})
	checkZero("CapacityProfile", func() {
		if _, err := gv.CapacityProfile(); err != nil {
			t.Fatal(err)
		}
	})
	checkZero("CheckpointIndex", func() {
		if _, err := gv.CheckpointIndex(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestStoreAndNodeStoreRCUConcurrentStress(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stress.wal")
	options := testOptions()
	options.allowSmallBounds = true
	options.MaxRecordBytes = 64 << 10
	options.MaxLiveBytes = 256 << 10
	options.MaxFileBytes = 8 << 20
	options.ops.sync = func(*os.File) error { return nil }
	s, err := Create(path, testIdentity(), testKey(), testBootstrap(), options)
	if err != nil {
		t.Fatal(err)
	}
	inc, err := s.BeginIncarnation()
	if err != nil {
		t.Fatal(err)
	}
	var done atomic.Bool
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !done.Load() {
				last, commit, err := s.LogBounds()
				if err == nil && commit > last {
					t.Errorf("commit %d > last %d", commit, last)
				}
				_, _ = s.LastIndex()
				_, _ = s.FirstIndex()
				_, _ = s.DurableCommit()
				_ = s.Metrics()
				_, _ = s.ReserveReadyCount(1)
				if last >= 2 {
					_, _ = s.Term(last)
				}
			}
		}()
	}
	for i := uint64(1); i <= 40; i++ {
		idx := i + 1
		if err := s.Persist(raftmodel.PersistBatch{
			NodeIncarnation: inc, ReadyID: i, HardState: hard(2, idx),
			Entries: []*pb.Entry{entry(idx, 2, "stress")}, MustSync: false,
		}); err != nil {
			done.Store(true)
			wg.Wait()
			t.Fatal(err)
		}
	}
	done.Store(true)
	wg.Wait()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.LastIndex(); err != ErrClosed {
		t.Fatalf("expected ErrClosed after Close, got %v", err)
	}

	// NodeStore concurrent read/write/close stress.
	dir := filepath.Join(t.TempDir(), "node")
	nopts := NodeStoreOptions{
		SegmentBytes:       1 << 20,
		MaxWaveBytes:       256 << 10,
		MaxSegmentEvents:   512,
		RecentWaves:        256,
		MaxEntriesPerGroup: 128,
		ReaderSlots:        4,
		MaxGroups:          16,
	}
	d1 := testGroupDescriptor(1)
	d2 := testGroupDescriptor(2)
	ns, err := CreateNodeStore(dir, testNodeIdentity(), testKey(), []NodeBootstrap{
		{Descriptor: d1, Snapshot: nodeSnapshot(1, 1, 1)},
		{Descriptor: d2, Snapshot: nodeSnapshot(2, 1, 1)},
	}, nopts)
	if err != nil {
		t.Fatal(err)
	}
	ns.SetDataSyncForTesting(func(*os.File) error { return nil })
	incs, err := ns.BeginIncarnations([]uint64{1, 2})
	if err != nil {
		t.Fatal(err)
	}
	done.Store(false)
	for g := range 8 {
		gid := d1.GroupID
		key := uint64(1)
		if g%2 == 1 {
			gid = d2.GroupID
			key = 2
		}
		gv := ns.Group(key)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !done.Load() {
				_, _ = ns.GroupByID(gid)
				_, _ = gv.Descriptor()
				_, _ = gv.NodeIncarnation()
				_, _ = gv.NodeIdentity()
				_, _ = gv.CapacityProfile()
				_, _ = gv.CheckpointIndex()
			}
		}()
	}
	for i := uint64(1); i <= 25; i++ {
		if err := ns.PersistWave([]NodeReady{
			{GroupID: 1, Batch: raftmodel.PersistBatch{NodeIncarnation: incs[0].Incarnation, ReadyID: i, HardState: hard(2, i+1), Entries: []*pb.Entry{entry(i+1, 2, "w")}}},
			{GroupID: 2, Batch: raftmodel.PersistBatch{NodeIncarnation: incs[1].Incarnation, ReadyID: i, HardState: hard(2, i+1), Entries: []*pb.Entry{entry(i+1, 2, "w")}}},
		}); err != nil {
			done.Store(true)
			wg.Wait()
			t.Fatal(err)
		}
	}
	done.Store(true)
	wg.Wait()
	if err := ns.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := ns.Group(1).Descriptor(); err != ErrClosed {
		t.Fatalf("expected ErrClosed after Close, got %v", err)
	}
}

func BenchmarkStoreReadParallel(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench.wal")
	options := testOptions()
	options.allowSmallBounds = true
	options.MaxRecordBytes = 64 << 10
	options.MaxLiveBytes = 64 << 10
	options.MaxFileBytes = 4 << 20
	options.ops.sync = func(*os.File) error { return nil }
	s, err := Create(path, testIdentity(), testKey(), testBootstrap(), options)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	inc, err := s.BeginIncarnation()
	if err != nil {
		b.Fatal(err)
	}
	if err := s.Persist(raftmodel.PersistBatch{
		NodeIncarnation: inc, ReadyID: 1, HardState: hard(2, 2),
		Entries: []*pb.Entry{entry(2, 2, "bench")}, MustSync: true,
	}); err != nil {
		b.Fatal(err)
	}

	b.Run("LegacyRWMutex", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink uint64
			iters := 0
			for pb.Next() {
				iters++
				s.mu.RLock()
				if s.checkLocked() == nil {
					sink += s.image.last + s.image.hard.GetCommit()
				}
				s.mu.RUnlock()
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})

	b.Run("RCULogBounds", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink uint64
			iters := 0
			for pb.Next() {
				iters++
				last, commit, err := s.LogBounds()
				if err == nil {
					sink += last + commit
				}
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})
}

func BenchmarkNodeStoreReadParallel(b *testing.B) {
	dir := filepath.Join(b.TempDir(), "node")
	const groups = 8
	nopts := NodeStoreOptions{
		SegmentBytes:       1 << 20,
		MaxWaveBytes:       256 << 10,
		MaxSegmentEvents:   512,
		RecentWaves:        256,
		MaxEntriesPerGroup: 128,
		ReaderSlots:        4,
		MaxGroups:          groups * 2,
	}
	boots := make([]NodeBootstrap, groups)
	descs := make([]GroupDescriptor, groups)
	for i := range groups {
		descs[i] = testGroupDescriptor(uint64(i + 1))
		boots[i] = NodeBootstrap{Descriptor: descs[i], Snapshot: nodeSnapshot(uint64(i+1), 1, 1)}
	}
	ns, err := CreateNodeStore(dir, testNodeIdentity(), testKey(), boots, nopts)
	if err != nil {
		b.Fatal(err)
	}
	defer ns.Close()
	ids := make([]uint64, groups)
	for i := range groups {
		ids[i] = uint64(i + 1)
	}
	if _, err := ns.BeginIncarnations(ids); err != nil {
		b.Fatal(err)
	}
	views := make([]*GroupView, groups)
	for i := range groups {
		views[i] = ns.Group(uint64(i + 1))
	}

	b.Run("LegacyRWMutex", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var seq atomic.Uint64
		b.RunParallel(func(pb *testing.PB) {
			i := int(seq.Add(1) % groups)
			var sink uint64
			iters := 0
			for pb.Next() {
				iters++
				i = (i + 1) % groups
				ns.stateMu.RLock()
				if ns.usableReadLocked() == nil {
					if d, ok := ns.descriptorForLogKey(uint64(i + 1)); ok {
						sink += d.LogKey
					}
				}
				ns.stateMu.RUnlock()
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})

	b.Run("RCUDescriptorAndIncarnation", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var seq atomic.Uint64
		b.RunParallel(func(pb *testing.PB) {
			i := int(seq.Add(1) % groups)
			var sink uint64
			iters := 0
			for pb.Next() {
				iters++
				i = (i + 1) % groups
				d, err := views[i].Descriptor()
				if err == nil {
					sink += d.LogKey
				}
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})

	b.Run("RCUGroupByID", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var seq atomic.Uint64
		b.RunParallel(func(pb *testing.PB) {
			i := int(seq.Add(1) % groups)
			var sink uint64
			iters := 0
			for pb.Next() {
				iters++
				i = (i + 1) % groups
				if gv, ok := ns.GroupByID(descs[i].GroupID); ok {
					sink += gv.group
				}
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})
}
