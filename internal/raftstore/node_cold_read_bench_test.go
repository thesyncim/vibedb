package raftstore

import (
	"bytes"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
)

func setupColdEntriesBenchStore(b *testing.B, totalEntries, payloadBytes int) (*NodeStore, *GroupView) {
	b.Helper()
	dir := filepath.Join(b.TempDir(), "node")
	options := NodeStoreOptions{
		SegmentBytes:       24 << 20,
		MaxWaveBytes:       1 << 20,
		MaxSegmentEvents:   32 << 10,
		RecentWaves:        8 << 10,
		MaxEntriesPerGroup: MaxReadyEntries,
		ReaderSlots:        8,
		MaxGroups:          8,
	}
	store, err := CreateNodeStore(dir, testNodeIdentity(), testKey(), []NodeBootstrap{
		{Descriptor: testGroupDescriptor(1), Snapshot: nodeSnapshot(1, 1, 1)},
	}, options)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = store.Close() })
	store.SetDataSyncForTesting(func(*os.File) error { return nil })
	if _, err := store.BeginIncarnations([]uint64{1}); err != nil {
		b.Fatal(err)
	}
	payload := make([]byte, payloadBytes)
	for i := range payload {
		payload[i] = byte((i*31 + 17) & 0xff)
	}
	const batchSize = 64
	readyID := uint64(0)
	idx := uint64(2)
	for written := 0; written < totalEntries; written += batchSize {
		n := min(batchSize, totalEntries-written)
		entries := make([]*pb.Entry, n)
		for i := 0; i < n; i++ {
			p := append([]byte(nil), payload...)
			p[0] = byte(idx)
			p[1] = byte(idx >> 8)
			entries[i] = typedEntry(idx, 2, pb.EntryNormal, string(p))
			idx++
		}
		readyID++
		if err := store.Group(1).Persist(raftmodel.PersistBatch{
			NodeIncarnation: 1,
			ReadyID:         readyID,
			Entries:         entries,
			HardState:       hard(2, idx-1),
			MustSync:        true,
		}); err != nil {
			b.Fatal(err)
		}
		if written+n == totalEntries/2 {
			if err := store.engine.Rotate(nil); err != nil {
				b.Fatal(err)
			}
			if err := store.engine.WaitSeal(); err != nil {
				b.Fatal(err)
			}
		}
	}
	// Rotate and seal so entries reside in sealed segments as well.
	if err := store.engine.Rotate(nil); err != nil {
		b.Fatal(err)
	}
	if err := store.engine.WaitSeal(); err != nil {
		b.Fatal(err)
	}
	return store, store.Group(1)
}

func BenchmarkNodeStoreColdEntries(b *testing.B) {
	b.Run("sealed_range_1024_maxSize_64K", func(b *testing.B) {
		_, view := setupColdEntriesBenchStore(b, 1024, 192)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			got, err := view.Entries(2, 1026, 64<<10)
			if err != nil || len(got) == 0 {
				b.Fatalf("Entries: len=%d err=%v", len(got), err)
			}
		}
	})

	b.Run("sealed_range_2048_maxSize_4K", func(b *testing.B) {
		_, view := setupColdEntriesBenchStore(b, 2048, 192)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			got, err := view.Entries(2, 2050, 4<<10)
			if err != nil || len(got) == 0 {
				b.Fatalf("Entries: len=%d err=%v", len(got), err)
			}
		}
	})

	b.Run("sealed_batch_512_full", func(b *testing.B) {
		_, view := setupColdEntriesBenchStore(b, 512, 192)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			got, err := view.Entries(2, 514, math.MaxUint64)
			if err != nil || len(got) != 512 {
				b.Fatalf("Entries: len=%d err=%v", len(got), err)
			}
		}
	})
}

func BenchmarkNodeEntryCachePackCapacity(b *testing.B) {
	b.Run("64_groups_x_64_entries_128B", func(b *testing.B) {
		const (
			groups          = 64
			entriesPerGroup = 64
			payloadBytes    = 128
		)
		dir := filepath.Join(b.TempDir(), "node")
		options := NodeStoreOptions{
			SegmentBytes:       24 << 20,
			MaxWaveBytes:       1 << 20,
			MaxSegmentEvents:   32 << 10,
			RecentWaves:        8 << 10,
			MaxEntriesPerGroup: 256,
			ReaderSlots:        8,
			MaxGroups:          128,
		}
		store, err := CreateNodeStore(dir, testNodeIdentity(), testKey(), []NodeBootstrap{
			{Descriptor: testGroupDescriptor(1), Snapshot: nodeSnapshot(1, 1, 1)},
		}, options)
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = store.Close() })
		store.SetDataSyncForTesting(func(*os.File) error { return nil })
		if _, err := store.BeginIncarnations([]uint64{1}); err != nil {
			b.Fatal(err)
		}
		for g := 2; g <= groups; g++ {
			key := uint64(g)
			if _, err := store.RegisterGroupWithSnapshot(testGroupDescriptor(key), nodeSnapshot(key, 1, 1)); err != nil {
				b.Fatal(err)
			}
		}
		payload := string(bytes.Repeat([]byte("a"), payloadBytes))
		for g := 0; g < groups; g++ {
			key := uint64(g + 1)
			if _, err := store.Group(key).FirstIndex(); err != nil {
				b.Fatal(err)
			}
			entries := make([]*pb.Entry, entriesPerGroup)
			for i := 0; i < entriesPerGroup; i++ {
				entries[i] = typedEntry(uint64(i+2), 2, pb.EntryNormal, payload)
			}
			if err := store.Group(key).Persist(raftmodel.PersistBatch{
				NodeIncarnation: 1,
				ReadyID:         1,
				Entries:         entries,
				HardState:       hard(2, uint64(entriesPerGroup+1)),
				MustSync:        true,
			}); err != nil {
				b.Fatal(err)
			}
		}
		// Measure cache hit ratio across all 64 groups before benchmark loop.
		hits := 0
		for g := 0; g < groups; g++ {
			if _, ok, err := store.Group(uint64(g+1)).cachedEntries(2, uint64(entriesPerGroup+2), math.MaxUint64); err == nil && ok {
				hits++
			}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			key := uint64(i%groups + 1)
			got, err := store.Group(key).Entries(2, uint64(entriesPerGroup+2), math.MaxUint64)
			if err != nil || len(got) != entriesPerGroup {
				b.Fatalf("Entries(group=%d): len=%d err=%v", key, len(got), err)
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(hits)/float64(groups)*100.0, "hit-%")
	})

	b.Run("entries_8KiB_cached_read", func(b *testing.B) {
		dir := filepath.Join(b.TempDir(), "node")
		options := NodeStoreOptions{
			SegmentBytes:       8 << 20,
			MaxWaveBytes:       2 << 20,
			MaxSegmentEvents:   1024,
			RecentWaves:        256,
			MaxEntriesPerGroup: 128,
			ReaderSlots:        4,
			MaxGroups:          8,
		}
		store, err := CreateNodeStore(dir, testNodeIdentity(), testKey(), []NodeBootstrap{
			{Descriptor: testGroupDescriptor(1), Snapshot: nodeSnapshot(1, 1, 1)},
		}, options)
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = store.Close() })
		store.SetDataSyncForTesting(func(*os.File) error { return nil })
		if _, err := store.BeginIncarnations([]uint64{1}); err != nil {
			b.Fatal(err)
		}
		view := store.Group(1)
		if _, err := view.FirstIndex(); err != nil {
			b.Fatal(err)
		}
		payload := make([]byte, 8<<10)
		for i := range payload {
			payload[i] = byte((i*13 + 7) & 0xff)
		}
		entries := make([]*pb.Entry, 16)
		for i := range entries {
			entries[i] = typedEntry(uint64(i+2), 2, pb.EntryNormal, string(payload))
		}
		if err := view.Persist(raftmodel.PersistBatch{
			NodeIncarnation: 1,
			ReadyID:         1,
			Entries:         entries,
			HardState:       hard(2, 17),
			MustSync:        true,
		}); err != nil {
			b.Fatal(err)
		}
		_, hit, err := view.cachedEntries(2, 18, math.MaxUint64)
		if err != nil {
			b.Fatal(err)
		}
		hitPct := 0.0
		if hit {
			hitPct = 100.0
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			got, err := view.Entries(2, 18, math.MaxUint64)
			if err != nil || len(got) != len(entries) {
				b.Fatalf("Entries: len=%d err=%v", len(got), err)
			}
		}
		b.StopTimer()
		b.ReportMetric(hitPct, "hit-%")
	})
}
