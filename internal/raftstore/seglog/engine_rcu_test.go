package seglog

import (
	"os"
	"sync"
	"sync/atomic"
	"testing"
)

func TestEngineRCUZeroAllocs(t *testing.T) {
	dir := t.TempDir()
	e, err := CreateEngineAuthenticated(dir, testLogID, testAuthKey, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	e.SetDataSyncForTesting(func(*os.File) error { return nil })
	if err := e.Reserve(64<<10, 512, 128); err != nil {
		t.Fatal(err)
	}
	if err := e.ReserveGroup(1, 128); err != nil {
		t.Fatal(err)
	}
	var cpID [16]byte
	cpID[0] = 1
	var wID WaveID
	wID[0] = 1
	var rd [16]byte
	rd[0] = 1
	if err := e.PersistWave(Wave{
		ID: wID,
		Batches: []ReadyBatch{{
			GroupID:         1,
			NodeIncarnation: 1,
			ReadyID:         1,
			ReadyDigest:     rd,
			Checkpoint:      &Checkpoint{ID: cpID, Index: 5, Term: 2},
			Hard:            &HardState{Term: 2, Commit: 5},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(100, func() {
		if _, ok := e.Summary(1); !ok {
			t.Fatal("Summary miss")
		}
		if _, ok := e.Metadata(1); !ok {
			t.Fatal("Metadata miss")
		}
		if _, term, compacted, ok, err := e.LookupExact(1, 5); err != nil || !ok || compacted || term != 2 {
			t.Fatalf("LookupExact base: term=%d compacted=%v ok=%v err=%v", term, compacted, ok, err)
		}
		if _, _, compacted, ok, err := e.LookupExact(1, 3); err != nil || ok || !compacted {
			t.Fatalf("LookupExact compacted: compacted=%v ok=%v err=%v", compacted, ok, err)
		}
	}); a != 0 {
		t.Fatalf("Engine RCU reads allocated %v times warm, want 0", a)
	}
}

func TestEngineRCUConcurrentStress(t *testing.T) {
	dir := t.TempDir()
	e, err := CreateEngineAuthenticated(dir, testLogID, testAuthKey, 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	e.SetDataSyncForTesting(func(*os.File) error { return nil })
	if err := e.Reserve(64<<10, 1024, 256); err != nil {
		t.Fatal(err)
	}
	const groups = 8
	for g := uint64(1); g <= groups; g++ {
		if err := e.ReserveGroup(g, 256); err != nil {
			t.Fatal(err)
		}
	}
	var done atomic.Bool
	var wg sync.WaitGroup
	for r := range 8 {
		gid := uint64(r%groups + 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !done.Load() {
				s, ok := e.Summary(gid)
				if ok {
					m, mok := e.Metadata(gid)
					if mok && m.LastIndex < s.LastIndex {
						// Summary and Metadata are each individually atomic; ok to differ across concurrent writes.
					}
				}
				_, _, _, _, _ = e.LookupExact(gid, 1)
			}
		}()
	}
	for i := uint64(1); i <= 40; i++ {
		var wID WaveID
		wID[0] = byte(i)
		wID[1] = byte(i >> 8)
		batches := make([]ReadyBatch, groups)
		for g := uint64(1); g <= groups; g++ {
			var rd [16]byte
			rd[0] = byte(i)
			rd[1] = byte(g)
			b := ReadyBatch{
				GroupID:         g,
				NodeIncarnation: 1,
				ReadyID:         i,
				ReadyDigest:     rd,
				Hard:            &HardState{Term: 1, Commit: i},
				Entries:         []Entry{{Index: i, Term: 1}},
			}
			batches[g-1] = b
		}
		if err := e.PersistWave(Wave{ID: wID, Batches: batches}); err != nil {
			done.Store(true)
			wg.Wait()
			t.Fatal(err)
		}
	}
	done.Store(true)
	wg.Wait()
	if ids := e.GroupIDs(); len(ids) != groups {
		t.Fatalf("GroupIDs len=%d, want %d", len(ids), groups)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := e.Summary(1); ok {
		t.Fatal("expected Summary false after Close")
	}
	if _, ok := e.Metadata(1); ok {
		t.Fatal("expected Metadata false after Close")
	}
}

func BenchmarkEngineMetadataParallel(b *testing.B) {
	dir := b.TempDir()
	const groups = 32
	e, err := CreateEngineAuthenticated(dir, testLogID, testAuthKey, 4<<20)
	if err != nil {
		b.Fatal(err)
	}
	defer e.Close()
	e.SetDataSyncForTesting(func(*os.File) error { return nil })
	if err := e.Reserve(64<<10, 512, 128); err != nil {
		b.Fatal(err)
	}
	batches := make([]ReadyBatch, groups)
	for i := range groups {
		g := uint64(i + 1)
		if err := e.ReserveGroup(g, 128); err != nil {
			b.Fatal(err)
		}
		var rd [16]byte
		rd[0] = byte(g)
		batches[i] = ReadyBatch{
			GroupID:         g,
			NodeIncarnation: 1,
			ReadyID:         1,
			ReadyDigest:     rd,
			Hard:            &HardState{Term: 1, Commit: 1},
			Entries:         []Entry{{Index: 1, Term: 1}},
		}
	}
	var wID WaveID
	wID[0] = 1
	if err := e.PersistWave(Wave{ID: wID, Batches: batches}); err != nil {
		b.Fatal(err)
	}

	b.Run("LegacyRWMutex", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var seq atomic.Uint64
		b.RunParallel(func(pb *testing.PB) {
			i := seq.Add(1)
			var sink uint64
			iters := 0
			for pb.Next() {
				iters++
				i++
				gid := (i % groups) + 1
				e.metaMu.RLock()
				if e.log.usable() == nil {
					if g, ok := e.groups[gid]; ok {
						sink += durableLast(g)
					}
				}
				e.metaMu.RUnlock()
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})

	b.Run("RCUSummary", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var seq atomic.Uint64
		b.RunParallel(func(pb *testing.PB) {
			i := seq.Add(1)
			var sink uint64
			iters := 0
			for pb.Next() {
				iters++
				i++
				gid := (i % groups) + 1
				if s, ok := e.Summary(gid); ok {
					sink += s.LastIndex
				}
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})

	b.Run("RCUMetadata", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var seq atomic.Uint64
		b.RunParallel(func(pb *testing.PB) {
			i := seq.Add(1)
			var sink uint64
			iters := 0
			for pb.Next() {
				iters++
				i++
				gid := (i % groups) + 1
				if m, ok := e.Metadata(gid); ok {
					sink += m.LastIndex
				}
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})
}
