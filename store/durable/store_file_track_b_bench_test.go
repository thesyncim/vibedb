package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func buildTrackBIndexedFile(
	tb testing.TB, dir string, docs int, opts Options,
) (string, Options) {
	tb.Helper()
	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		tb.Fatal(err)
	}
	for row := range docs {
		raw := fmt.Appendf(
			nil,
			`{"country":"c%03d","active":%t,"region":"r%02d","row":%d,"pad":"0123456789abcdef"}`,
			row%200, row&1 == 0, row%32, row,
		)
		if err := builder.Append([]byte(fmt.Sprintf("k%06d", row)), raw); err != nil {
			tb.Fatal(err)
		}
	}
	source, err := builder.Build()
	if err != nil {
		tb.Fatal(err)
	}
	path := filepath.Join(dir, "track_b_indexed.vibe")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o600)
	if err != nil {
		tb.Fatal(err)
	}
	defer file.Close()
	if _, err := CreateFromPrimary(source, file, opts); err != nil {
		tb.Fatal(err)
	}
	return path, opts
}

func BenchmarkLazyExactOpen(b *testing.B) {
	opts := Options{
		Backend:       BackendPortable,
		ResidentBytes: 64 << 20,
		Durability:    DurabilityBufferedVisible,
		Indexes: []store.IndexDefinition{
			{Name: "country", Paths: []string{"/country"}},
			{Name: "country_active", Paths: []string{"/country", "/active"}},
		},
	}
	path, opts := buildTrackBIndexedFile(b, b.TempDir(), 20_000, opts)
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		b.Fatal(err)
	}
	defer file.Close()

	b.Run("cold_open_and_close", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			coll, openErr := Open(file, opts)
			if openErr != nil {
				b.Fatal(openErr)
			}
			if closeErr := coll.Close(); closeErr != nil {
				b.Fatal(closeErr)
			}
		}
	})

	b.Run("cold_open_point_read", func(b *testing.B) {
		key := []byte("k010000")
		buf := make([]byte, 0, 256)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			coll, openErr := Open(file, opts)
			if openErr != nil {
				b.Fatal(openErr)
			}
			var found bool
			buf, found, openErr = coll.AppendRaw(buf[:0], key)
			if openErr != nil || !found {
				_ = coll.Close()
				b.Fatalf("AppendRaw found=%v err=%v", found, openErr)
			}
			if closeErr := coll.Close(); closeErr != nil {
				b.Fatal(closeErr)
			}
		}
	})

	b.Run("cold_open_and_first_exact_probe", func(b *testing.B) {
		needle := primaryExactTestNeedle(b, `"c042"`)
		masks := make([]store.Mask, 0, 128)
		var ws IndexWorkspace
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			coll, openErr := Open(file, opts)
			if openErr != nil {
				b.Fatal(openErr)
			}
			snap, snapErr := coll.Snapshot()
			if snapErr != nil {
				_ = coll.Close()
				b.Fatal(snapErr)
			}
			masks, snapErr = snap.AppendIndexMasksInto(masks[:0], &ws, "country", needle)
			if snapErr != nil || len(masks) == 0 {
				_ = snap.Close()
				_ = coll.Close()
				b.Fatalf("probe len=%d err=%v", len(masks), snapErr)
			}
			_ = snap.Close()
			if closeErr := coll.Close(); closeErr != nil {
				b.Fatal(closeErr)
			}
		}
	})
}

func BenchmarkIdleTableMemory(b *testing.B) {
	measure := func(b *testing.B, indexed bool, docs int) {
		opts := Options{
			Backend:       BackendPortable,
			ResidentBytes: 64 << 20,
			Durability:    DurabilityBufferedVisible,
		}
		if indexed {
			opts.Indexes = []store.IndexDefinition{
				{Name: "country", Paths: []string{"/country"}},
				{Name: "country_active", Paths: []string{"/country", "/active"}},
			}
		}
		const count = 8
		dir := b.TempDir()
		paths := make([]string, count)
		for i := range count {
			sub := filepath.Join(dir, fmt.Sprintf("t%d", i))
			if err := os.MkdirAll(sub, 0o700); err != nil {
				b.Fatal(err)
			}
			paths[i], _ = buildTrackBIndexedFile(b, sub, docs, opts)
		}

		var lastHeapPerColl, lastFreeScratchPerColl, lastCombinedPerColl float64
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			b.StopTimer()
			files := make([]*os.File, count)
			for i := range count {
				f, err := os.OpenFile(paths[i], os.O_RDWR, 0o600)
				if err != nil {
					b.Fatal(err)
				}
				files[i] = f
			}
			runtime.GC()
			runtime.GC()
			var before runtime.MemStats
			runtime.ReadMemStats(&before)
			b.StartTimer()

			colls := make([]*Table, count)
			for i := range count {
				c, err := Open(files[i], opts)
				if err != nil {
					b.Fatal(err)
				}
				colls[i] = c
			}

			b.StopTimer()
			runtime.GC()
			runtime.GC()
			var after runtime.MemStats
			runtime.ReadMemStats(&after)

			var heapDelta float64
			if after.HeapAlloc > before.HeapAlloc {
				heapDelta = float64(after.HeapAlloc-before.HeapAlloc) / count
			}
			var freeScratchExt uint64
			for _, c := range colls {
				st := c.Stats()
				freeScratchExt += st.FreeScratchCapacityBytes
			}
			lastHeapPerColl = heapDelta
			lastFreeScratchPerColl = float64(freeScratchExt) / count
			lastCombinedPerColl = lastHeapPerColl + lastFreeScratchPerColl

			for i := range count {
				_ = colls[i].Close()
				_ = files[i].Close()
			}
			b.StartTimer()
		}
		b.ReportMetric(lastHeapPerColl/1024, "idle-heap-KiB/coll")
		b.ReportMetric(lastFreeScratchPerColl/1024, "idle-freescratch-KiB/coll")
		b.ReportMetric(lastCombinedPerColl/1024, "idle-total-KiB/coll")
	}

	b.Run("unindexed_1k", func(b *testing.B) {
		measure(b, false, 1_000)
	})
	b.Run("indexed_10k", func(b *testing.B) {
		measure(b, true, 10_000)
	})
}

func BenchmarkMutationCombiner(b *testing.B) {
	b.Run("submit_warm", func(b *testing.B) {
		combiner := newPrimaryMutationCombiner(64, 64, 1<<20)
		coll := &Table{mutationCombiner: combiner}
		// Keep combiner marked running with a fast local drainer that exercises
		// submitPrimaryMutation + takePrimaryMutationGroup + completion signaling
		// without disk fsync noise.
		combiner.mu.Lock()
		combiner.running = true
		combiner.mu.Unlock()

		stop := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				combiner.mu.Lock()
				for len(combiner.queue) == 0 && !combiner.closed {
					combiner.mu.Unlock()
					select {
					case <-stop:
						return
					default:
						runtime.Gosched()
					}
					combiner.mu.Lock()
				}
				if combiner.closed {
					combiner.mu.Unlock()
					return
				}
				combiner.mu.Unlock()
				group := coll.takePrimaryMutationGroup()
				for i, req := range group {
					group[i] = nil
					req.created = true
					req.signal()
				}
			}
		}()

		key := []byte("bench-combiner-key-0001")
		val := []byte(`{"writer":1,"status":"ok","seq":12345}`)
		// Warm up pool/queue.
		for range 8 {
			if _, _, err := coll.submitPrimaryMutation(primaryMutationPut, key, val); err != nil {
				b.Fatal(err)
			}
		}

		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			created, _, err := coll.submitPrimaryMutation(primaryMutationPut, key, val)
			if err != nil || !created {
				b.Fatalf("submit created=%v err=%v", created, err)
			}
		}
		b.StopTimer()
		close(stop)
		combiner.stop()
		wg.Wait()
	})
}

func BenchmarkRepack(b *testing.B) {
	buildRepackSource := func(b *testing.B, docs int, padBytes int, opts Options) string {
		b.Helper()
		builder, err := store.NewBuilder(store.Options{})
		if err != nil {
			b.Fatal(err)
		}
		pad := strings.Repeat("x", padBytes)
		for row := range docs {
			raw := fmt.Appendf(nil, `{"id":%d,"pad":%q}`, row, pad)
			if err := builder.Append([]byte(fmt.Sprintf("rk%06d", row)), raw); err != nil {
				b.Fatal(err)
			}
		}
		built, err := builder.Build()
		if err != nil {
			b.Fatal(err)
		}
		srcPath := filepath.Join(b.TempDir(), "repack_src.vibe")
		srcFile, err := os.OpenFile(srcPath, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o600)
		if err != nil {
			b.Fatal(err)
		}
		defer srcFile.Close()
		if _, err := CreateFromPrimary(built, srcFile, opts); err != nil {
			b.Fatal(err)
		}
		return srcPath
	}

	b.Run("within_cap_bulk_2MiB", func(b *testing.B) {
		opts := Options{
			Backend:       BackendPortable,
			ResidentBytes: 64 << 20,
			Durability:    DurabilityBufferedVisible,
		}
		srcPath := buildRepackSource(b, 4_000, 480, opts)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			b.StopTimer()
			srcFile, err := os.OpenFile(srcPath, os.O_RDWR, 0o600)
			if err != nil {
				b.Fatal(err)
			}
			outPath := filepath.Join(b.TempDir(), "out.vibe")
			outFile, err := os.OpenFile(outPath, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o600)
			if err != nil {
				_ = srcFile.Close()
				b.Fatal(err)
			}
			b.StartTimer()
			rep, err := Repack(srcFile, outFile, opts)
			b.StopTimer()
			_ = outFile.Close()
			_ = srcFile.Close()
			if err != nil || rep.Documents != 4_000 {
				b.Fatalf("Repack docs=%d err=%v", rep.Documents, err)
			}
			b.StartTimer()
		}
	})

	b.Run("over_cap_streaming_18MiB", func(b *testing.B) {
		opts := Options{
			Backend:       BackendPortable,
			ResidentBytes: 64 << 20,
			Durability:    DurabilityBufferedVisible,
		}
		srcPath := buildRepackSource(b, 38_000, 480, opts)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			b.StopTimer()
			srcFile, err := os.OpenFile(srcPath, os.O_RDWR, 0o600)
			if err != nil {
				b.Fatal(err)
			}
			outPath := filepath.Join(b.TempDir(), "out.vibe")
			outFile, err := os.OpenFile(outPath, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o600)
			if err != nil {
				_ = srcFile.Close()
				b.Fatal(err)
			}
			b.StartTimer()
			rep, err := Repack(srcFile, outFile, opts)
			b.StopTimer()
			_ = outFile.Close()
			_ = srcFile.Close()
			if err != nil || rep.Documents != 38_000 {
				b.Fatalf("Repack docs=%d err=%v", rep.Documents, err)
			}
			b.StartTimer()
		}
	})
}
