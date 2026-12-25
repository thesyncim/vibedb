package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func makeBenchRow(id, seq int, padLen int) []byte {
	pad := bytes.Repeat([]byte("a"), padLen)
	return fmt.Appendf(nil, `{"id":%08d,"seq":%08d,"status":"active","payload":"%s"}`, id, seq, pad)
}

func writeDigits8(dst []byte, off int, v uint64) {
	for i := 7; i >= 0; i-- {
		dst[off+i] = byte('0' + v%10)
		v /= 10
	}
}

func TestMVCCDeltaRingHistoricalReconstruction(t *testing.T) {
	ring, err := NewMVCCDeltaRing(MVCCDeltaRingConfig{
		MaxKeys:         64,
		MaxEntries:      256,
		KeyArenaBytes:   8 << 10,
		RowArenaBytes:   64 << 10,
		DeltaArenaBytes: 64 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}

	type snapState struct {
		val     []byte
		present bool
	}
	history := make(map[string][]snapState)
	maxGen := uint64(40)
	keys := []string{"k1", "k2", "k3", "k4", "hot"}
	for _, k := range keys {
		history[k] = make([]snapState, maxGen+1)
	}

	var scratch MVCCDeltaScratch
	// Deterministic sequence mixing insert, same-len single-span, same-len multi-span,
	// grow, shrink, no-op, delete, re-insert, and full incompressible rewrite.
	rng := rand.New(rand.NewSource(42))
	cur := make(map[string]snapState)
	for gen := uint64(1); gen <= maxGen; gen++ {
		// Copy previous snapshot state as baseline for this generation.
		if gen > 1 {
			for _, k := range keys {
				history[k][gen] = history[k][gen-1]
			}
		}
		k := keys[rng.Intn(len(keys))]
		st := cur[k]
		switch {
		case !st.present || gen <= 3:
			val := makeBenchRow(len(k), int(gen), 512)
			if err := ring.Put([]byte(k), val, gen, 0); err != nil {
				t.Fatalf("gen=%d put insert %s: %v", gen, k, err)
			}
			st = snapState{val: bytes.Clone(val), present: true}
		case gen%9 == 0:
			// Delete
			deleted, err := ring.Delete([]byte(k), gen, 0)
			if err != nil || !deleted {
				t.Fatalf("gen=%d delete %s: deleted=%v err=%v", gen, k, deleted, err)
			}
			st = snapState{present: false}
		case gen%7 == 0:
			// No-op update
			if err := ring.Put([]byte(k), st.val, gen, 0); err != nil {
				t.Fatalf("gen=%d noop %s: %v", gen, k, err)
			}
		case gen%5 == 0:
			// Variable-length grow
			val := makeBenchRow(len(k), int(gen)*1000, 512+int(gen%17)+1)
			if err := ring.Put([]byte(k), val, gen, 0); err != nil {
				t.Fatalf("gen=%d grow %s: %v", gen, k, err)
			}
			st = snapState{val: bytes.Clone(val), present: true}
		case gen%4 == 0:
			// Variable-length shrink
			val := makeBenchRow(len(k), int(gen), 480-int(gen%13))
			if err := ring.Put([]byte(k), val, gen, 0); err != nil {
				t.Fatalf("gen=%d shrink %s: %v", gen, k, err)
			}
			st = snapState{val: bytes.Clone(val), present: true}
		case gen%11 == 0:
			// Incompressible random rewrite (exercises mvccDeltaFull)
			val := make([]byte, 200)
			rng.Read(val)
			if err := ring.Put([]byte(k), val, gen, 0); err != nil {
				t.Fatalf("gen=%d full %s: %v", gen, k, err)
			}
			st = snapState{val: val, present: true}
		default:
			// Same-length multi-span edit
			val := bytes.Clone(st.val)
			if len(val) > 40 {
				val[10] = byte('0' + gen%10)
				val[len(val)-15] = byte('A' + gen%26)
			}
			if err := ring.Put([]byte(k), val, gen, 0); err != nil {
				t.Fatalf("gen=%d xor %s: %v", gen, k, err)
			}
			st = snapState{val: val, present: true}
		}
		cur[k] = st
		history[k][gen] = st
	}

	// Verify exact byte-for-byte reconstruction at EVERY historical generation 0..maxGen.
	for g := uint64(0); g <= maxGen; g++ {
		for _, k := range keys {
			got, found, err := ring.GetAt([]byte(k), g, &scratch)
			if err != nil {
				t.Fatalf("GetAt(%s, %d): %v", k, g, err)
			}
			want := history[k][g]
			if found != want.present {
				t.Fatalf("GetAt(%s, %d): found=%v want=%v", k, g, found, want.present)
			}
			if found && !bytes.Equal(got, want.val) {
				t.Fatalf("GetAt(%s, %d): value mismatch\n got=%q\nwant=%q", k, g, got, want.val)
			}
		}
	}

	stats := ring.Stats()
	if stats.InsertCount == 0 || stats.DeleteCount == 0 || stats.SpanXORCount == 0 || stats.ResizeDiffCount == 0 || stats.FullCount == 0 {
		t.Fatalf("expected all delta kinds exercised, got stats=%+v", stats)
	}
}

func TestMVCCDeltaRingBoundedStorm100k(t *testing.T) {
	const (
		maxEntries      = 256
		deltaArenaBytes = 64 << 10
		window          = 64
		totalUpdates    = 100_000
	)
	ring, err := NewMVCCDeltaRing(MVCCDeltaRingConfig{
		MaxKeys:         16,
		MaxEntries:      maxEntries,
		KeyArenaBytes:   4 << 10,
		RowArenaBytes:   16 << 10,
		DeltaArenaBytes: deltaArenaBytes,
	})
	if err != nil {
		t.Fatal(err)
	}

	key := []byte("hot-account")
	row := makeBenchRow(1, 0, 1024)
	if err := ring.Put(key, row, 1, 0); err != nil {
		t.Fatal(err)
	}
	var scratch MVCCDeltaScratch
	var maxRetained int
	var maxDeltaBytes uint64
	var maxRowBytes uint64

	for g := uint64(2); g <= totalUpdates; g++ {
		nextRow := bytes.Clone(row)
		// Modify 8-byte seq field in place inside the 1 KiB row.
		writeDigits8(nextRow, 21, g)
		row = nextRow[:len(row)]

		minReader := uint64(0)
		if g > window {
			minReader = g - window
		}
		if err := ring.Put(key, row, g, minReader); err != nil {
			t.Fatalf("storm update gen=%d failed: %v", g, err)
		}
		if g%2500 == 0 {
			st := ring.Stats()
			if st.RetainedEntries > maxRetained {
				maxRetained = st.RetainedEntries
			}
			if st.DeltaBytes > maxDeltaBytes {
				maxDeltaBytes = st.DeltaBytes
			}
			if st.RowBytes > maxRowBytes {
				maxRowBytes = st.RowBytes
			}
			// Verify historical read right at the active floor minReader.
			got, found, err := ring.GetAt(key, minReader, &scratch)
			if err != nil || !found {
				t.Fatalf("storm GetAt(gen=%d): found=%v err=%v", minReader, found, err)
			}
			wantSeq := fmt.Sprintf("%08d", minReader)
			if string(got[21:29]) != wantSeq {
				t.Fatalf("storm GetAt(gen=%d): seq=%q want=%q", minReader, got[21:29], wantSeq)
			}
			// Verify gen below reclaimed floor fails closed.
			if st.ReclaimedGen > 0 {
				if _, _, err := ring.GetAt(key, st.ReclaimedGen-1, &scratch); !errors.Is(err, ErrMVCCSnapshotTooOld) {
					t.Fatalf("expected ErrMVCCSnapshotTooOld below %d, got %v", st.ReclaimedGen, err)
				}
			}
		}
	}

	st := ring.Stats()
	if st.RetainedEntries > window+1 {
		t.Fatalf("retained entries grew unboundedly: got=%d want<=%d", st.RetainedEntries, window+1)
	}
	if maxDeltaBytes >= uint64(deltaArenaBytes) {
		t.Fatalf("delta bytes exceeded arena cap: %d >= %d", maxDeltaBytes, deltaArenaBytes)
	}
	if maxRowBytes > uint64(len(row)) {
		t.Fatalf("row bytes grew past single latest row: %d > %d", maxRowBytes, len(row))
	}
	if st.ReclaimedEntries < totalUpdates-window-1 {
		t.Fatalf("expected >= %d reclaimed entries, got %d", totalUpdates-window-1, st.ReclaimedEntries)
	}
}

func TestMVCCDeltaRingDeleteRehashAndErrors(t *testing.T) {
	ring, err := NewMVCCDeltaRing(MVCCDeltaRingConfig{
		MaxKeys:         16,
		MaxEntries:      64,
		KeyArenaBytes:   4 << 10,
		RowArenaBytes:   16 << 10,
		DeltaArenaBytes: 16 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewMVCCDeltaRing(MVCCDeltaRingConfig{MaxKeys: -1}); !errors.Is(err, ErrMVCCInvalidConfig) {
		t.Fatalf("expected ErrMVCCInvalidConfig, got %v", err)
	}

	// Keep one live key with an active undo chain while churning deletes to trigger rehash.
	survivor := []byte("survivor")
	v1 := makeBenchRow(99, 1, 128)
	v2 := makeBenchRow(99, 2, 128)
	if err := ring.Put(survivor, v1, 1, 0); err != nil {
		t.Fatal(err)
	}
	if err := ring.Put(survivor, v2, 2, 0); err != nil {
		t.Fatal(err)
	}
	gen := uint64(3)
	for i := range 20 {
		k := fmt.Appendf(nil, "tmp-%02d", i)
		val := makeBenchRow(i, int(gen), 64)
		if err := ring.Put(k, val, gen, 2); err != nil {
			t.Fatal(err)
		}
		gen++
		if _, err := ring.Delete(k, gen, 2); err != nil {
			t.Fatal(err)
		}
		gen++
		ring.Reclaim(gen - 1)
		// Survivor must stay intact at both gen 1 and gen 2 (wait: gen 1 reclaimed after Reclaim>=2).
	}
	if err := ring.Put([]byte("bad-gen"), v1, 1, 0); !errors.Is(err, ErrMVCCGenerationOrder) {
		t.Fatalf("expected ErrMVCCGenerationOrder, got %v", err)
	}
	var scratch MVCCDeltaScratch
	got, found, err := ring.GetAt(survivor, gen-1, &scratch)
	if err != nil || !found || !bytes.Equal(got, v2) {
		t.Fatalf("survivor after rehash churn: found=%v err=%v", found, err)
	}

	// Ring-full check when minReaderGen pins all entries.
	small, err := NewMVCCDeltaRing(MVCCDeltaRingConfig{
		MaxKeys:         8,
		MaxEntries:      16,
		KeyArenaBytes:   1 << 10,
		RowArenaBytes:   4 << 10,
		DeltaArenaBytes: 4 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	row := makeBenchRow(1, 0, 128)
	for g := uint64(1); g <= 16; g++ {
		if err := small.Put([]byte("k"), row, g, 0); err != nil {
			t.Fatalf("unexpected error at g=%d: %v", g, err)
		}
	}
	if err := small.Put([]byte("k"), row, 17, 0); !errors.Is(err, ErrMVCCRingFull) {
		t.Fatalf("expected ErrMVCCRingFull, got %v", err)
	}
}

func TestMVCCDeltaRingConcurrentReadersAndWriters(t *testing.T) {
	ring, err := NewMVCCDeltaRing(MVCCDeltaRingConfig{
		MaxKeys:         16,
		MaxEntries:      512,
		KeyArenaBytes:   4 << 10,
		RowArenaBytes:   16 << 10,
		DeltaArenaBytes: 128 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}

	key := []byte("shared")
	base := makeBenchRow(7, 1, 512)
	if err := ring.Put(key, base, 1, 0); err != nil {
		t.Fatal(err)
	}

	var latestGen atomic.Uint64
	latestGen.Store(1)
	done := make(chan struct{})
	var wg sync.WaitGroup

	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var scratch MVCCDeltaScratch
			for {
				select {
				case <-done:
					return
				default:
				}
				g := latestGen.Load()
				got, found, err := ring.GetAt(key, g, &scratch)
				if errors.Is(err, ErrMVCCSnapshotTooOld) {
					continue
				}
				if err != nil || !found {
					t.Errorf("concurrent GetAt(%d): found=%v err=%v", g, found, err)
					return
				}
				want := fmt.Sprintf("%08d", g)
				if string(got[21:29]) != want {
					t.Errorf("concurrent GetAt(%d): seq=%q want=%q", g, got[21:29], want)
					return
				}
			}
		}()
	}

	row := bytes.Clone(base)
	for g := uint64(2); g <= 400; g++ {
		writeDigits8(row, 21, g)
		minR := uint64(0)
		if g > 128 {
			minR = g - 128
		}
		if err := ring.Put(key, row, g, minR); err != nil {
			close(done)
			wg.Wait()
			t.Fatalf("writer g=%d: %v", g, err)
		}
		latestGen.Store(g)
	}
	close(done)
	wg.Wait()
}

func TestMVCCDeltaRingCompressionRatioAndZeroAllocs(t *testing.T) {
	const (
		rowPad   = 1024
		versions = 100
	)
	ring, err := NewMVCCDeltaRing(MVCCDeltaRingConfig{
		MaxKeys:         16,
		MaxEntries:      256,
		KeyArenaBytes:   4 << 10,
		RowArenaBytes:   32 << 10,
		DeltaArenaBytes: 64 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}

	key := []byte("doc-1")
	row := makeBenchRow(1, 0, rowPad)
	if err := ring.Put(key, row, 1, 0); err != nil {
		t.Fatal(err)
	}
	for g := uint64(2); g <= versions; g++ {
		writeDigits8(row, 21, g)
		if err := ring.Put(key, row, g, 0); err != nil {
			t.Fatal(err)
		}
	}
	st := ring.Stats()
	fullCopyBytes := uint64(len(row)) * (versions - 1)
	ratio := float64(fullCopyBytes) / float64(st.DeltaBytes)
	if ratio < 10.0 {
		t.Fatalf("expected >=10x delta compression, got %.2fx (full=%d delta=%d)", ratio, fullCopyBytes, st.DeltaBytes)
	}
	t.Logf("100 versions of %dB row: full_copy=%dB delta_bytes=%dB ratio=%.2fx (xor=%d)",
		len(row), fullCopyBytes, st.DeltaBytes, ratio, st.SpanXORCount)

	// Warm zero-alloc verification under GOMAXPROCS(1).
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)

	var scratch MVCCDeltaScratch
	if _, _, err := ring.GetAt(key, 50, &scratch); err != nil {
		t.Fatal(err)
	}
	readHistAllocs := alloctest.PerRun(50, func() {
		if _, found, err := ring.GetAt(key, 50, &scratch); err != nil || !found {
			t.Fatal(err)
		}
	})
	if readHistAllocs != 0 {
		t.Fatalf("GetAt historical allocs/run = %.2f, want 0", readHistAllocs)
	}

	readLatestAllocs := alloctest.PerRun(50, func() {
		if _, found, err := ring.GetAt(key, versions, &scratch); err != nil || !found {
			t.Fatal(err)
		}
	})
	if readLatestAllocs != 0 {
		t.Fatalf("GetAt latest allocs/run = %.2f, want 0", readLatestAllocs)
	}

	g := uint64(versions + 1)
	putAllocs := alloctest.PerRun(50, func() {
		writeDigits8(row, 21, g)
		if err := ring.Put(key, row, g, g-64); err != nil {
			t.Fatal(err)
		}
		g++
	})
	if putAllocs != 0 {
		t.Fatalf("Put warm allocs/run = %.2f, want 0", putAllocs)
	}
}

func BenchmarkMVCCDeltaRingVsFullCopy(b *testing.B) {
	const rowPad = 1024
	key := []byte("hot-row")
	base := makeBenchRow(1, 0, rowPad)
	rowLen := len(base)

	b.Run("FullCopyUpdate/1KB", func(b *testing.B) {
		const ringCap = 64
		copies := make([][]byte, ringCap)
		for i := range copies {
			copies[i] = make([]byte, rowLen)
		}
		row := bytes.Clone(base)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			writeDigits8(row, 21, uint64(i))
			copy(copies[i%ringCap], row)
		}
		b.ReportMetric(float64(rowLen), "history_B/ver")
	})

	b.Run("DeltaRingUpdate/1KB", func(b *testing.B) {
		ring, err := NewMVCCDeltaRing(MVCCDeltaRingConfig{
			MaxKeys:         16,
			MaxEntries:      256,
			KeyArenaBytes:   4 << 10,
			RowArenaBytes:   32 << 10,
			DeltaArenaBytes: 64 << 10,
		})
		if err != nil {
			b.Fatal(err)
		}
		row := bytes.Clone(base)
		_ = ring.Put(key, row, 1, 0)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			g := uint64(i + 2)
			writeDigits8(row, 21, g)
			minR := uint64(0)
			if g > 64 {
				minR = g - 64
			}
			if err := ring.Put(key, row, g, minR); err != nil {
				b.Fatal(err)
			}
		}
		st := ring.Stats()
		b.ReportMetric(float64(st.DeltaBytes)/float64(max(1, st.RetainedEntries)), "history_B/ver")
	})

	b.Run("DeltaRingGetAtHist32/1KB", func(b *testing.B) {
		ring, err := NewMVCCDeltaRing(MVCCDeltaRingConfig{
			MaxKeys:         16,
			MaxEntries:      256,
			KeyArenaBytes:   4 << 10,
			RowArenaBytes:   32 << 10,
			DeltaArenaBytes: 64 << 10,
		})
		if err != nil {
			b.Fatal(err)
		}
		row := bytes.Clone(base)
		for g := uint64(1); g <= 64; g++ {
			writeDigits8(row, 21, g)
			_ = ring.Put(key, row, g, 0)
		}
		var scratch MVCCDeltaScratch
		_, _, _ = ring.GetAt(key, 32, &scratch)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, found, err := ring.GetAt(key, 32, &scratch); err != nil || !found {
				b.Fatal(err)
			}
		}
	})

	b.Run("DeltaRingGetAtLatest/1KB", func(b *testing.B) {
		ring, err := NewMVCCDeltaRing(MVCCDeltaRingConfig{
			MaxKeys:         16,
			MaxEntries:      256,
			KeyArenaBytes:   4 << 10,
			RowArenaBytes:   32 << 10,
			DeltaArenaBytes: 64 << 10,
		})
		if err != nil {
			b.Fatal(err)
		}
		row := bytes.Clone(base)
		for g := uint64(1); g <= 64; g++ {
			writeDigits8(row, 21, g)
			_ = ring.Put(key, row, g, 0)
		}
		var scratch MVCCDeltaScratch
		_, _, _ = ring.GetAt(key, 64, &scratch)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, found, err := ring.GetAt(key, 64, &scratch); err != nil || !found {
				b.Fatal(err)
			}
		}
	})
}
