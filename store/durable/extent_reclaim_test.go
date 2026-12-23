package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

func makeExtentPayload(seed uint64, size int) []byte {
	buf := make([]byte, size)
	x := seed*0x9e3779b97f4a7c15 + 1
	for i := 0; i < size; i += 8 {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], x)
		copy(buf[i:], tmp[:])
	}
	return buf
}

func TestExtentReclaimDeleteStormShrinks70PctInline(t *testing.T) {
	dir := t.TempDir()
	baseGoroutines := runtime.NumGoroutine()

	s, err := OpenExtentReclaimStore(ExtentReclaimOptions{Dir: dir, ExtentSize: 4096, ShrinkThreshold: 0.15})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	const total = 200
	ids := make([]uint64, total)
	payloads := make([][]byte, total)
	for i := range total {
		// Mix 1-page and 2-page payloads to exercise contiguous runs too.
		sz := 3000
		if i%5 == 0 {
			sz = 6200
		}
		p := makeExtentPayload(uint64(i+1), sz)
		id, err := s.Put(p, uint64(i+1), uint64(i+1))
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
		payloads[i] = p
	}
	if err := s.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	beforeInfo, err := os.Stat(filepath.Join(dir, verDataName))
	if err != nil {
		t.Fatal(err)
	}
	beforeSize := beforeInfo.Size()

	// Worst case: delete the FIRST 80% so every surviving extent sits at the tail.
	const delCount = 160
	for i := range delCount {
		tx := uint64(total + i + 1)
		if err := s.Delete(ids[i], tx, tx+1); err != nil {
			t.Fatal(err)
		}
	}
	if runtime.NumGoroutine() > baseGoroutines {
		t.Fatalf("unexpected background goroutines: got %d, want <= %d", runtime.NumGoroutine(), baseGoroutines)
	}

	moved, truncBytes, err := s.StepTailShrink(0, 1000, 1001)
	if err != nil {
		t.Fatal(err)
	}
	if moved == 0 || truncBytes <= 0 {
		t.Fatalf("expected inline relocation & truncate, got moved=%d trunc=%d", moved, truncBytes)
	}
	afterInfo, err := os.Stat(filepath.Join(dir, verDataName))
	if err != nil {
		t.Fatal(err)
	}
	afterSize := afterInfo.Size()
	shrinkPct := float64(beforeSize-afterSize) * 100.0 / float64(beforeSize)
	t.Logf("80%% delete storm shrink: %d -> %d bytes (%.2f%% smaller, moved=%d, trunc=%d)",
		beforeSize, afterSize, shrinkPct, moved, truncBytes)
	if shrinkPct < 70.0 {
		t.Fatalf("shrink %.2f%% < 70%% (%d -> %d)", shrinkPct, beforeSize, afterSize)
	}

	// Verify surviving extents bit-exact before close.
	var dst []byte
	for i := delCount; i < total; i++ {
		dst, err = s.ReadInto(ids[i], dst)
		if err != nil {
			t.Fatalf("ReadInto(%d): %v", ids[i], err)
		}
		if !bytes.Equal(dst, payloads[i]) {
			t.Fatalf("payload mismatch before reopen for id=%d", ids[i])
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify surviving extents + shrunk file size persist.
	s2, err := OpenExtentReclaimStore(ExtentReclaimOptions{Dir: dir, ExtentSize: 4096})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if got := s2.Stats().FileBytes; got != afterSize {
		t.Fatalf("reopened FileBytes=%d, want %d", got, afterSize)
	}
	for i := delCount; i < total; i++ {
		dst, err = s2.ReadInto(ids[i], dst)
		if err != nil {
			t.Fatalf("reopen ReadInto(%d): %v", ids[i], err)
		}
		if !bytes.Equal(dst, payloads[i]) {
			t.Fatalf("payload mismatch after reopen for id=%d", ids[i])
		}
	}
	for i := range delCount {
		if _, err := s2.ReadInto(ids[i], dst); !errors.Is(err, ErrExtentNotFound) {
			t.Fatalf("deleted id=%d returned %v, want ErrExtentNotFound", ids[i], err)
		}
	}
}

func TestExtentReclaimTailOnlyDeleteTruncates(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenExtentReclaimStore(ExtentReclaimOptions{Dir: dir, ExtentSize: 4096, ShrinkThreshold: 0.15})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ids := make([]uint64, 50)
	for i := range ids {
		id, err := s.Put(makeExtentPayload(uint64(i+1), 4096), uint64(i+1), uint64(i+1))
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}
	before := s.Stats().FileBytes
	// Delete ONLY the trailing 80% so there are zero internal holes.
	for i := 10; i < 50; i++ {
		if err := s.Delete(ids[i], 100, 101); err != nil {
			t.Fatal(err)
		}
	}
	moved, truncBytes, err := s.StepTailShrink(0, 200, 201)
	if err != nil {
		t.Fatal(err)
	}
	if moved != 0 {
		t.Fatalf("expected 0 relocations for tail-only holes, got %d", moved)
	}
	if truncBytes != before*4/5 {
		t.Fatalf("truncBytes=%d, want %d", truncBytes, before*4/5)
	}
	if got := s.Stats().FileBytes; got != before/5 {
		t.Fatalf("FileBytes=%d, want %d", got, before/5)
	}
}

func TestExtentReclaimMVCCQuarantineAndHoleReuse(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenExtentReclaimStore(ExtentReclaimOptions{Dir: dir, ExtentSize: 4096})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ids := make([]uint64, 10)
	for i := range ids {
		id, err := s.Put(makeExtentPayload(uint64(i+1), 1024), uint64(i+1), 1)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}
	initialBytes := s.Stats().FileBytes

	// Delete first 8 extents at tx=20 while an active reader still pins tx=15.
	for i := range 8 {
		if err := s.Delete(ids[i], 20, 15); err != nil {
			t.Fatal(err)
		}
	}
	if st := s.Stats(); st.QuarantinePages != 8 {
		t.Fatalf("QuarantinePages=%d, want 8", st.QuarantinePages)
	}
	moved, trunc, err := s.StepTailShrink(0, 21, 15)
	if err != nil {
		t.Fatal(err)
	}
	if moved != 0 || trunc != 0 || s.Stats().FileBytes != initialBytes {
		t.Fatalf("quarantined pages must not shrink while reader pinned: moved=%d trunc=%d bytes=%d",
			moved, trunc, s.Stats().FileBytes)
	}

	// Put must NOT overwrite quarantined pages while reader tx=15 is active.
	extraID, err := s.Put(makeExtentPayload(999, 1024), 22, 15)
	if err != nil {
		t.Fatal(err)
	}
	if s.Stats().FileBytes <= initialBytes {
		t.Fatalf("expected Put to allocate beyond quarantined pages, got %d <= %d", s.Stats().FileBytes, initialBytes)
	}

	// Advance minActiveReaderTx past tx=20 -> immediate reclaim & shrink.
	if got := s.ReclaimQuarantined(21); got != 8 {
		t.Fatalf("reclaimed=%d, want 8", got)
	}
	moved, trunc, err = s.StepTailShrink(0, 23, 24)
	if err != nil {
		t.Fatal(err)
	}
	if moved == 0 || trunc <= 0 || s.Stats().FileBytes >= initialBytes {
		t.Fatalf("expected shrink after quarantine released: moved=%d trunc=%d bytes=%d init=%d",
			moved, trunc, s.Stats().FileBytes, initialBytes)
	}

	// Delete 1 low extent, advance epoch, and confirm Put reuses the hole with 0 growth.
	szBefore := s.Stats().FileBytes
	if err := s.Delete(ids[8], 30, 31); err != nil {
		t.Fatal(err)
	}
	reuseID, err := s.Put(makeExtentPayload(777, 1024), 32, 33)
	if err != nil {
		t.Fatal(err)
	}
	if s.Stats().FileBytes != szBefore {
		t.Fatalf("expected hole reuse without growth: got %d, want %d", s.Stats().FileBytes, szBefore)
	}
	var dst []byte
	for _, tc := range []struct {
		id   uint64
		want []byte
	}{
		{extraID, makeExtentPayload(999, 1024)},
		{reuseID, makeExtentPayload(777, 1024)},
	} {
		dst, err = s.ReadInto(tc.id, dst)
		if err != nil || !bytes.Equal(dst, tc.want) {
			t.Fatalf("ReadInto(%d) failed: err=%v eq=%v", tc.id, err, bytes.Equal(dst, tc.want))
		}
	}
}

func TestExtentReclaimFailClosedCorruptionMatrix(t *testing.T) {
	newStore := func(t *testing.T) (string, uint64, []byte) {
		t.Helper()
		dir := t.TempDir()
		s, err := OpenExtentReclaimStore(ExtentReclaimOptions{Dir: dir, ExtentSize: 4096})
		if err != nil {
			t.Fatal(err)
		}
		p := makeExtentPayload(42, 3333)
		id, err := s.Put(p, 1, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		return dir, id, p
	}

	t.Run("bad_magic", func(t *testing.T) {
		dir, _, _ := newStore(t)
		mp := filepath.Join(dir, verManifestName)
		raw, _ := os.ReadFile(mp)
		raw[0] = 'X'
		_ = os.WriteFile(mp, raw, 0o644)
		if _, err := OpenExtentReclaimStore(ExtentReclaimOptions{Dir: dir}); !errors.Is(err, ErrExtentCorrupt) {
			t.Fatalf("got %v, want ErrExtentCorrupt", err)
		}
	})

	t.Run("bad_version", func(t *testing.T) {
		dir, _, _ := newStore(t)
		mp := filepath.Join(dir, verManifestName)
		raw, _ := os.ReadFile(mp)
		raw[4] = 99
		binary.LittleEndian.PutUint32(raw[len(raw)-4:], crc32.Checksum(raw[:len(raw)-4], verCRCTable))
		_ = os.WriteFile(mp, raw, 0o644)
		if _, err := OpenExtentReclaimStore(ExtentReclaimOptions{Dir: dir}); !errors.Is(err, ErrExtentCorrupt) {
			t.Fatalf("got %v, want ErrExtentCorrupt", err)
		}
	})

	t.Run("truncated_manifest", func(t *testing.T) {
		dir, _, _ := newStore(t)
		mp := filepath.Join(dir, verManifestName)
		raw, _ := os.ReadFile(mp)
		_ = os.WriteFile(mp, raw[:len(raw)-5], 0o644)
		if _, err := OpenExtentReclaimStore(ExtentReclaimOptions{Dir: dir}); !errors.Is(err, ErrExtentCorrupt) {
			t.Fatalf("got %v, want ErrExtentCorrupt", err)
		}
	})

	t.Run("trailing_bytes", func(t *testing.T) {
		dir, _, _ := newStore(t)
		mp := filepath.Join(dir, verManifestName)
		raw, _ := os.ReadFile(mp)
		_ = os.WriteFile(mp, append(raw, 0xAB), 0o644)
		if _, err := OpenExtentReclaimStore(ExtentReclaimOptions{Dir: dir}); !errors.Is(err, ErrExtentCorrupt) {
			t.Fatalf("got %v, want ErrExtentCorrupt", err)
		}
	})

	t.Run("bitflip_manifest", func(t *testing.T) {
		dir, _, _ := newStore(t)
		mp := filepath.Join(dir, verManifestName)
		raw, _ := os.ReadFile(mp)
		raw[verHdrLen+2] ^= 0x01
		_ = os.WriteFile(mp, raw, 0o644)
		if _, err := OpenExtentReclaimStore(ExtentReclaimOptions{Dir: dir}); !errors.Is(err, ErrExtentCorrupt) {
			t.Fatalf("got %v, want ErrExtentCorrupt", err)
		}
	})

	t.Run("bitflip_extent_payload_after_reopen", func(t *testing.T) {
		dir, id, _ := newStore(t)
		dp := filepath.Join(dir, verDataName)
		data, _ := os.ReadFile(dp)
		data[17] ^= 0x80
		_ = os.WriteFile(dp, data, 0o644)

		s, err := OpenExtentReclaimStore(ExtentReclaimOptions{Dir: dir})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		var dst []byte
		if _, err := s.ReadInto(id, dst); !errors.Is(err, ErrExtentCorrupt) {
			t.Fatalf("got %v, want ErrExtentCorrupt", err)
		}
		// StepTailShrink must also refuse to relocate a corrupt extent.
		_ = s.Close()
		dir2, id2, _ := newStore(t)
		s2, err := OpenExtentReclaimStore(ExtentReclaimOptions{Dir: dir2})
		if err != nil {
			t.Fatal(err)
		}
		defer s2.Close()
		id3, err := s2.Put(makeExtentPayload(7, 2048), 2, 2)
		if err != nil {
			t.Fatal(err)
		}
		if err := s2.Delete(id2, 3, 4); err != nil {
			t.Fatal(err)
		}
		dp2 := filepath.Join(dir2, verDataName)
		d2, _ := os.ReadFile(dp2)
		d2[4096+9] ^= 0x04
		_ = os.WriteFile(dp2, d2, 0o644)
		if _, _, err := s2.StepTailShrink(0, 5, 6); !errors.Is(err, ErrExtentCorrupt) {
			t.Fatalf("StepTailShrink got %v, want ErrExtentCorrupt (id3=%d)", err, id3)
		}
	})
}

func TestExtentReclaimConcurrentReadersDuringShrink(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenExtentReclaimStore(ExtentReclaimOptions{Dir: dir, ExtentSize: 4096, ShrinkThreshold: 0.15})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	const total = 80
	ids := make([]uint64, total)
	payloads := make([][]byte, total)
	for i := range total {
		p := makeExtentPayload(uint64(i+100), 3072)
		id, err := s.Put(p, uint64(i+1), 1)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
		payloads[i] = p
	}
	const survivorsStart = 60
	var stop atomic.Bool
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dst := make([]byte, 0, 4096)
			for !stop.Load() {
				for i := survivorsStart; i < total; i++ {
					var rerr error
					dst, rerr = s.ReadInto(ids[i], dst)
					if rerr != nil {
						errCh <- fmt.Errorf("ReadInto(%d): %w", ids[i], rerr)
						return
					}
					if !bytes.Equal(dst, payloads[i]) {
						errCh <- fmt.Errorf("torn read on id=%d", ids[i])
						return
					}
				}
			}
		}()
	}

	for i := range survivorsStart {
		tx := uint64(total + i + 1)
		// Keep minActiveReaderTx = 1 so active readers never see overwritten pages.
		if err := s.Delete(ids[i], tx, 1); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatal(err)
		}
	}
	stop.Store(true)
	wg.Wait()
	select {
	case rerr := <-errCh:
		t.Fatal(rerr)
	default:
	}
	moved, trunc, err := s.StepTailShrink(0, 500, 501)
	if err != nil || moved == 0 || trunc <= 0 {
		t.Fatalf("shrink after readers drained failed: moved=%d trunc=%d err=%v", moved, trunc, err)
	}
}

func TestExtentReclaimZeroAllocWarm(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenExtentReclaimStore(ExtentReclaimOptions{Dir: dir, ExtentSize: 4096})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	id, err := s.Put(makeExtentPayload(7, 2048), 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	dst := make([]byte, 0, 4096)
	readAllocs := testing.AllocsPerRun(200, func() {
		var rerr error
		dst, rerr = s.ReadInto(id, dst)
		if rerr != nil {
			t.Fatal(rerr)
		}
	})
	if readAllocs != 0 {
		t.Fatalf("ReadInto allocs/run = %.2f, want 0", readAllocs)
	}

	reclaimAllocs := testing.AllocsPerRun(200, func() {
		if n := s.ReclaimQuarantined(10); n != 0 {
			t.Fatalf("unexpected reclaim %d", n)
		}
	})
	if reclaimAllocs != 0 {
		t.Fatalf("ReclaimQuarantined allocs/run = %.2f, want 0", reclaimAllocs)
	}

	shrinkAllocs := testing.AllocsPerRun(200, func() {
		if m, tr, serr := s.StepTailShrink(4, 10, 11); serr != nil || m != 0 || tr != 0 {
			t.Fatalf("unexpected no-op shrink: m=%d tr=%d err=%v", m, tr, serr)
		}
	})
	if shrinkAllocs != 0 {
		t.Fatalf("StepTailShrink(noop) allocs/run = %.2f, want 0", shrinkAllocs)
	}
}

func BenchmarkExtentReclaimReadInto4K(b *testing.B) {
	dir := b.TempDir()
	s, err := OpenExtentReclaimStore(ExtentReclaimOptions{Dir: dir, ExtentSize: 4096})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	id, err := s.Put(makeExtentPayload(1, 4096), 1, 1)
	if err != nil {
		b.Fatal(err)
	}
	dst := make([]byte, 0, 4096)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		dst, err = s.ReadInto(id, dst)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkExtentReclaimPutHoleReuse(b *testing.B) {
	dir := b.TempDir()
	s, err := OpenExtentReclaimStore(ExtentReclaimOptions{Dir: dir, ExtentSize: 4096})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	p := makeExtentPayload(2, 2048)
	id, err := s.Put(p, 1, 1)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		tx := uint64(i + 2)
		if err := s.Delete(id, tx, tx+1); err != nil {
			b.Fatal(err)
		}
		id, err = s.Put(p, tx, tx+1)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkExtentReclaimStepTailShrinkNoop(b *testing.B) {
	dir := b.TempDir()
	s, err := OpenExtentReclaimStore(ExtentReclaimOptions{Dir: dir, ExtentSize: 4096})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Put(makeExtentPayload(3, 2048), 1, 1); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, _, err := s.StepTailShrink(4, 2, 3); err != nil {
			b.Fatal(err)
		}
	}
}
