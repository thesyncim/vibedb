//go:build unix

package recfile

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
	"golang.org/x/sys/unix"
)

var guardFaultSink byte

func TestMmapProtNoneGuardPagesAndFaultRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "guarded.vrec")
	const recSize, keyOff = 32, 0
	const n = 200
	cfg := Config{
		RecordSize: recSize,
		KeyOffset:  keyOff,
		KeyLen:     4,
		SchemaTag:  0x99887766,
		Flags:      KeyOrderUint32LE | FlagAllowDuplicateKeys,
	}
	if err := WriteFile(path, cfg, func(w *Writer) error {
		for i := range n {
			if err := w.Append(makeUint32Record(recSize, keyOff, uint32(i/2), uint32(i))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	pageSize := os.Getpagesize()
	dataPages := ((len(raw) + pageSize - 1) / pageSize) * pageSize
	// Layout: [0, pageSize) PROT_NONE | [pageSize, pageSize+dataPages) PROT_READ | [pageSize+dataPages, totalMap) PROT_NONE
	totalMap := pageSize + dataPages + pageSize
	buf, err := unix.Mmap(-1, 0, totalMap, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		t.Fatalf("Mmap: %v", err)
	}
	defer func() { _ = unix.Munmap(buf) }()

	// Place the VREC0001 image flush against the trailing PROT_NONE guard page.
	end := pageSize + dataPages
	start := end - len(raw)
	copy(buf[start:end], raw)

	if err := unix.Mprotect(buf[:pageSize], unix.PROT_NONE); err != nil {
		t.Fatalf("Mprotect leading guard: %v", err)
	}
	if err := unix.Mprotect(buf[pageSize:end], unix.PROT_READ); err != nil {
		t.Fatalf("Mprotect body PROT_READ: %v", err)
	}
	if err := unix.Mprotect(buf[end:totalMap], unix.PROT_NONE); err != nil {
		t.Fatalf("Mprotect trailing guard: %v", err)
	}

	region, err := storeio.NewReadOnlyRegionFromBytes(buf[start:end:end])
	if err != nil {
		t.Fatalf("NewReadOnlyRegionFromBytes: %v", err)
	}
	r, err := openRegion(region, WithExpectedSchemaTag(cfg.SchemaTag), WithPanicOnFault(true))
	if err != nil {
		t.Fatalf("openRegion: %v", err)
	}
	defer func() { _ = r.Close() }()

	// Exercise boundary reads, searches, and append safety flush against PROT_NONE.
	dst := make([]byte, recSize)
	for _, idx := range []uint64{0, 1, n / 2, n - 2, n - 1} {
		if !r.At(idx, dst) {
			t.Fatalf("At(%d) failed", idx)
		}
		sl, ok := r.AtSlice(idx)
		if !ok || len(sl) != recSize || cap(sl) != recSize {
			t.Fatalf("AtSlice(%d) = (len=%d cap=%d ok=%v)", idx, len(sl), cap(sl), ok)
		}
		_ = append(sl, 0xAA) // must allocate on heap, never write into PROT_READ
	}
	if s, e := r.RangeUint32(uint32((n - 1) / 2)); s != n-2 || e != n {
		t.Fatalf("RangeUint32(last key) = [%d,%d), want [%d,%d)", s, e, n-2, n)
	}
	if err := r.VerifyChecksum(); err != nil {
		t.Fatalf("VerifyChecksum under guard pages: %v", err)
	}
	if err := r.VerifyOrder(); err != nil {
		t.Fatalf("VerifyOrder under guard pages: %v", err)
	}

	// Out-of-region PROT_NONE fault must re-panic (never swallowed as ErrFault).
	func() {
		defer func() {
			if rec := recover(); rec == nil {
				t.Fatal("expected out-of-region guard fault to re-panic")
			}
		}()
		_ = r.WithFaultGuard(func() error {
			guardFaultSink = buf[end]
			return nil
		})
	}()

	// Nil pointer dereference must re-panic (never swallowed as ErrFault).
	func() {
		defer func() {
			if rec := recover(); rec == nil {
				t.Fatal("expected nil deref to re-panic")
			}
		}()
		var p *byte
		_ = r.WithFaultGuard(func() error {
			guardFaultSink = *p
			return nil
		})
	}()

	// In-region PROT_NONE fault (simulating truncated backing file / SIGBUS)
	// MUST recover cleanly as ErrFault on VerifyChecksum, VerifyOrder, WithFaultGuard,
	// and openRegion(..., WithPanicOnFault(true)).
	if err := unix.Mprotect(buf[end-pageSize:end], unix.PROT_NONE); err != nil {
		t.Fatalf("Mprotect inner page PROT_NONE: %v", err)
	}
	if err := r.VerifyChecksum(); !errors.Is(err, ErrFault) {
		t.Fatalf("VerifyChecksum on faulted page = %v, want ErrFault", err)
	}
	if err := r.VerifyOrder(); !errors.Is(err, ErrFault) {
		t.Fatalf("VerifyOrder on faulted page = %v, want ErrFault", err)
	}
	if err := r.WithFaultGuard(func() error {
		guardFaultSink = buf[end-1]
		return nil
	}); !errors.Is(err, ErrFault) {
		t.Fatalf("WithFaultGuard on faulted page = %v, want ErrFault", err)
	}

	// Open with WithPanicOnFault(true) recovers in-region fault during header/checksum read.
	faultRegion, err := storeio.NewReadOnlyRegionFromBytes(buf[start:end:end])
	if err != nil {
		t.Fatalf("NewReadOnlyRegionFromBytes faultRegion: %v", err)
	}
	if _, err := openRegion(faultRegion, WithPanicOnFault(true)); !errors.Is(err, ErrFault) {
		t.Fatalf("openRegion on faulted page = %v, want ErrFault", err)
	}
}

func assertCloseDoesNotHang(t *testing.T, r *Reader) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- r.Close()
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Close returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Reader.Close hung after fault (pin leak)")
	}
}

func TestFaultInsidePinnedLookupsDoesNotLeakPin(t *testing.T) {
	pageSize := os.Getpagesize()

	// 1. KeyOrderUint32LE: fault inside At, FindUint32, RangeUint32, FindBytes,
	// RangeBytes, and ForEachRangeUint32 under WithFaultGuard, then verify Close
	// returns promptly without hanging.
	t.Run("uint32-and-bytes-lookups", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "u32_fault.vrec")
		const recSize, keyOff = 32, 0
		const n = 64
		cfg := Config{
			RecordSize: recSize,
			KeyOffset:  keyOff,
			KeyLen:     4,
			SchemaTag:  0xFA01,
			Flags:      KeyOrderUint32LE | FlagAllowDuplicateKeys,
		}
		if err := WriteFile(path, cfg, func(w *Writer) error {
			for i := range n {
				if err := w.Append(makeUint32Record(recSize, keyOff, uint32(i/2), uint32(i))); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}

		dataPages := ((len(raw) + pageSize - 1) / pageSize) * pageSize
		buf, err := unix.Mmap(-1, 0, dataPages, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
		if err != nil {
			t.Fatalf("Mmap: %v", err)
		}
		defer func() { _ = unix.Munmap(buf) }()
		copy(buf[:len(raw)], raw)
		if err := unix.Mprotect(buf, unix.PROT_READ); err != nil {
			t.Fatalf("Mprotect PROT_READ: %v", err)
		}

		region, err := storeio.NewReadOnlyRegionFromBytes(buf[:len(raw):len(raw)])
		if err != nil {
			t.Fatalf("NewReadOnlyRegionFromBytes: %v", err)
		}
		r, err := openRegion(region, WithPanicOnFault(true))
		if err != nil {
			t.Fatalf("openRegion: %v", err)
		}

		// Revoke read permissions across the entire mapped file to simulate an
		// abrupt backing-file truncation (SIGBUS on any subsequent body read).
		if err := unix.Mprotect(buf, unix.PROT_NONE); err != nil {
			t.Fatalf("Mprotect PROT_NONE: %v", err)
		}

		dst := make([]byte, recSize)
		var kb [4]byte
		binary.LittleEndian.PutUint32(kb[:], 10)

		lookups := []struct {
			name string
			fn   func() error
		}{
			{"At", func() error {
				_ = r.At(0, dst)
				return nil
			}},
			{"FindUint32", func() error {
				_ = r.FindUint32(10, dst)
				return nil
			}},
			{"RangeUint32", func() error {
				_, _ = r.RangeUint32(10)
				return nil
			}},
			{"FindBytes", func() error {
				_ = r.FindBytes(kb[:], dst)
				return nil
			}},
			{"RangeBytes", func() error {
				_, _ = r.RangeBytes(kb[:])
				return nil
			}},
			{"ForEachRangeUint32", func() error {
				r.ForEachRangeUint32(10, func([]byte) bool { return true })
				return nil
			}},
		}
		for _, tc := range lookups {
			err := r.WithFaultGuard(tc.fn)
			if !errors.Is(err, ErrFault) {
				t.Fatalf("%s under WithFaultGuard err = %v, want ErrFault", tc.name, err)
			}
		}

		assertCloseDoesNotHang(t, r)
	})

	// 2. KeyOrderUint64LE: fault inside FindUint64, RangeUint64, ForEachRangeUint64.
	t.Run("uint64-lookups", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "u64_fault.vrec")
		const recSize, keyOff = 32, 0
		cfg := Config{
			RecordSize: recSize,
			KeyOffset:  keyOff,
			KeyLen:     8,
			SchemaTag:  0xFA02,
			Flags:      KeyOrderUint64LE,
		}
		if err := WriteFile(path, cfg, func(w *Writer) error {
			for i := uint64(0); i < 32; i++ {
				if err := w.Append(makeUint64Record(recSize, keyOff, i*10, uint32(i))); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}

		dataPages := ((len(raw) + pageSize - 1) / pageSize) * pageSize
		buf, err := unix.Mmap(-1, 0, dataPages, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
		if err != nil {
			t.Fatalf("Mmap: %v", err)
		}
		defer func() { _ = unix.Munmap(buf) }()
		copy(buf[:len(raw)], raw)
		if err := unix.Mprotect(buf, unix.PROT_READ); err != nil {
			t.Fatalf("Mprotect PROT_READ: %v", err)
		}

		region, err := storeio.NewReadOnlyRegionFromBytes(buf[:len(raw):len(raw)])
		if err != nil {
			t.Fatalf("NewReadOnlyRegionFromBytes: %v", err)
		}
		r, err := openRegion(region, WithPanicOnFault(true))
		if err != nil {
			t.Fatalf("openRegion: %v", err)
		}
		if err := unix.Mprotect(buf, unix.PROT_NONE); err != nil {
			t.Fatalf("Mprotect PROT_NONE: %v", err)
		}

		dst := make([]byte, recSize)
		for _, tc := range []struct {
			name string
			fn   func() error
		}{
			{"FindUint64", func() error { _ = r.FindUint64(50, dst); return nil }},
			{"RangeUint64", func() error { _, _ = r.RangeUint64(50); return nil }},
			{"ForEachRangeUint64", func() error { r.ForEachRangeUint64(50, func([]byte) bool { return true }); return nil }},
		} {
			if err := r.WithFaultGuard(tc.fn); !errors.Is(err, ErrFault) {
				t.Fatalf("%s under WithFaultGuard err = %v, want ErrFault", tc.name, err)
			}
		}

		assertCloseDoesNotHang(t, r)
	})
}
