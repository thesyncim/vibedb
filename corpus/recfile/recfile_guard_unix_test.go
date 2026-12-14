//go:build unix

package recfile

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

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
