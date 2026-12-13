//go:build unix

package storeio

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

var guardFaultSink byte

func TestSealedV2GuardPageAndRegionScopedPanicOnFault(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "guarded.vseal")
	magic := [8]byte{'V', 'G', 'R', 'D', '0', '0', '0', '2'}

	extIDs := []uint64{10, 20, 30, 40}
	err := WriteSealedV2Atomic(path, magic, 0, OrdinalMeta{Generation: 7, Count: 4, TierACount: 2}, nil, []SealedSectionInput{
		{
			ID:       1,
			ElemSize: 8,
			Length:   uint64(len(extIDs) * 8),
			Write: func(w io.Writer) error {
				buf := make([]byte, 0, len(extIDs)*8)
				for _, id := range extIDs {
					buf = binary.LittleEndian.AppendUint64(buf, id)
				}
				_, err := w.Write(buf)
				return err
			},
		},
	})
	if err != nil {
		t.Fatalf("WriteSealedV2Atomic: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	pageSize := os.Getpagesize()
	dataPages := ((len(raw) + pageSize - 1) / pageSize) * pageSize
	totalMap := dataPages + pageSize
	buf, err := unix.Mmap(-1, 0, totalMap, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		t.Fatalf("Mmap: %v", err)
	}
	defer func() { _ = unix.Munmap(buf) }()

	// Place raw container flush against the PROT_NONE guard page.
	start := dataPages - len(raw)
	copy(buf[start:dataPages], raw)
	if err := unix.Mprotect(buf[:dataPages], unix.PROT_READ); err != nil {
		t.Fatalf("Mprotect PROT_READ: %v", err)
	}
	if err := unix.Mprotect(buf[dataPages:totalMap], unix.PROT_NONE); err != nil {
		t.Fatalf("Mprotect PROT_NONE: %v", err)
	}

	region, err := NewReadOnlyRegionFromBytes(buf[start:dataPages:dataPages])
	if err != nil {
		t.Fatalf("NewReadOnlyRegionFromBytes: %v", err)
	}
	c, err := OpenSealedV2Region(region, magic, SealedOpenOptions{VerifyFullSHA256: true})
	if err != nil {
		t.Fatalf("OpenSealedV2Region: %v", err)
	}
	defer func() { _ = c.Close() }()

	_, sec1, ok := c.Section(1)
	if !ok {
		t.Fatal("section 1 missing")
	}
	ords, err := NewOrdinalTableFromBytes(c.OrdinalMeta(), sec1)
	if err != nil {
		t.Fatalf("NewOrdinalTableFromBytes: %v", err)
	}
	if got := ords.MustExternalID(3); got != 40 {
		t.Fatalf("last ordinal ID = %d, want 40", got)
	}

	// 1. Fault OUTSIDE [base, base+len) (in trailing PROT_NONE guard page) must NOT
	// be swallowed by WithPanicOnFaultRegion.
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected out-of-region PROT_NONE fault to panic, not return ErrMappedFault")
			}
		}()
		_ = WithPanicOnFaultRegion(region, func() error {
			guardFaultSink = buf[dataPages]
			return nil
		})
	}()

	// 2. Nil pointer dereference must NOT be swallowed by WithPanicOnFaultRegion.
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected nil pointer dereference to panic")
			}
		}()
		var p *byte
		_ = WithPanicOnFaultRegion(region, func() error {
			guardFaultSink = *p
			return nil
		})
	}()

	// 3. Unrelated panic must propagate untouched.
	func() {
		defer func() {
			if r := recover(); r != "unrelated-panic" {
				t.Fatalf("expected unrelated panic to propagate, got %v", r)
			}
		}()
		_ = WithPanicOnFaultRegion(region, func() error {
			panic("unrelated-panic")
		})
	}()

	// 4. Fault strictly INSIDE [base, base+len) (simulating backing file truncation /
	// SIGBUS inside mapped region) MUST cleanly recover into ErrMappedFault.
	if err := unix.Mprotect(buf[dataPages-pageSize:dataPages], unix.PROT_NONE); err != nil {
		t.Fatalf("Mprotect inner page PROT_NONE: %v", err)
	}
	faultErr := WithPanicOnFaultRegion(region, func() error {
		guardFaultSink = buf[dataPages-pageSize]
		return nil
	})
	if !errors.Is(faultErr, ErrMappedFault) {
		t.Fatalf("WithPanicOnFaultRegion on in-region fault got %v, want ErrMappedFault", faultErr)
	}
}
