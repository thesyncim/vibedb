//go:build unix

package delta

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
	"golang.org/x/sys/unix"
)

var deltaGuardFaultSink byte

func assertSegmentCloseDoesNotHang(t *testing.T, s *Segment) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- s.Close()
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Segment.Close returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Segment.Close hung after fault (pin leak)")
	}
}

func TestMmapProtNoneGuardPagesAndFaultRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "guarded.vdelta")
	b, err := NewBuilder(11, 1, BuilderConfig{
		SourceTag:  "guard-test",
		MinOrdinal: 100,
		VectorDim:  4,
		QuantKind:  QuantSQ8,
	})
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	for i := uint32(0); i < 64; i++ {
		_ = b.ShadowBaseOrdinal(i * 4)
		_ = b.AddDoc(DeltaDocInput{
			ExternalID: uint64(500 + i),
			TokenCount: 10,
			Payload:    []byte("guarded-payload-bytes"),
			Terms:      []TermFreq{{Term: "alpha", TF: 2}, {Term: "beta", TF: 1}},
			Vector:     []float32{float32(i), -1.0, 2.0, 3.0},
		})
	}
	_ = b.TombstoneExternalID(0xabcd)
	_ = b.RecordShadowedTermDF("alpha", 5)

	if _, err := b.WriteFile(path); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	pageSize := os.Getpagesize()
	dataPages := ((len(raw) + pageSize - 1) / pageSize) * pageSize
	totalMap := pageSize + dataPages + pageSize
	buf, err := unix.Mmap(-1, 0, totalMap, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		t.Fatalf("Mmap: %v", err)
	}
	defer func() { _ = unix.Munmap(buf) }()

	// Place VDELTA01 image flush against trailing PROT_NONE guard page.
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
	seg, err := openRegion(region, WithExpectedBaseGen(11), WithPanicOnFault(true))
	if err != nil {
		t.Fatalf("openRegion: %v", err)
	}

	// Verify 3-index read-only slices cannot write into PROT_READ on append.
	sl, ok := seg.DocPayloadSlice(63)
	if !ok || len(sl) == 0 || cap(sl) != len(sl) {
		t.Fatalf("DocPayloadSlice(63) invalid: len=%d cap=%d ok=%v", len(sl), cap(sl), ok)
	}
	_ = append(sl, 0xFF)
	vr, ok := seg.VectorRawBytes(63)
	if !ok || len(vr) != 4 || cap(vr) != 4 {
		t.Fatalf("VectorRawBytes(63) invalid: len=%d cap=%d ok=%v", len(vr), cap(vr), ok)
	}
	_ = append(vr, 0xFF)
	if err := seg.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity under guard pages: %v", err)
	}

	// Out-of-region PROT_NONE fault must re-panic (never swallowed).
	func() {
		defer func() {
			if rec := recover(); rec == nil {
				t.Fatal("expected out-of-region fault to re-panic")
			}
		}()
		_ = seg.WithFaultGuard(func() error {
			deltaGuardFaultSink = buf[end]
			return nil
		})
	}()

	// Revoke read permissions on the final data page to simulate backing file truncation (SIGBUS).
	if err := unix.Mprotect(buf[end-pageSize:end], unix.PROT_NONE); err != nil {
		t.Fatalf("Mprotect inner page PROT_NONE: %v", err)
	}
	if err := seg.VerifyIntegrity(); !errors.Is(err, ErrFault) {
		t.Fatalf("VerifyIntegrity on faulted page = %v, want ErrFault", err)
	}
	if err := seg.WithFaultGuard(func() error {
		deltaGuardFaultSink = buf[end-1]
		return nil
	}); !errors.Is(err, ErrFault) {
		t.Fatalf("WithFaultGuard on faulted page = %v, want ErrFault", err)
	}

	// Fault inside pinned lookups must not leak pins (Close must not hang).
	if err := unix.Mprotect(buf[pageSize:end], unix.PROT_NONE); err != nil {
		t.Fatalf("Mprotect all body PROT_NONE: %v", err)
	}
	dst := make([]byte, 32)
	for _, tc := range []struct {
		name string
		fn   func() error
	}{
		{"IsShadowed", func() error { _ = seg.IsShadowed(4); return nil }},
		{"IsExternalIDShadowed", func() error { _ = seg.IsExternalIDShadowed(0xabcd); return nil }},
		{"LookupExternalID", func() error { _, _ = seg.LookupExternalID(510); return nil }},
		{"DocPayloadInto", func() error { _, _ = seg.DocPayloadInto(0, dst); return nil }},
		{"ForEachPosting", func() error { seg.ForEachPosting("alpha", func(uint32, uint32) bool { return true }); return nil }},
		{"ShadowedTermDF", func() error { _ = seg.ShadowedTermDF("alpha"); return nil }},
	} {
		if err := seg.WithFaultGuard(tc.fn); !errors.Is(err, ErrFault) {
			t.Fatalf("%s under WithFaultGuard err = %v, want ErrFault", tc.name, err)
		}
	}
	assertSegmentCloseDoesNotHang(t, seg)

	// Open with WithPanicOnFault(true) recovers in-region fault cleanly as ErrFault.
	faultRegion, err := storeio.NewReadOnlyRegionFromBytes(buf[start:end:end])
	if err != nil {
		t.Fatalf("NewReadOnlyRegionFromBytes faultRegion: %v", err)
	}
	if _, err := openRegion(faultRegion, WithPanicOnFault(true)); !errors.Is(err, ErrFault) {
		t.Fatalf("openRegion on faulted page = %v, want ErrFault", err)
	}
}
