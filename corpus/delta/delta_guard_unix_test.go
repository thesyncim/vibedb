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
		MinOrdinal: 10000,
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

func assertStackCloseDoesNotHang(t *testing.T, st *DeltaStack) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- st.Close()
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("DeltaStack.Close returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("DeltaStack.Close hung after fault (pin leak)")
	}
}

func TestDeltaStackProtNoneGuardPagesAndFaultRecovery(t *testing.T) {
	// Build three valid stacked segments and map each between PROT_NONE guard pages
	// to verify outermost (seg0), middle (seg1), and innermost (seg2) fault recovery.
	b0, _ := NewBuilder(21, 1, BuilderConfig{SourceTag: "stack-guard", MinOrdinal: 10000})
	_ = b0.ShadowBaseOrdinal(1)
	_ = b0.RecordShadowedTermDF("alpha", 1)
	_ = b0.AddDoc(DeltaDocInput{
		ExternalID: 1001,
		TokenCount: 10,
		Payload:    []byte("seg0-payload"),
		Terms:      []TermFreq{{Term: "alpha", TF: 2}},
	})
	raw0, _, err := b0.BuildBytes()
	if err != nil {
		t.Fatalf("b0.BuildBytes: %v", err)
	}

	b1, _ := NewBuilder(21, 2, BuilderConfig{SourceTag: "stack-guard", MinOrdinal: 20000})
	_ = b1.ShadowBaseOrdinal(2)
	_ = b1.RecordShadowedTermDF("alpha", 1)
	_ = b1.AddDoc(DeltaDocInput{
		ExternalID: 1002,
		TokenCount: 12,
		Payload:    []byte("seg1-payload"),
		Terms:      []TermFreq{{Term: "alpha", TF: 3}},
	})
	raw1, _, err := b1.BuildBytes()
	if err != nil {
		t.Fatalf("b1.BuildBytes: %v", err)
	}

	b2, _ := NewBuilder(21, 3, BuilderConfig{SourceTag: "stack-guard", MinOrdinal: 30000})
	_ = b2.ShadowBaseOrdinal(3)
	_ = b2.RecordShadowedTermDF("alpha", 1)
	_ = b2.AddDoc(DeltaDocInput{
		ExternalID: 1003,
		TokenCount: 14,
		Payload:    []byte("seg2-payload"),
		Terms:      []TermFreq{{Term: "alpha", TF: 4}},
	})
	raw2, _, err := b2.BuildBytes()
	if err != nil {
		t.Fatalf("b2.BuildBytes: %v", err)
	}

	pageSize := os.Getpagesize()
	mapGuarded := func(raw []byte) (fullBuf []byte, dataStart, dataEnd int, seg *Segment) {
		dataPages := ((len(raw) + pageSize - 1) / pageSize) * pageSize
		total := pageSize + dataPages + pageSize
		buf, mErr := unix.Mmap(-1, 0, total, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
		if mErr != nil {
			t.Fatalf("Mmap: %v", mErr)
		}
		end := pageSize + dataPages
		start := end - len(raw)
		copy(buf[start:end], raw)
		if err := unix.Mprotect(buf[:pageSize], unix.PROT_NONE); err != nil {
			t.Fatalf("Mprotect lead: %v", err)
		}
		if err := unix.Mprotect(buf[pageSize:end], unix.PROT_READ); err != nil {
			t.Fatalf("Mprotect body: %v", err)
		}
		if err := unix.Mprotect(buf[end:total], unix.PROT_NONE); err != nil {
			t.Fatalf("Mprotect trail: %v", err)
		}
		reg, rErr := storeio.NewReadOnlyRegionFromBytes(buf[start:end:end])
		if rErr != nil {
			t.Fatalf("NewReadOnlyRegionFromBytes: %v", rErr)
		}
		s, oErr := openRegion(reg, WithPanicOnFault(true))
		if oErr != nil {
			t.Fatalf("openRegion: %v", oErr)
		}
		return buf, pageSize, end, s
	}

	buf0, body0Start, body0End, seg0 := mapGuarded(raw0)
	defer func() { _ = unix.Munmap(buf0) }()
	buf1, body1Start, body1End, seg1 := mapGuarded(raw1)
	defer func() { _ = unix.Munmap(buf1) }()
	buf2, body2Start, body2End, seg2 := mapGuarded(raw2)
	defer func() { _ = unix.Munmap(buf2) }()

	st, err := buildStack([]*Segment{seg0, seg1, seg2}, resolveOpenConfig(nil))
	if err != nil {
		t.Fatalf("buildStack: %v", err)
	}

	// Non-fault guarded reads across all 3 segments succeed.
	dst := make([]byte, 32)
	if err := st.WithFaultGuard(func() error {
		added, shadowed := st.TermDFDelta("alpha")
		if added != 3 || shadowed != 3 {
			t.Fatalf("TermDFDelta = (%d,%d), want (3,3)", added, shadowed)
		}
		if p, ok := st.DocPayloadInto(0, 0, dst); !ok || string(p) != "seg0-payload" {
			t.Fatalf("DocPayloadInto(0,0) = %q, %v", p, ok)
		}
		if p, ok := st.DocPayloadInto(1, 0, dst); !ok || string(p) != "seg1-payload" {
			t.Fatalf("DocPayloadInto(1,0) = %q, %v", p, ok)
		}
		if p, ok := st.DocPayloadInto(2, 0, dst); !ok || string(p) != "seg2-payload" {
			t.Fatalf("DocPayloadInto(2,0) = %q, %v", p, ok)
		}
		return nil
	}); err != nil {
		t.Fatalf("WithFaultGuard non-fault: %v", err)
	}

	// Out-of-region fault MUST re-panic (never swallowed by nested guards).
	func() {
		defer func() {
			if rec := recover(); rec == nil {
				t.Fatal("expected out-of-region fault inside DeltaStack.WithFaultGuard to re-panic")
			}
		}()
		_ = st.WithFaultGuard(func() error {
			deltaGuardFaultSink = buf2[body2End]
			return nil
		})
	}()

	checkSingleWrappedErrFault := func(label string, err error) {
		t.Helper()
		if !errors.Is(err, ErrFault) {
			t.Fatalf("%s under DeltaStack.WithFaultGuard = %v, want ErrFault", label, err)
		}
		// Verify ErrFault is not double-wrapped across nested regions.
		msg := err.Error()
		first := len(ErrFault.Error())
		if len(msg) > first && errors.Is(errors.Unwrap(err), ErrFault) {
			t.Fatalf("%s double-wrapped ErrFault: %v", label, err)
		}
	}

	// 1. Fault on segment 2 (innermost guard) recovers as ErrFault.
	if err := unix.Mprotect(buf2[body2Start:body2End], unix.PROT_NONE); err != nil {
		t.Fatalf("Mprotect seg2 PROT_NONE: %v", err)
	}
	for _, tc := range []struct {
		name string
		fn   func() error
	}{
		{"seg2-ForEachLivePosting", func() error {
			st.ForEachLivePosting("alpha", func(int, uint32, uint32) bool { return true })
			return nil
		}},
		{"seg2-TermDFDelta", func() error { _, _ = st.TermDFDelta("alpha"); return nil }},
		{"seg2-Doc", func() error { _, _ = st.Doc(2, 0); return nil }},
		{"seg2-DocPayloadInto", func() error { _, _ = st.DocPayloadInto(2, 0, dst); return nil }},
	} {
		checkSingleWrappedErrFault(tc.name, st.WithFaultGuard(tc.fn))
	}

	// 2. Fault on segment 1 (middle guard) recovers as ErrFault (innermost re-panics to middle).
	if err := unix.Mprotect(buf1[body1Start:body1End], unix.PROT_NONE); err != nil {
		t.Fatalf("Mprotect seg1 PROT_NONE: %v", err)
	}
	for _, tc := range []struct {
		name string
		fn   func() error
	}{
		{"seg1-Doc", func() error { _, _ = st.Doc(1, 0); return nil }},
		{"seg1-DocPayloadInto", func() error { _, _ = st.DocPayloadInto(1, 0, dst); return nil }},
		{"seg1-ForEachLivePosting", func() error {
			st.ForEachLivePosting("alpha", func(int, uint32, uint32) bool { return true })
			return nil
		}},
	} {
		checkSingleWrappedErrFault(tc.name, st.WithFaultGuard(tc.fn))
	}

	// 3. Fault on segment 0 (outermost guard) recovers as ErrFault (inner & middle re-panic to outermost).
	if err := unix.Mprotect(buf0[body0Start:body0End], unix.PROT_NONE); err != nil {
		t.Fatalf("Mprotect seg0 PROT_NONE: %v", err)
	}
	for _, tc := range []struct {
		name string
		fn   func() error
	}{
		{"seg0-Doc", func() error { _, _ = st.Doc(0, 0); return nil }},
		{"seg0-DocPayloadInto", func() error { _, _ = st.DocPayloadInto(0, 0, dst); return nil }},
		{"seg0-TermDFDelta", func() error { _, _ = st.TermDFDelta("alpha"); return nil }},
	} {
		checkSingleWrappedErrFault(tc.name, st.WithFaultGuard(tc.fn))
	}

	// Verify zero pin leaks across all 3 nested guards: Close completes promptly.
	assertStackCloseDoesNotHang(t, st)
}

func TestSweepOrphanTempsIgnoresSymlinksUnix(t *testing.T) {
	dir := t.TempDir()
	realFile := filepath.Join(dir, "keep.vdelta")
	if err := os.WriteFile(realFile, []byte("keep"), 0o600); err != nil {
		t.Fatalf("write real: %v", err)
	}
	linkPath := filepath.Join(dir, TempPrefix+"symlink")
	if err := os.Symlink(realFile, linkPath); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	removed, err := SweepOrphanTemps(dir)
	if err != nil || removed != 0 {
		t.Fatalf("SweepOrphanTemps = (%d, %v), want (0, nil)", removed, err)
	}
	if _, err := os.Lstat(linkPath); err != nil {
		t.Fatalf("symlink unexpectedly removed: %v", err)
	}
	if _, err := os.Stat(realFile); err != nil {
		t.Fatalf("target file unexpectedly removed: %v", err)
	}
}
