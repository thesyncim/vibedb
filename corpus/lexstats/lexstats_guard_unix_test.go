//go:build unix

package lexstats

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/corpus/delta"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
	"golang.org/x/sys/unix"
)

var lexstatsGuardFaultSink byte

func assertStatsCloseDoesNotHang(t *testing.T, sf *StatsFile) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- sf.Close()
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("StatsFile.Close returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("StatsFile.Close hung after fault (pin leak)")
	}
}

func assertOverlayCloseDoesNotHang(t *testing.T, ov *StatsOverlay) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- ov.Close()
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("StatsOverlay.Close returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("StatsOverlay.Close hung after fault (pin leak)")
	}
}

func TestMmapProtNoneGuardPagesAndFaultRecovery(t *testing.T) {
	b, err := NewBuilder(BuilderConfig{
		BaseGen:         19,
		LiveDocCount:    200,
		LiveTotalDocLen: 4000,
	})
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	for i := 0; i < 64; i++ {
		if err := b.AddTerm(fmt.Sprintf("signal_%03d", i), uint64(1+i)); err != nil {
			t.Fatalf("AddTerm: %v", err)
		}
	}
	raw, _, err := b.BuildBytes()
	if err != nil {
		t.Fatalf("BuildBytes: %v", err)
	}

	pageSize := os.Getpagesize()
	dataPages := ((len(raw) + pageSize - 1) / pageSize) * pageSize
	totalMap := pageSize + dataPages + pageSize
	buf, err := unix.Mmap(-1, 0, totalMap, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		t.Fatalf("Mmap: %v", err)
	}
	defer func() { _ = unix.Munmap(buf) }()

	// Place VLXS0001 image flush against the trailing PROT_NONE guard page.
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
	sf, err := openRegion(region, nil, WithExpectedBaseGen(19), WithPanicOnFault(true))
	if err != nil {
		t.Fatalf("openRegion: %v", err)
	}

	// Verify 3-index read-only slice cannot write into PROT_READ on append.
	termSlice, id, df, ok := sf.TermAt(63)
	if !ok || id != 63 || df != 64 || cap(termSlice) != len(termSlice) {
		t.Fatalf("TermAt(63) invalid: id=%d df=%d len=%d cap=%d ok=%v", id, df, len(termSlice), cap(termSlice), ok)
	}
	_ = append(termSlice, 'X')

	if err := sf.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity under guard pages: %v", err)
	}

	// Attach a StatsOverlay over sf so we also verify fault recovery through overlay.
	db, _ := delta.NewBuilder(19, 1, delta.BuilderConfig{MinOrdinal: 1000})
	_ = db.AddDoc(delta.DeltaDocInput{
		ExternalID: 5000,
		TokenCount: 20,
		Terms:      []delta.TermFreq{{Term: "signal_000", TF: 2}},
	})
	dBytes, _, err := db.BuildBytes()
	if err != nil {
		t.Fatalf("delta BuildBytes: %v", err)
	}
	st, err := delta.OpenStackBytes([][]byte{dBytes})
	if err != nil {
		t.Fatalf("OpenStackBytes: %v", err)
	}
	defer func() { _ = st.Close() }()

	ov, err := NewOverlay(sf, st, OverlayOptions{})
	if err != nil {
		t.Fatalf("NewOverlay: %v", err)
	}

	// Out-of-region PROT_NONE fault MUST re-panic (never swallowed).
	func() {
		defer func() {
			if rec := recover(); rec == nil {
				t.Fatal("expected out-of-region fault inside StatsFile.WithFaultGuard to re-panic")
			}
		}()
		_ = sf.WithFaultGuard(func() error {
			lexstatsGuardFaultSink = buf[end]
			return nil
		})
	}()
	func() {
		defer func() {
			if rec := recover(); rec == nil {
				t.Fatal("expected out-of-region fault inside StatsOverlay.WithFaultGuard to re-panic")
			}
		}()
		_ = ov.WithFaultGuard(func() error {
			lexstatsGuardFaultSink = buf[end]
			return nil
		})
	}()

	// Revoke permissions on all body pages to simulate file truncation (SIGBUS).
	if err := unix.Mprotect(buf[pageSize:end], unix.PROT_NONE); err != nil {
		t.Fatalf("Mprotect body PROT_NONE: %v", err)
	}

	if err := sf.VerifyIntegrity(); !errors.Is(err, ErrFault) {
		t.Fatalf("VerifyIntegrity on faulted page = %v, want ErrFault", err)
	}
	for _, tc := range []struct {
		name string
		fn   func() error
	}{
		{"DF", func() error { _ = sf.DF(10); return nil }},
		{"IDF", func() error { _ = sf.IDF(10); return nil }},
		{"BM25Score", func() error { _ = sf.BM25Score(2, 20, 10, DefaultBM25K1, DefaultBM25B); return nil }},
		{"LookupTermID", func() error { _, _ = sf.LookupTermID("signal_010"); return nil }},
		{"DFByTerm", func() error { _ = sf.DFByTerm("signal_010"); return nil }},
		{"ForEachTerm", func() error {
			sf.ForEachTerm(func([]byte, uint32, uint64) bool { return true })
			return nil
		}},
	} {
		if err := sf.WithFaultGuard(tc.fn); !errors.Is(err, ErrFault) {
			t.Fatalf("StatsFile.%s under WithFaultGuard = %v, want ErrFault", tc.name, err)
		}
	}

	// Base-fallthrough reads through StatsOverlay.WithFaultGuard must also recover as ErrFault.
	if err := ov.WithFaultGuard(func() error {
		_ = ov.DF(10)
		return nil
	}); !errors.Is(err, ErrFault) {
		t.Fatalf("StatsOverlay.DF fallthrough under WithFaultGuard = %v, want ErrFault", err)
	}
	if err := ov.WithFaultGuard(func() error {
		_ = ov.DFByTerm("signal_010")
		return nil
	}); !errors.Is(err, ErrFault) {
		t.Fatalf("StatsOverlay.DFByTerm fallthrough under WithFaultGuard = %v, want ErrFault", err)
	}

	// Zero pin leaks: both Close calls complete promptly.
	assertOverlayCloseDoesNotHang(t, ov)
	assertStatsCloseDoesNotHang(t, sf)

	// Open with WithPanicOnFault(true) recovers in-region fault cleanly as ErrFault.
	faultRegion, err := storeio.NewReadOnlyRegionFromBytes(buf[start:end:end])
	if err != nil {
		t.Fatalf("NewReadOnlyRegionFromBytes faultRegion: %v", err)
	}
	if _, err := openRegion(faultRegion, nil, WithPanicOnFault(true)); !errors.Is(err, ErrFault) {
		t.Fatalf("openRegion on faulted page = %v, want ErrFault", err)
	}
}

func TestOpenRejectsSymlinkAndDirectoryUnix(t *testing.T) {
	dir := t.TempDir()
	realPath := filepath.Join(dir, "valid.vlxs")
	b, err := NewBuilder(BuilderConfig{BaseGen: 1, LiveDocCount: 5, LiveTotalDocLen: 50})
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	_ = b.AddTerm("alpha", 2)
	if _, err := b.WriteFile(realPath); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	linkPath := filepath.Join(dir, "link.vlxs")
	if err := os.Symlink(realPath, linkPath); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	if _, err := Open(linkPath); !errors.Is(err, ErrSymlink) {
		t.Fatalf("Open(symlink) = %v, want ErrSymlink", err)
	}

	// Directory must be rejected as non-regular file.
	if _, err := Open(dir); !errors.Is(err, ErrCorruptStats) {
		t.Fatalf("Open(dir) = %v, want ErrCorruptStats", err)
	}
}

func TestSweepOrphanTempsIgnoresSymlinksUnix(t *testing.T) {
	dir := t.TempDir()
	realFile := filepath.Join(dir, "keep.vlxs")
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

func TestWriteFileAndSweepWithSymlinkedParentDirUnix(t *testing.T) {
	root := t.TempDir()
	realDir := filepath.Join(root, "real-volume")
	if err := os.Mkdir(realDir, 0o700); err != nil {
		t.Fatalf("Mkdir realDir: %v", err)
	}
	linkDir := filepath.Join(root, "link-volume")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatalf("Symlink parent dir: %v", err)
	}

	b, err := NewBuilder(BuilderConfig{BaseGen: 7, LiveDocCount: 4, LiveTotalDocLen: 40})
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	_ = b.AddTerm("alpha", 2)

	// WriteFile through a symlinked parent directory (e.g. /tmp -> /private/tmp)
	// must publish and fsync the directory cleanly without ErrDurabilityUnknown.
	target := filepath.Join(linkDir, "stats.vlxs")
	sum, err := b.WriteFile(target)
	if err != nil {
		t.Fatalf("WriteFile via symlinked parent dir = %v, want nil", err)
	}
	if sum.VocabSize != 1 || sum.DocCount != 4 {
		t.Fatalf("unexpected summary: %+v", sum)
	}

	// Open through symlinked parent dir succeeds because leaf file is regular.
	sf, err := Open(target, WithExpectedBaseGen(7))
	if err != nil {
		t.Fatalf("Open via symlinked parent dir = %v, want nil", err)
	}
	if sf.DFByTerm("alpha") != 2 {
		t.Fatalf("DFByTerm(alpha) = %d, want 2", sf.DFByTerm("alpha"))
	}
	_ = sf.Close()

	// Leaf symlink inside the symlinked parent dir is STILL rejected via O_NOFOLLOW.
	leafLink := filepath.Join(linkDir, "leaf-link.vlxs")
	if err := os.Symlink(target, leafLink); err != nil {
		t.Fatalf("Symlink leaf: %v", err)
	}
	if _, err := Open(leafLink); !errors.Is(err, ErrSymlink) {
		t.Fatalf("Open leaf symlink = %v, want ErrSymlink", err)
	}

	// SweepOrphanTemps through a symlinked parent dir removes orphan temps and fsyncs cleanly.
	orphan := filepath.Join(linkDir, TempPrefix+"orphan1")
	if err := os.WriteFile(orphan, []byte("partial"), 0o600); err != nil {
		t.Fatalf("WriteFile orphan: %v", err)
	}
	removed, err := SweepOrphanTemps(linkDir)
	if err != nil || removed != 1 {
		t.Fatalf("SweepOrphanTemps(linkDir) = (%d, %v), want (1, nil)", removed, err)
	}
}

func TestOpenMmapNoFollowMemLifecycleIdempotent(t *testing.T) {
	disable := memlife.EnableDebugTracking()
	defer disable()
	before := memlife.Snapshot()

	b, err := NewBuilder(BuilderConfig{BaseGen: 9, LiveDocCount: 2, LiveTotalDocLen: 20})
	if err != nil {
		t.Fatal(err)
	}
	_ = b.AddTerm("beta", 1)
	target := filepath.Join(t.TempDir(), "stats.vlxs")
	if _, err := b.WriteFile(target); err != nil {
		t.Fatal(err)
	}
	region, unmap, err := openMmapNoFollow(target)
	if err != nil {
		t.Fatal(err)
	}
	if got := memlife.LiveBytes(memlife.TagStoreIOArena); got <= before.Tags[memlife.TagStoreIOArena].LiveBytes {
		_ = region.Close()
		_ = unmap()
		t.Fatalf("TagStoreIOArena not incremented on openMmapNoFollow (live=%d)", got)
	}
	if err := region.Close(); err != nil {
		_ = unmap()
		t.Fatal(err)
	}
	if err := unmap(); err != nil {
		t.Fatal(err)
	}
	// Second unmap must be idempotent and not double-free.
	if err := unmap(); err != nil {
		t.Fatal(err)
	}
	memlife.AssertDeltaZero(t, before, memlife.TagStoreIOArena)
}
