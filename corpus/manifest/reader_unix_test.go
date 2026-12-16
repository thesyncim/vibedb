//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package manifest

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
)

func pinFileNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(dir, PinsDirname))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), pinFileSuffix) {
			out = append(out, e.Name())
		}
	}
	return out
}

func TestParsePinFilename(t *testing.T) {
	t.Parallel()

	if gen, ok := parsePinFilename("42-0123456789abcdef.pin"); !ok || gen != 42 {
		t.Fatalf("parsePinFilename(valid) = (%d, %v)", gen, ok)
	}
	for _, bad := range []string{
		"", ".registry.lock", "42.pin", "42-0123456789abcdef", "0-0123456789abcdef.pin",
		"042-0123456789abcdef.pin", "42-0123456789ABCDEF.pin", "42-0123.pin", "x-0123456789abcdef.pin",
		"42-0123456789abcdeg.pin", "-0123456789abcdef.pin",
	} {
		if _, ok := parsePinFilename(bad); ok {
			t.Errorf("parsePinFilename(%q) accepted", bad)
		}
	}
}

func TestReaderCoexistsWithWriterAndPinsAcrossGC(t *testing.T) {
	t.Parallel()

	if _, err := OpenReader(""); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("OpenReader(empty) = %v, want ErrInvalidConfig", err)
	}
	if _, err := OpenReader(filepath.Join(t.TempDir(), "absent")); !errors.Is(err, ErrMissingArtifact) {
		t.Fatalf("OpenReader(absent) = %v, want ErrMissingArtifact", err)
	}
	if _, err := OpenReader(t.TempDir(), WithMaxManifestBytes(0)); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("OpenReader(maxManifestBytes=0) = %v, want ErrInvalidConfig", err)
	}

	dir := t.TempDir()
	m := mustOpen(t, dir)
	defer func() { _ = m.Close() }()

	// The reader opens while the writer owns the exclusive directory lock.
	r, err := OpenReader(dir)
	if err != nil {
		t.Fatalf("OpenReader while writer is open: %v", err)
	}
	if r.Dir() != dir {
		t.Fatalf("Reader.Dir() = %q", r.Dir())
	}
	if _, err := r.CurrentGen(); !errors.Is(err, ErrNoGeneration) {
		t.Fatalf("CurrentGen before publish = %v, want ErrNoGeneration", err)
	}
	if _, err := r.PinLatest(); !errors.Is(err, ErrNoGeneration) {
		t.Fatalf("PinLatest before publish = %v, want ErrNoGeneration", err)
	}
	if _, err := r.Pin(0); !errors.Is(err, ErrGenerationNotFound) {
		t.Fatalf("Pin(0) = %v, want ErrGenerationNotFound", err)
	}
	if names := pinFileNames(t, dir); len(names) != 0 {
		t.Fatalf("failed pins left files behind: %v", names)
	}

	g1 := publishBase(t, m, dir, 1, "generation one")
	if gen, err := r.CurrentGen(); err != nil || gen != 1 {
		t.Fatalf("CurrentGen = (%d, %v), want 1", gen, err)
	}
	latest, err := r.Latest()
	if err != nil || latest.ManifestSHA256 != g1.ManifestSHA256 {
		t.Fatalf("Latest = (%v, %v)", latest, err)
	}

	pin, err := r.PinLatest()
	if err != nil {
		t.Fatalf("PinLatest: %v", err)
	}
	if pin.Gen() != 1 || pin.Released() || pin.Manifest().ManifestSHA256 != g1.ManifestSHA256 {
		t.Fatalf("unexpected pin: gen=%d released=%v", pin.Gen(), pin.Released())
	}
	if err := r.Close(); !errors.Is(err, ErrPinsActive) {
		t.Fatalf("Reader.Close with an active pin = %v, want ErrPinsActive", err)
	}

	publishBase(t, m, dir, 2, "generation two")
	publishBase(t, m, dir, 3, "generation three")

	// The writer's GC sees the pin held by a different open file description.
	report, err := m.CollectGarbage(1)
	if err != nil {
		t.Fatalf("CollectGarbage: %v", err)
	}
	if !slices.Equal(report.SkippedPinned, []uint64{1}) || !slices.Equal(report.RemovedGenerations, []uint64{2}) {
		t.Fatalf("GC with external pin: skipped=%v removed=%v", report.SkippedPinned, report.RemovedGenerations)
	}
	if report.StalePinsRemoved != 0 {
		t.Fatalf("GC removed %d live pins as stale", report.StalePinsRemoved)
	}
	f, err := pin.OpenArtifact(g1.Base.Path)
	if err != nil {
		t.Fatalf("OpenArtifact on a pinned generation after GC: %v", err)
	}
	body, _ := io.ReadAll(f)
	_ = f.Close()
	if string(body) != "generation one" {
		t.Fatalf("pinned artifact content = %q", body)
	}
	if err := pin.Verify(); err != nil {
		t.Fatalf("pin.Verify: %v", err)
	}
	if _, err := pin.OpenArtifact("base-003.seg"); !errors.Is(err, ErrMissingArtifact) {
		t.Fatalf("OpenArtifact(not pinned) = %v, want ErrMissingArtifact", err)
	}

	// A second pin on an explicit generation stacks with the first.
	pin2, err := r.Pin(1)
	if err != nil {
		t.Fatalf("Pin(1): %v", err)
	}
	if err := pin.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if err := pin.Release(); err != nil {
		t.Fatalf("second Release: %v", err)
	}
	if !pin.Released() || pin.Manifest() != nil {
		t.Fatal("released pin still exposes its manifest")
	}
	if _, err := pin.OpenArtifact(g1.Base.Path); !errors.Is(err, ErrPinReleased) {
		t.Fatalf("OpenArtifact after Release = %v, want ErrPinReleased", err)
	}
	if err := pin.Verify(); !errors.Is(err, ErrPinReleased) {
		t.Fatalf("Verify after Release = %v, want ErrPinReleased", err)
	}
	if report, err = m.CollectGarbage(1); err != nil || !slices.Equal(report.SkippedPinned, []uint64{1}) {
		t.Fatalf("GC with one of two pins released: (%+v, %v)", report, err)
	}
	if err := pin2.Release(); err != nil {
		t.Fatal(err)
	}
	if names := pinFileNames(t, dir); len(names) != 0 {
		t.Fatalf("released pins left files behind: %v", names)
	}

	report, err = m.CollectGarbage(1)
	if err != nil || !slices.Equal(report.RemovedGenerations, []uint64{1}) ||
		!slices.Contains(report.RemovedArtifacts, g1.Base.Path) {
		t.Fatalf("GC after release: (%+v, %v)", report, err)
	}
	if _, err := r.Pin(1); !errors.Is(err, ErrGenerationNotFound) {
		t.Fatalf("Pin(collected) = %v, want ErrGenerationNotFound", err)
	}
	if names := pinFileNames(t, dir); len(names) != 0 {
		t.Fatalf("failed pin left a file behind: %v", names)
	}

	// A pinned artifact that was truncated behind the manifest fails closed.
	pin3, err := r.PinLatest()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "base-003.seg"), []byte("short"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := pin3.OpenArtifact("base-003.seg"); !errors.Is(err, ErrSizeMismatch) {
		t.Fatalf("OpenArtifact(truncated) = %v, want ErrSizeMismatch", err)
	}
	if err := pin3.Verify(); !errors.Is(err, ErrSizeMismatch) {
		t.Fatalf("Verify(truncated) = %v, want ErrSizeMismatch", err)
	}
	if err := pin3.Release(); err != nil {
		t.Fatal(err)
	}

	if err := r.Close(); err != nil {
		t.Fatalf("Reader.Close: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("second Reader.Close: %v", err)
	}
	if _, err := r.CurrentGen(); !errors.Is(err, ErrClosed) {
		t.Fatalf("CurrentGen after Close = %v", err)
	}
	if _, err := r.Latest(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Latest after Close = %v", err)
	}
	if _, err := r.PinLatest(); !errors.Is(err, ErrClosed) {
		t.Fatalf("PinLatest after Close = %v", err)
	}
	var nilReader *Reader
	if nilReader.Dir() != "" || nilReader.Close() != nil {
		t.Fatal("nil Reader accessors must be inert")
	}
	if _, err := nilReader.PinLatest(); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil Reader PinLatest = %v", err)
	}
	var nilPin *ReaderPin
	if nilPin.Gen() != 0 || !nilPin.Released() || nilPin.Release() != nil || nilPin.Manifest() != nil {
		t.Fatal("nil ReaderPin accessors must be inert")
	}
}

func TestStalePinFilesAreSweptByGC(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	m := mustOpen(t, dir)
	defer func() { _ = m.Close() }()
	publishBase(t, m, dir, 1, "one")
	publishBase(t, m, dir, 2, "two")

	// A pin file nobody locks is what a reader that died leaves behind.
	pinsDir := filepath.Join(dir, PinsDirname)
	if err := os.MkdirAll(pinsDir, 0o750); err != nil {
		t.Fatal(err)
	}
	stale := filepath.Join(pinsDir, "1-00112233aabbccdd.pin")
	if err := os.WriteFile(stale, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	unrelated := filepath.Join(pinsDir, "README")
	if err := os.WriteFile(unrelated, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}

	report, err := m.CollectGarbage(1)
	if err != nil {
		t.Fatalf("CollectGarbage: %v", err)
	}
	if report.StalePinsRemoved != 1 || !slices.Equal(report.RemovedGenerations, []uint64{1}) || len(report.SkippedPinned) != 0 {
		t.Fatalf("GC with a stale pin: %+v", report)
	}
	if _, err := os.Lstat(stale); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale pin file survived GC: %v", err)
	}
	if _, err := os.Lstat(unrelated); err != nil {
		t.Fatalf("GC touched an unrelated file under pins/: %v", err)
	}

	// A symlinked pin entry is refused rather than followed.
	target := filepath.Join(dir, "base-002.seg")
	if err := os.Symlink(target, filepath.Join(pinsDir, "2-00112233aabbccdd.pin")); err != nil {
		t.Fatal(err)
	}
	publishBase(t, m, dir, 3, "three")
	if _, err := m.CollectGarbage(1); !errors.Is(err, ErrUnsafePath) {
		t.Fatalf("CollectGarbage with a symlinked pin = %v, want ErrUnsafePath", err)
	}
	if gens, _ := m.ListGenerations(); !slices.Equal(gens, []uint64{2, 3}) {
		t.Fatalf("generations after refused GC = %v, want [2 3]", gens)
	}
}

func TestReaderPinsNeverObserveCollectedArtifacts(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	m := mustOpen(t, dir)
	defer func() { _ = m.Close() }()
	publishBase(t, m, dir, 1, "seed")

	const rounds = 40
	done := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := OpenReader(dir)
			if err != nil {
				errCh <- err
				return
			}
			defer func() { _ = r.Close() }()
			for {
				select {
				case <-done:
					return
				default:
				}
				pin, err := r.PinLatest()
				if err != nil {
					errCh <- err
					return
				}
				verr := pin.Verify()
				_ = pin.Release()
				if verr != nil {
					errCh <- verr
					return
				}
			}
		}()
	}

	for gen := uint64(2); gen < 2+rounds; gen++ {
		name := "gen-" + strings.Repeat("x", int(gen%7)+1) + "-" + string(rune('a'+gen%26)) + ".seg"
		base := stageBase(t, dir, "base", filepath.ToSlash(filepath.Join("data", name+"."+string(rune('0'+gen%10))+string(rune('0'+gen/10)))), []byte(name))
		if _, err := m.Publish(GenerationManifest{Gen: gen, Base: base}); err != nil {
			t.Fatalf("Publish(%d): %v", gen, err)
		}
		if _, err := m.CollectGarbage(1); err != nil {
			t.Fatalf("CollectGarbage at gen %d: %v", gen, err)
		}
	}
	close(done)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("reader observed a collected or inconsistent generation: %v", err)
	}
}
