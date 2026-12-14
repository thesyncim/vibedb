//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package manifest

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestUnixSymlinkRejectionEverywhere(t *testing.T) {
	t.Parallel()

	t.Run("intra-directory symlink artifact rejected on Publish", func(t *testing.T) {
		dir := t.TempDir()
		realSHA, realSize := stageFile(t, dir, "real.bin", []byte("real content"))
		if err := os.Symlink("real.bin", filepath.Join(dir, "link.bin")); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		m := mustOpen(t, dir)
		defer func() { _ = m.Close() }()

		_, err := m.Publish(GenerationManifest{
			Gen:  1,
			Base: ArtifactRef{ID: "b1", Path: "link.bin", SHA256: realSHA, SizeBytes: realSize},
		})
		if !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("Publish intra-dir symlink = %v, want ErrUnsafePath", err)
		}
		if _, _, err := HashFile(filepath.Join(dir, "link.bin")); !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("HashFile symlink = %v, want ErrUnsafePath", err)
		}
	})

	t.Run("escaping symlink artifact rejected on Publish", func(t *testing.T) {
		outsideDir := t.TempDir()
		outsideFile := filepath.Join(outsideDir, "secret.bin")
		if err := os.WriteFile(outsideFile, []byte("outside secret"), 0o600); err != nil {
			t.Fatal(err)
		}
		outSHA, outSize, err := HashFile(outsideFile)
		if err != nil {
			t.Fatal(err)
		}

		dir := t.TempDir()
		if err := os.Symlink(outsideFile, filepath.Join(dir, "escape.bin")); err != nil {
			t.Fatal(err)
		}
		m := mustOpen(t, dir)
		defer func() { _ = m.Close() }()

		_, err = m.Publish(GenerationManifest{
			Gen:  1,
			Base: ArtifactRef{ID: "b1", Path: "escape.bin", SHA256: outSHA, SizeBytes: outSize},
		})
		if !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("Publish escaping symlink = %v, want ErrUnsafePath", err)
		}
	})

	t.Run("symlinked intermediate subdirectory rejected on Publish", func(t *testing.T) {
		dir := t.TempDir()
		realSHA, realSize := stageFile(t, dir, "realdir/seg.bin", []byte("real seg"))
		if err := os.Symlink("realdir", filepath.Join(dir, "linkdir")); err != nil {
			t.Fatal(err)
		}
		m := mustOpen(t, dir)
		defer func() { _ = m.Close() }()

		_, err := m.Publish(GenerationManifest{
			Gen:  1,
			Base: ArtifactRef{ID: "b1", Path: "linkdir/seg.bin", SHA256: realSHA, SizeBytes: realSize},
		})
		if !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("Publish symlinked subdir = %v, want ErrUnsafePath", err)
		}
	})

	t.Run("symlinked manifest root dir rejected on Open", func(t *testing.T) {
		realDir := t.TempDir()
		linkDir := filepath.Join(t.TempDir(), "linked-root")
		if err := os.Symlink(realDir, linkDir); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(linkDir); !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("Open symlinked dir = %v, want ErrUnsafePath", err)
		}

		dangling := filepath.Join(t.TempDir(), "dangling-root")
		if err := os.Symlink(filepath.Join(t.TempDir(), "nonexistent-target"), dangling); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dangling); !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("Open dangling symlink dir = %v, want ErrUnsafePath", err)
		}
	})

	t.Run("symlinked CURRENT rejected on Open", func(t *testing.T) {
		dir := t.TempDir()
		m := mustOpen(t, dir)
		b1 := stageBase(t, dir, "b1", "b1.bin", []byte("gen1"))
		if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
			t.Fatal(err)
		}
		_ = m.Close()

		stageFile(t, dir, "fake-current", []byte("1\n"))
		if err := os.Remove(filepath.Join(dir, CurrentFilename)); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("fake-current", filepath.Join(dir, CurrentFilename)); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir); !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("Open symlinked CURRENT = %v, want ErrUnsafePath", err)
		}
	})

	t.Run("symlinked MANIFEST-1.json rejected on Open", func(t *testing.T) {
		dir := t.TempDir()
		m := mustOpen(t, dir)
		b1 := stageBase(t, dir, "b1", "b1.bin", []byte("gen1"))
		if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
			t.Fatal(err)
		}
		_ = m.Close()

		m1Path := filepath.Join(dir, ManifestFilename(1))
		raw, err := os.ReadFile(m1Path)
		if err != nil {
			t.Fatal(err)
		}
		stageFile(t, dir, "alt-manifest.json", raw)
		if err := os.Remove(m1Path); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("alt-manifest.json", m1Path); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir); !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("Open symlinked MANIFEST-1.json = %v, want ErrUnsafePath", err)
		}
	})

	t.Run("symlinked lock file rejected on Open", func(t *testing.T) {
		dir := t.TempDir()
		stageFile(t, dir, "other.dat", []byte("x"))
		if err := os.Symlink("other.dat", filepath.Join(dir, LockFilename)); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir); !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("Open symlinked lock = %v, want ErrUnsafePath", err)
		}
	})

	t.Run("symlinked orphan temp file rejected on Open", func(t *testing.T) {
		dir := t.TempDir()
		stageFile(t, dir, "target.dat", []byte("x"))
		if err := os.Symlink("target.dat", filepath.Join(dir, TempPrefix+"evil")); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir); !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("Open symlinked .tmp-* = %v, want ErrUnsafePath", err)
		}
	})

	t.Run("symlinked uncommitted MANIFEST-2.json rejected on Open", func(t *testing.T) {
		dir := t.TempDir()
		m := mustOpen(t, dir)
		b1 := stageBase(t, dir, "b1", "b1.bin", []byte("gen1"))
		if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
			t.Fatal(err)
		}
		_ = m.Close()

		stageFile(t, dir, "decoy.dat", []byte("keep"))
		if err := os.Symlink("decoy.dat", filepath.Join(dir, ManifestFilename(2))); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir); !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("Open symlinked uncommitted manifest = %v, want ErrUnsafePath", err)
		}
	})

	t.Run("artifact swapped to symlink after publish fails Verify, OpenArtifact, and GC", func(t *testing.T) {
		dir := t.TempDir()
		m := mustOpen(t, dir)
		defer func() { _ = m.Close() }()

		b1 := stageBase(t, dir, "b1", "b1.bin", []byte("gen1 payload"))
		if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
			t.Fatal(err)
		}
		b2 := stageBase(t, dir, "b2", "b2.bin", []byte("gen2 payload"))
		if _, err := m.Publish(GenerationManifest{Gen: 2, Base: b2}); err != nil {
			t.Fatal(err)
		}

		// Swap b1.bin to an intra-directory symlink pointing to a copy with identical bytes!
		stageFile(t, dir, "b1-copy.bin", []byte("gen1 payload"))
		if err := os.Remove(filepath.Join(dir, "b1.bin")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("b1-copy.bin", filepath.Join(dir, "b1.bin")); err != nil {
			t.Fatal(err)
		}

		if err := m.Verify(1); !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("Verify swapped symlink = %v, want ErrUnsafePath", err)
		}
		pin, err := m.Pin(1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pin.OpenArtifact("b1.bin"); !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("OpenArtifact swapped symlink = %v, want ErrUnsafePath", err)
		}
		pin.Release()

		// GC must refuse to delete the symlink and must NOT delete b1-copy.bin.
		if _, err := m.CollectGarbage(1); !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("CollectGarbage on swapped symlink = %v, want ErrUnsafePath", err)
		}
		if _, err := os.Stat(filepath.Join(dir, "b1-copy.bin")); err != nil {
			t.Fatalf("symlink target b1-copy.bin must remain untouched: %v", err)
		}
	})
}

func TestUnixPermissions0600(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	m := mustOpen(t, dir)
	defer func() { _ = m.Close() }()

	b1 := stageBase(t, dir, "b1", "b1.bin", []byte("perm test"))
	if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{ManifestFilename(1), CurrentFilename, LockFilename} {
		info, err := os.Lstat(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("lstat %s: %v", name, err)
		}
		if perm := info.Mode().Perm(); perm&0o077 != 0 {
			t.Fatalf("%s permissions = %04o, want no group/other bits (0600)", name, perm)
		}
	}
}

func TestUnixFIFOArtifactRejectedWithoutHanging(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	fifoPath := filepath.Join(dir, "pipe.bin")
	if err := unix.Mkfifo(fifoPath, 0o600); err != nil {
		t.Skipf("mkfifo unsupported: %v", err)
	}

	m := mustOpen(t, dir)
	defer func() { _ = m.Close() }()

	_, err := m.Publish(GenerationManifest{
		Gen: 1,
		Base: ArtifactRef{
			ID:        "fifo",
			Path:      "pipe.bin",
			SHA256:    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
			SizeBytes: 0,
		},
	})
	if !errors.Is(err, ErrUnsafePath) {
		t.Fatalf("Publish FIFO = %v, want ErrUnsafePath", err)
	}
}
