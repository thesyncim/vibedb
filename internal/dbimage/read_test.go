package dbimage

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestBoundedMetadataRead(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "plan")
	if _, err := ReadFile(path, 4); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if _, err := ReadFile(dir, 4); !errors.Is(err, ErrInvalidFile) {
		t.Fatal(err)
	}
	for _, data := range [][]byte{nil, []byte("plan"), []byte("plans")} {
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		raw, err := ReadFile(path, 4)
		if len(data) == 4 {
			if err != nil || !bytes.Equal(raw, data) {
				t.Fatalf("read %q: %v", raw, err)
			}
		} else if !errors.Is(err, ErrInvalidFile) {
			t.Fatalf("length %d: %v", len(data), err)
		}
	}
}

func TestReplaceMetadataChunks(t *testing.T) {
	path := filepath.Join(t.TempDir(), "manifest")
	raw := make([]byte, 16385)
	if err := Replace(path, raw); err != nil {
		t.Fatal(err)
	}
	for _, off := range []int{0, 8191, 8192, len(raw) - 1} {
		if !sameFileBytes(path, raw) || sameFileBytes(path, raw[:len(raw)-1]) || sameFileBytes(path, append(raw, 1)) {
			t.Fatal("length or content mismatch")
		}
		raw[off]++
		if sameFileBytes(path, raw) {
			t.Fatalf("missed change at %d", off)
		}
		if err := Replace(path, raw); err != nil {
			t.Fatal(err)
		}
	}
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, raw) {
		t.Fatal("replacement", err)
	}
}
func BenchmarkMetadataComparison(b *testing.B) {
	path := filepath.Join(b.TempDir(), "manifest")
	raw := make([]byte, 256<<10)
	if err := os.WriteFile(path, raw, 0600); err != nil {
		b.Fatal(err)
	}
	b.Run("read", func(b *testing.B) {
		for b.Loop() {
			old, err := ReadFile(path, len(raw))
			if err != nil || !bytes.Equal(old, raw) {
				b.Fatal(err)
			}
		}
	})
	b.Run("compare", func(b *testing.B) {
		for b.Loop() {
			if !sameFileBytes(path, raw) {
				b.Fatal("mismatch")
			}
		}
	})
}

func BenchmarkImageDigest(b *testing.B) {
	path := filepath.Join(b.TempDir(), "catalog")
	data := bytes.Repeat([]byte("table"), 1024)
	if err := os.WriteFile(path, data, 0600); err != nil {
		b.Fatal(err)
	}
	buf := make([]byte, 64<<10)
	want := sha256.Sum256(data)
	b.ReportAllocs()
	for b.Loop() {
		if got, err := Digest(path, buf); err != nil || got != want {
			b.Fatal(err)
		}
	}
}

func TestMetadataScratchAndDigest(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "catalog")
	var scratch [4096]byte
	for _, size := range []int{0, 1, len(scratch), len(scratch) + 1, 17*len(scratch) + 3} {
		data := bytes.Repeat([]byte{byte(size)}, size)
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		if got, err := Digest(path, scratch[:]); err != nil || got != sha256.Sum256(data) {
			t.Fatalf("digest length %d: %v", size, err)
		}
		if size == 0 {
			continue
		}
		got, err := ReadInto(path, size, scratch[:0])
		if err != nil || !bytes.Equal(got, data) || (&got[0] == &scratch[0]) != (size <= len(scratch)) || cap(got) != size {
			t.Fatalf("read length %d: %v", size, err)
		}
		if _, err := ReadInto(path, size-1, scratch[:]); !errors.Is(err, ErrInvalidFile) {
			t.Fatal(err)
		}
	}
	if !IsRegular(path) || IsRegular(dir) {
		t.Fatal("regular file check")
	}
	if _, err := Digest(dir, scratch[:]); err == nil {
		t.Fatal("accepted directory")
	}
	if _, err := Digest(path+".missing", scratch[:]); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	link := path + ".link"
	if err := os.Symlink(path, link); err != nil {
		t.Skip(err)
	}
	if IsRegular(link) {
		t.Fatal("accepted symlink")
	}
	if _, err := Digest(link, scratch[:]); err == nil {
		t.Fatal("hashed symlink")
	}
}

func TestReplaceStreamFailure(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "archive")
	if err := Replace(path, []byte("original")); err != nil {
		t.Fatal(err)
	}
	failed := errors.New("source truncated")
	err := ReplaceStream(path, func(f *os.File) error {
		if _, err := f.Write([]byte("partial")); err != nil {
			return err
		}
		return failed
	})
	if !errors.Is(err, failed) {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Fatal("temporary replacement leaked", entries, err)
	}
	raw, err := os.ReadFile(path)
	if err != nil || string(raw) != "original" {
		t.Fatal("prior archive lost", err)
	}
}

func TestReplaceIdenticalSymlinkPublishesRegularFile(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target")
	link := filepath.Join(dir, "manifest")
	raw := []byte("identical")
	if err := os.WriteFile(target, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Skip(err)
	}
	if err := Replace(link, raw); err != nil {
		t.Fatal(err)
	}
	if !IsRegular(link) {
		t.Fatal("replacement retained symlink")
	}
	if err := os.WriteFile(target, []byte("changed"), 0600); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(link); err != nil || !bytes.Equal(got, raw) {
		t.Fatalf("replacement followed target: %q %v", got, err)
	}
}
