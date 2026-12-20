package dbimage

import (
	"bytes"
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
