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
