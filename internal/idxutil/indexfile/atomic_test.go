package indexfile

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestSaveAtomic(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "index")
	if err := os.WriteFile(path, []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	format := Format{Name: "test", TempPattern: ".idx-*.tmp", BufferSize: 64}
	failed := errors.New("incomplete body")
	err := format.Save(path, func(w io.Writer) (int64, error) {
		n, err := w.Write(make([]byte, 128))
		if err != nil {
			return int64(n), err
		}
		return int64(n), failed
	})
	if !errors.Is(err, failed) {
		t.Fatalf("write error = %v", err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 {
		t.Fatalf("cleanup left %v, error %v", entries, err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "old" {
		t.Fatalf("failed save changed file to %q, error %v", got, err)
	}
	if err := format.Save(path, bytes.NewReader([]byte("new")).WriteTo); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "new" {
		t.Fatalf("replacement = %q, error %v", got, err)
	}
}
