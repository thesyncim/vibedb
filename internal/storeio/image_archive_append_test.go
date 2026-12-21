//go:build darwin || linux

package storeio

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestArchiveAppendRejectsAliases(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "archive")
	if err := os.WriteFile(path, []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	reject := func(name string, size int) {
		t.Helper()
		if fd, ok := openArchiveAppend(name, "", size); ok {
			unix.Close(int(fd))
			t.Fatal("unexpected append", name, size)
		}
	}
	reject(path, 7)
	reject(path+"\x00", 8)
	alias := filepath.Join(dir, "alias")
	if err := os.Symlink(path, alias); err == nil {
		reject(alias, 8)
	}
	if err := os.Link(path, filepath.Join(dir, "second")); err == nil {
		reject(path, 8)
	}
}
