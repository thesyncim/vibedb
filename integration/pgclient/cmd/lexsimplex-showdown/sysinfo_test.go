package main

import (
	"os"
	"path/filepath"
	"testing"
)

// TestCollectVibeDBDiskIncludesSiblings pins the on-disk layout accounting:
// a database named x.vdb owns x.vdb.* siblings but not other files that
// share the directory.
func TestCollectVibeDBDiskIncludesSiblings(t *testing.T) {
	dir := t.TempDir()
	write := func(rel string, n int) {
		p := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, make([]byte, n), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("x.vdb", 10)
	write("x.vdb.sequences", 20)
	write("x.vdb.tables/t1/data", 30)
	write("x.vdb.tables/t2/data", 40)
	write("y.vdb", 1000)
	write("x.vdbz", 1000)

	apparent, allocated, files, err := collectVibeDBDisk(filepath.Join(dir, "x.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	if apparent != 100 || files != 4 {
		t.Fatalf("apparent=%d files=%d, want 100 and 4", apparent, files)
	}
	if allocated <= 0 {
		t.Fatalf("allocated=%d", allocated)
	}

	apparent, _, files, err = collectVibeDBDisk(dir)
	if err != nil {
		t.Fatal(err)
	}
	if apparent != 2100 || files != 6 {
		t.Fatalf("directory walk apparent=%d files=%d, want 2100 and 6", apparent, files)
	}
}
