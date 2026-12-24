package storeio

import (
	"os"
	"testing"
)

func TestPreallocateFilePreservesLogicalSize(t *testing.T) {
	if err := PreallocateFile(nil, 1<<20); err != nil {
		t.Fatalf("nil file: %v", err)
	}
	f, err := os.CreateTemp(t.TempDir(), "prealloc-*")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	if err := PreallocateFile(f, 0); err != nil {
		t.Fatalf("zero size: %v", err)
	}
	if err := PreallocateFile(f, -1); err != nil {
		t.Fatalf("negative size: %v", err)
	}
	const wantAlloc = 256 << 10
	if err := PreallocateFile(f, wantAlloc); err != nil {
		t.Fatalf("PreallocateFile: %v", err)
	}
	info, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != 0 {
		t.Fatalf("PreallocateFile extended logical size to %d, want 0", info.Size())
	}
	// Already at/above target must be a clean no-op.
	if err := f.Truncate(wantAlloc); err != nil {
		t.Fatal(err)
	}
	if err := PreallocateFile(f, wantAlloc); err != nil {
		t.Fatalf("already sized: %v", err)
	}
}
