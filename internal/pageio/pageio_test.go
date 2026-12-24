package pageio

import (
	"os"
	"path/filepath"
	"testing"
)

func TestPreallocateAndSyncPrimitives(t *testing.T) {
	if err := PreallocateFile(nil, 4096); err != nil {
		t.Fatalf("PreallocateFile(nil): %v", err)
	}

	path := filepath.Join(t.TempDir(), "pageio.bin")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	if err := PreallocateFile(f, 0); err != nil {
		t.Fatalf("PreallocateFile(0): %v", err)
	}
	if err := PreallocateFile(f, 16<<10); err != nil {
		t.Fatalf("PreallocateFile(16 KiB): %v", err)
	}
	info, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != 0 {
		t.Fatalf("PreallocateFile changed logical size: got %d, want 0", info.Size())
	}

	if err := PreallocateExact(f, 8<<10); err != nil {
		t.Fatalf("PreallocateExact(8 KiB): %v", err)
	}
	info, err = f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != 8<<10 {
		t.Fatalf("PreallocateExact logical size = %d, want %d", info.Size(), 8<<10)
	}

	if _, err := f.WriteAt([]byte("pageio-check"), 0); err != nil {
		t.Fatal(err)
	}
	if err := FilesystemSync(f); err != nil {
		t.Fatalf("FilesystemSync: %v", err)
	}
	if err := DataBarrier(f); err != nil {
		t.Fatalf("DataBarrier: %v", err)
	}
	if err := DataSync(f); err != nil {
		t.Fatalf("DataSync: %v", err)
	}
}
