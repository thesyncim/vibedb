//go:build darwin

package manifest

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

// This test replaces the package-level fcntl hook, so it must not run in
// parallel with tests that publish.
func TestFullSyncFDUsesFullFsyncWithRetryAndFallback(t *testing.T) {
	dir := t.TempDir()
	f, err := os.Create(filepath.Join(dir, "data.bin"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if _, err := f.WriteString("payload"); err != nil {
		t.Fatal(err)
	}
	d, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d.Close() }()

	real := fullFsyncFcntl
	defer func() { fullFsyncFcntl = real }()

	// The real primitive works on a regular file and on a directory.
	var realCalls int
	fullFsyncFcntl = func(fd int) error {
		realCalls++
		return real(fd)
	}
	if err := fullSyncFile(f); err != nil {
		t.Fatalf("fullSyncFile(file): %v", err)
	}
	if err := fullSyncFile(d); err != nil {
		t.Fatalf("fullSyncFile(dir): %v", err)
	}
	if err := syncDirFile(d, "label", nil); err != nil {
		t.Fatalf("syncDirFile: %v", err)
	}
	if err := fsyncRetry(int(f.Fd())); err != nil {
		t.Fatalf("fsyncRetry: %v", err)
	}
	if realCalls != 4 {
		t.Fatalf("F_FULLFSYNC issued %d times, want 4", realCalls)
	}

	// EINTR is retried until the flush succeeds.
	calls := 0
	fullFsyncFcntl = func(int) error {
		calls++
		if calls < 3 {
			return unix.EINTR
		}
		return nil
	}
	if err := fullSyncFD(int(f.Fd())); err != nil || calls != 3 {
		t.Fatalf("EINTR retry: err=%v calls=%d", err, calls)
	}

	// A filesystem without F_FULLFSYNC falls back to fsync(2).
	for _, unsupported := range []error{unix.ENOTSUP, unix.EINVAL} {
		calls = 0
		fullFsyncFcntl = func(int) error {
			calls++
			return unsupported
		}
		if err := fullSyncFD(int(f.Fd())); err != nil || calls != 1 {
			t.Fatalf("fallback on %v: err=%v calls=%d", unsupported, err, calls)
		}
		// The fallback is a real fsync: it must fail on a bad descriptor.
		if err := fullSyncFD(-1); !errors.Is(err, unix.EBADF) {
			t.Fatalf("fallback fsync on bad descriptor after %v = %v, want EBADF", unsupported, err)
		}
	}

	// Any other failure is a durability failure and is never masked.
	fullFsyncFcntl = func(int) error { return unix.EIO }
	if err := fullSyncFD(int(f.Fd())); !errors.Is(err, unix.EIO) {
		t.Fatalf("EIO = %v, want EIO", err)
	}
	if err := fullSyncFile(f); !errors.Is(err, unix.EIO) {
		t.Fatalf("fullSyncFile EIO = %v, want EIO", err)
	}
	fullFsyncFcntl = real
	if err := fullSyncFD(-1); !errors.Is(err, unix.EBADF) {
		t.Fatalf("F_FULLFSYNC on bad descriptor = %v, want EBADF", err)
	}
}
