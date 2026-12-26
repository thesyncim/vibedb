//go:build darwin

// Package pageio provides OS-level file preallocation and durability sync
// primitives with zero internal repository dependencies.
package pageio

import (
	"errors"
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

// PreallocateFile reserves physical storage for at least minBytes on f without
// extending the file's logical size reported by fstat. It prefers a contiguous
// extent allocation (F_ALLOCATECONTIG) and falls back to F_ALLOCATEALL when
// contiguous space is unavailable. Unsupported filesystems return nil.
func PreallocateFile(f *os.File, minBytes int64) error {
	if f == nil || minBytes <= 0 {
		return nil
	}
	info, err := f.Stat()
	if err != nil {
		return err
	}
	return PreallocateFileFromSize(f, info.Size(), minBytes)
}

// PreallocateFileFromSize reserves physical storage up to minBytes when the
// caller already knows the file's logical size, avoiding a redundant fstat(2).
// Unsupported filesystems return nil.
func PreallocateFileFromSize(f *os.File, currentSize, minBytes int64) error {
	if f == nil || minBytes <= 0 || currentSize >= minBytes {
		return nil
	}
	fd := f.Fd()
	delta := minBytes - currentSize
	store := unix.Fstore_t{
		Flags:   unix.F_ALLOCATECONTIG,
		Posmode: unix.F_PEOFPOSMODE,
		Offset:  0,
		Length:  delta,
	}
	err := fcntlFstoreRetryEINTR(fd, &store)
	if err != nil {
		store.Flags = unix.F_ALLOCATEALL
		err = fcntlFstoreRetryEINTR(fd, &store)
	}
	runtime.KeepAlive(f)
	if err == nil {
		return nil
	}
	if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOTTY) {
		return nil
	}
	return err
}

func fcntlFstoreRetryEINTR(fd uintptr, store *unix.Fstore_t) error {
	for retries := 0; ; retries++ {
		err := unix.FcntlFstore(fd, unix.F_PREALLOCATE, store)
		if err == nil {
			return nil
		}
		if !errors.Is(err, unix.EINTR) || retries == darwinSyncMaxEINTRRetries {
			return err
		}
	}
}
