package storeio

import (
	"context"
	"errors"
	"os"
	"time"

	"github.com/thesyncim/vibekit/filelock"
)

var (
	// ErrWriterLocked reports that another mutable page-file owner already
	// holds the process/filesystem advisory writer lease.
	ErrWriterLocked = filelock.ErrWriterLocked
	// ErrWriterLockUnsupported rejects mutable open on a platform where this
	// package cannot enforce the single-writer invariant.
	ErrWriterLockUnsupported = filelock.ErrWriterLockUnsupported
)

// LockWriter acquires the process and operating-system exclusive writer lease
// for file.
func LockWriter(file *os.File) error {
	if err := filelock.LockWriter(file); err != nil {
		if errors.Is(err, filelock.ErrInvalidFile) {
			return ErrInvalidWrite
		}
		return err
	}
	return nil
}

// LockWriterUntil keeps the ordinary nonblocking admission attempt, but permits
// bounded waiting for an operating-system writer lock.
func LockWriterUntil(file *os.File, ctx context.Context, deadline time.Time) error {
	if err := filelock.LockWriterUntil(file, ctx, deadline); err != nil {
		if errors.Is(err, filelock.ErrInvalidFile) {
			return ErrInvalidWrite
		}
		return err
	}
	return nil
}

// UnlockWriter releases a lease acquired by LockWriter. Unknown owners are
// ignored so partially constructed stores can use one cleanup path.
func UnlockWriter(file *os.File) error {
	return filelock.UnlockWriter(file)
}
