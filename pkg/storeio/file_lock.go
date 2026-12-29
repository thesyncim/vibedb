package storeio

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/thesyncim/vibekit/filelock"
)

var (
	// ErrWriterLocked reports that another mutable page-file owner already
	// holds the process/filesystem advisory writer lease.
	ErrWriterLocked = fmt.Errorf("vibedb: %w", filelock.ErrWriterLocked)
	// ErrWriterLockUnsupported rejects mutable open on a platform where this
	// package cannot enforce the single-writer invariant.
	ErrWriterLockUnsupported = fmt.Errorf("vibedb: %w", filelock.ErrWriterLockUnsupported)
)

func mapFileLockErr(err error) error {
	switch {
	case errors.Is(err, filelock.ErrInvalidFile):
		return ErrInvalidWrite
	case errors.Is(err, filelock.ErrWriterLocked):
		return fmt.Errorf("%w: %w", ErrWriterLocked, err)
	case errors.Is(err, filelock.ErrWriterLockUnsupported):
		return fmt.Errorf("%w: %w", ErrWriterLockUnsupported, err)
	default:
		return err
	}
}

// LockWriter acquires the process and operating-system exclusive writer lease
// for file.
func LockWriter(file *os.File) error {
	return mapFileLockErr(filelock.LockWriter(file))
}

// LockWriterUntil keeps the ordinary nonblocking admission attempt, but permits
// bounded waiting for an operating-system writer lock.
func LockWriterUntil(file *os.File, ctx context.Context, deadline time.Time) error {
	return mapFileLockErr(filelock.LockWriterUntil(file, ctx, deadline))
}

// UnlockWriter releases a lease acquired by LockWriter. Unknown owners are
// ignored so partially constructed stores can use one cleanup path.
func UnlockWriter(file *os.File) error {
	return filelock.UnlockWriter(file)
}
