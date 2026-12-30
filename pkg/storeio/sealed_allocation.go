package storeio

import (
	"errors"
	"fmt"
	"os"
)

var (
	// ErrStrictAllocationUnsupported reports that the host cannot prove a
	// complete, private physical allocation for a file prefix. Callers that use
	// the proof as a durability admission boundary must fail closed.
	ErrStrictAllocationUnsupported = errors.New(
		"vibedb: strict physical allocation proof is unsupported",
	)
	// ErrSealedCapacityMismatch reports that a caller's exact sealed-capacity
	// contract differs from the persisted file geometry.
	ErrSealedCapacityMismatch = errors.New(
		"vibedb: sealed capacity mismatch",
	)
	// strictAllocationDataSync is the durability fence between a successful
	// strict allocation proof and its authoritative post-sync EOF check. Tests
	// replace it to model filesystem geometry changing at that exact boundary.
	strictAllocationDataSync = dataSync
)

// StrictlyAllocateFile proves that the complete prefix [0,target) has private
// physical backing. It may repair holes and unshare copy-on-write extents, but
// it does not issue the durability fence: the caller must Sync after any bytes
// that make the proof authoritative have been written.
func StrictlyAllocateFile(file *os.File, target int64) error {
	if file == nil || target <= 0 {
		return fmt.Errorf("%w: invalid file or target", ErrStrictAllocationUnsupported)
	}
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: allocation target is not a regular file", ErrStrictAllocationUnsupported)
	}
	return strictlyAllocateFile(file, target)
}

// allocateSealedFile separates a fixed file-size limit from a guarantee that
// every future overwrite has private physical backing. Portable sidecars retain
// the same write, sync, checksum and recovery protocol, but disk exhaustion can
// still fail a write (for example when a filesystem must break a COW extent).
// Their distinct, persisted header bit prevents strict readers from treating
// this allocation as a physical-capacity certificate.
func allocateSealedFile(file *os.File, target int64, portable bool) error {
	if !portable {
		return StrictlyAllocateFile(file, target)
	}
	return preallocatePortableFile(file, target)
}

// growPortableFile never rewrites live bytes or shrinks an existing file. In
// particular, repairing allocation by reading and rewriting existing bytes is
// unsafe: a crash during that rewrite could tear previously durable records.
func growPortableFile(file *os.File, target int64) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.Size() >= target {
		return nil
	}
	return file.Truncate(target)
}

// reproveSealedAllocation renews the strict capacity proof on mutable reopen.
// The sync must complete before the final EOF check can certify the allocation.
func reproveSealedAllocation(file *os.File, total int64, name string) error {
	if err := allocateSealedFile(file, total, false); err != nil {
		return fmt.Errorf("%w: reprove %s: %w", ErrSealedCapacityMismatch, name, err)
	}
	if err := strictAllocationDataSync(file); err != nil {
		return fmt.Errorf("%w: sync %s allocation: %w", ErrSealedCapacityMismatch, name, err)
	}
	if err := requireExactRegularFileSize(file, total); err != nil {
		return fmt.Errorf("%w: %s after allocation sync: %w", ErrSealedCapacityMismatch, name, err)
	}
	return nil
}

func requireExactRegularFileSize(file *os.File, expected int64) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != expected {
		return fmt.Errorf(
			"file mode=%v size=%d want regular size=%d",
			info.Mode(), info.Size(), expected,
		)
	}
	return nil
}
