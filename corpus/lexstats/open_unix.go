//go:build unix

package lexstats

import (
	"errors"
	"fmt"
	"os"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
	"golang.org/x/sys/unix"
)

func openUnixRetry(path string, flags int, mode uint32) (int, error) {
	for {
		fd, err := unix.Open(path, flags, mode)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return fd, err
	}
}

func fsyncUnixRetry(fd int) error {
	for {
		err := unix.Fsync(fd)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return err
	}
}

// openMmapNoFollow opens path read-only with O_NOFOLLOW|O_NOCTTY|O_NONBLOCK so
// symbolic links at the leaf and special device nodes are rejected atomically,
// verifies the descriptor refers to a regular file, memory-maps it read-only,
// and wraps the mapping in a storeio.MmapRegion with an explicit munmap
// callback invoked only after MmapRegion.Close drains every active reader pin.
func openMmapNoFollow(path string) (*storeio.MmapRegion, func() error, error) {
	fd, err := openUnixRetry(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK|unix.O_NOCTTY, 0)
	if err != nil {
		if isSymlinkOpenErr(err) {
			return nil, nil, fmt.Errorf("%w: %q: %w", ErrSymlink, path, err)
		}
		return nil, nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	defer func() { _ = unix.Close(fd) }()

	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, nil, &os.PathError{Op: "stat", Path: path, Err: err}
	}
	if (st.Mode & unix.S_IFMT) != unix.S_IFREG {
		return nil, nil, fmt.Errorf("%w: %q is not a regular file", ErrCorruptStats, path)
	}
	if st.Size <= 0 {
		return nil, nil, fmt.Errorf("%w: invalid file size %d", ErrCorruptStats, st.Size)
	}
	n, err := storeio.CheckMmapSize(uint64(st.Size))
	if err != nil {
		return nil, nil, storeErrors.MapStoreIOErr(err)
	}
	mapped, err := unix.Mmap(fd, 0, n, unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return nil, nil, fmt.Errorf("lexstats: mmap %q: %w", path, err)
	}
	trackID := memlife.RecordAlloc(memlife.TagStoreIOArena, uint64(cap(mapped)))
	clamped := mapped[:n:n]
	region, err := storeio.NewReadOnlyRegionFromBytes(clamped)
	if err != nil {
		if unix.Munmap(mapped) == nil {
			memlife.RecordFree(memlife.TagStoreIOArena, trackID, uint64(cap(mapped)))
		}
		return nil, nil, storeErrors.MapStoreIOErr(err)
	}
	var unmapped atomic.Bool
	unmap := func() error {
		if !unmapped.CompareAndSwap(false, true) {
			return nil
		}
		if err := unix.Munmap(mapped); err != nil {
			unmapped.Store(false)
			return err
		}
		memlife.RecordFree(memlife.TagStoreIOArena, trackID, uint64(cap(mapped)))
		return nil
	}
	return region, unmap, nil
}

func madviseSequential(data []byte) {
	if len(data) > 0 {
		_ = unix.Madvise(data, unix.MADV_SEQUENTIAL)
	}
}

func madviseRandom(data []byte) {
	if len(data) > 0 {
		_ = unix.Madvise(data, unix.MADV_RANDOM)
	}
}

// Tests replace syncDirFunc to exercise ErrDurabilityUnknown.
var syncDirFunc = syncDir

// syncDir fsyncs the parent directory dir so newly linked sidecars and orphan
// sweeps are durable across power loss. Intentionally omits O_NOFOLLOW so
// symlinked parent directories (such as /tmp -> /private/tmp on macOS or
// symlinked data volume mounts) succeed cleanly while O_NOFOLLOW remains
// enforced on regular sidecar files.
func syncDir(dir string) error {
	fd, err := openUnixRetry(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NONBLOCK|unix.O_NOCTTY, 0)
	if err != nil {
		return &os.PathError{Op: "open", Path: dir, Err: err}
	}
	syncErr := fsyncUnixRetry(fd)
	closeErr := unix.Close(fd)
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
