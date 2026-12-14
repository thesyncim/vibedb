//go:build unix

package lexstats

import (
	"errors"
	"fmt"
	"os"

	"github.com/thesyncim/vibedb/internal/storeio"
	"golang.org/x/sys/unix"
)

// openMmapNoFollow opens path read-only with O_NOFOLLOW|O_NOCTTY|O_NONBLOCK so
// symbolic links and special device nodes are rejected atomically, verifies the
// descriptor refers to a regular file, memory-maps it read-only, and wraps the
// mapping in a storeio.MmapRegion with an explicit munmap callback invoked only
// after MmapRegion.Close drains every active reader pin.
func openMmapNoFollow(path string) (*storeio.MmapRegion, func() error, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK|unix.O_NOCTTY, 0)
	if err != nil {
		if errors.Is(err, unix.ELOOP) || errors.Is(err, unix.EMLINK) {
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
		return nil, nil, mapStoreIOErr(err)
	}
	mapped, err := unix.Mmap(fd, 0, n, unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return nil, nil, fmt.Errorf("lexstats: mmap %q: %w", path, err)
	}
	clamped := mapped[:n:n]
	region, err := storeio.NewReadOnlyRegionFromBytes(clamped)
	if err != nil {
		_ = unix.Munmap(mapped)
		return nil, nil, mapStoreIOErr(err)
	}
	unmap := func() error {
		return unix.Munmap(mapped)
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

func syncDir(dir string) error {
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK|unix.O_NOCTTY, 0)
	if err != nil {
		return &os.PathError{Op: "open", Path: dir, Err: err}
	}
	syncErr := unix.Fsync(fd)
	closeErr := unix.Close(fd)
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
