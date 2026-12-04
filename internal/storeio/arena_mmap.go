//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package storeio

import (
	"syscall"

	"golang.org/x/sys/unix"
)

// allocateArena charges the mapping only after Mmap succeeds and releaseArena
// uncharges it only after Munmap succeeds, both by cap: a failed unmap leaves
// the mapping (and its charge) live, so ArenaMappedBytes stays exact on every
// error path, including callers that discard the release error.
func allocateArena(size int) ([]byte, error) {
	arena, err := syscall.Mmap(-1, 0, size, syscall.PROT_READ|syscall.PROT_WRITE,
		syscall.MAP_PRIVATE|syscall.MAP_ANON)
	if err != nil {
		return nil, err
	}
	arenaMappedBytes.Add(int64(cap(arena)))
	return arena, nil
}

func releaseArena(arena []byte) error {
	if err := syscall.Munmap(arena); err != nil {
		return err
	}
	arenaMappedBytes.Add(-int64(cap(arena)))
	return nil
}

// reclaimArena advises the OS kernel to discard physical backing pages for an
// evicted clean slice of an anonymous mmap arena, returning RSS immediately.
func reclaimArena(region []byte) {
	if len(region) == 0 {
		return
	}
	_ = unix.Madvise(region, unix.MADV_DONTNEED)
}
