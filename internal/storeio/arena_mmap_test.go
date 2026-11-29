//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package storeio

import "syscall"

// rawAllocateArena and rawReleaseArena are the arena map/unmap pair without
// accounting.
func rawAllocateArena(size int) ([]byte, error) {
	return syscall.Mmap(-1, 0, size, syscall.PROT_READ|syscall.PROT_WRITE,
		syscall.MAP_PRIVATE|syscall.MAP_ANON)
}

func rawReleaseArena(arena []byte) error { return syscall.Munmap(arena) }
