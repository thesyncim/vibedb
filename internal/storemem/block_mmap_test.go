//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package storemem

import "syscall"

// rawAllocate and rawRelease are allocate and release without accounting.
func rawAllocate(size int) ([]byte, error) {
	return syscall.Mmap(-1, 0, size, syscall.PROT_READ|syscall.PROT_WRITE,
		syscall.MAP_PRIVATE|syscall.MAP_ANON)
}

func rawRelease(data []byte) error { return syscall.Munmap(data) }
