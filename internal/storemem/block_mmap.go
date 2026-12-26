//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package storemem

import (
	"syscall"

	"github.com/thesyncim/vibedb/internal/memlife"
)

const outsideHeap = true

// allocate counts the mapping only after Mmap succeeds and release uncounts it
// only after Munmap succeeds, both by cap: a failed unmap leaves the mapping
// (and its charge) live, so MappedBytes stays exact on every error path.
func allocate(size int) ([]byte, error) {
	if size == 0 {
		return nil, nil
	}
	data, err := syscall.Mmap(-1, 0, size, syscall.PROT_READ|syscall.PROT_WRITE,
		syscall.MAP_PRIVATE|syscall.MAP_ANON)
	if err != nil {
		return nil, err
	}
	memlife.AddLive(memlife.TagStoreMem, uint64(cap(data)))
	return data, nil
}

func release(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	if err := syscall.Munmap(data); err != nil {
		return err
	}
	memlife.SubLive(memlife.TagStoreMem, uint64(cap(data)))
	return nil
}
