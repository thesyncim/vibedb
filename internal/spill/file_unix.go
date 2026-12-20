//go:build unix

package spill

import (
	"fmt"

	"github.com/thesyncim/vibejson/x/byteview"
	"golang.org/x/sys/unix"
)

// File owns a synchronous, close-on-exec descriptor from Create to Close.
// Scratch operations don't need the poller or an os.File per transaction.
type fileHandle struct{ fd int }

func (f *File) openScratch(name []byte) error {
	// Both calls consume the path synchronously.
	path := byteview.String(name)
	var fd int
	var err error
	for {
		fd, err = unix.Open(path, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC, 0600)
		if err != unix.EINTR {
			break
		}
	}
	if err != nil {
		return fmt.Errorf("spill: create scratch file: %w", err)
	}
	for {
		err = unix.Unlink(path)
		if err != unix.EINTR {
			break
		}
	}
	if err != nil {
		_ = unix.Close(fd)
		return fmt.Errorf("spill: unlink scratch file: %w", err)
	}
	f.handle.fd = fd
	f.file = &f.handle
	return nil
}

func (h *fileHandle) Fd() uintptr { return uintptr(h.fd) }

func (h *fileHandle) Close() error {
	fd := h.fd
	h.fd = -1
	return unix.Close(fd)
}

func (h *fileHandle) WriteAt(b []byte, off int64) (int, error) {
	// Keep each syscall within the platform transfer limit. File.writeAt
	// advances the offset and retries short writes.
	b = b[:min(len(b), 1<<30)]
	for {
		n, err := unix.Pwrite(h.fd, b, off)
		if err != unix.EINTR || n > 0 {
			return n, err
		}
	}
}

func (h *fileHandle) Truncate(n int64) error {
	for {
		if err := unix.Ftruncate(h.fd, n); err != unix.EINTR {
			return err
		}
	}
}
