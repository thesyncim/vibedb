//go:build unix

package spill

import (
	"io"
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

// Scratch owns an unmapped, unlinked file. Transfer ownership by value
// only after disconnecting the old owner from all readers.
type Scratch struct {
	handle  fileHandle
	open    bool
	written bool // Darwin only, fits in the padding after open
}

func OpenScratch(dir string) (Scratch, error) {
	var s Scratch
	if err := s.handle.create(dir); err != nil {
		return Scratch{}, err
	}
	s.open = true
	return s, nil
}

func (s *Scratch) Close() error {
	if !s.open {
		return nil
	}
	s.open = false
	// Darwin can write dirty pages on the final close even after unlink.
	// Only the last owner of this unmapped scratch file can discard them.
	// Truncation is optional. Always close the descriptor if it fails.
	if runtime.GOOS == "darwin" && s.written {
		_ = s.handle.Truncate(0)
	}
	return s.handle.Close()
}

func (s *Scratch) Truncate(n int64) error {
	if !s.open {
		return os.ErrClosed
	}
	err := s.handle.Truncate(n)
	if runtime.GOOS == "darwin" && err == nil && n == 0 {
		s.written = false
	}
	return err
}

func (s *Scratch) ReadAt(p []byte, off int64) (int, error) {
	if !s.open {
		return 0, os.ErrClosed
	}
	total := 0
	for total < len(p) {
		n, err := unix.Pread(s.handle.fd, p[total:], off+int64(total))
		if n > 0 {
			total += n
		}
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, io.EOF
		}
	}
	return total, nil
}

func (s *Scratch) WriteAt(p []byte, off int64) (int, error) {
	if !s.open {
		return 0, os.ErrClosed
	}
	total := 0
	for total < len(p) {
		n, err := s.handle.WriteAt(p[total:], off+int64(total))
		if runtime.GOOS == "darwin" && n > 0 {
			s.written = true
		}
		if n > 0 {
			total += n
		}
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, io.ErrShortWrite
		}
	}
	return total, nil
}
