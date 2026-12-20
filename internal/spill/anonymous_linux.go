package spill

import (
	"strings"
	"unsafe"

	"golang.org/x/sys/unix"
)

// Try an unnamed inode first. O_EXCL prevents linking it into a directory.
// Filesystems without O_TMPFILE support use the exclusive create/unlink path.
func (f *File) openAnonymous(dir string) bool {
	// openat consumes the NUL-terminated pathname synchronously. Keep common
	// paths on the stack, using the ordinary fallback for long paths.
	var path [512]byte
	if len(dir) >= len(path) || strings.IndexByte(dir, 0) >= 0 {
		return false
	}
	copy(path[:], dir)
	cwd := unix.AT_FDCWD
	const flags = unix.O_TMPFILE | unix.O_RDWR | unix.O_EXCL | unix.O_CLOEXEC | unix.O_LARGEFILE
	for {
		fd, _, errno := unix.Syscall6(unix.SYS_OPENAT, uintptr(cwd), uintptr(unsafe.Pointer(&path[0])), flags, 0600, 0, 0)
		if errno == unix.EINTR {
			continue
		}
		if errno != 0 {
			return false
		}
		f.handle.fd = int(fd)
		f.file = &f.handle
		return true
	}
}
