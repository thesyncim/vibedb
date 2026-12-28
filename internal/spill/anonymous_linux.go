package spill

import "golang.org/x/sys/unix"

// Try an unnamed inode first. O_EXCL prevents linking it into a directory.
// Filesystems without O_TMPFILE support use the exclusive create/unlink path.
func (f *fileHandle) openAnonymous(dir string) bool {
	if len(dir) >= 512 {
		return false
	}
	const flags = unix.O_TMPFILE | unix.O_RDWR | unix.O_EXCL | unix.O_CLOEXEC | unix.O_LARGEFILE
	for {
		fd, err := unix.Openat(unix.AT_FDCWD, dir, flags, 0600)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return false
		}
		f.fd = fd
		return true
	}
}
