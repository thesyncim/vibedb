//go:build (linux || darwin) && !ios && !android

package query

import (
	"io"
	"math/rand/v2"
	"runtime"
	"strings"
	"sync/atomic"
	"unsafe"

	"golang.org/x/sys/unix"
)

// Descriptor slots only store an integer and a reservation flag.
// Additional concurrent opens use ordinary os.File handles. A slot stays
// reserved while the descriptor is in the idle cache.
type portalDescriptor struct {
	busy atomic.Bool
	fd   int
}

// Allow a pair of open runs per warm reader without keeping extra files idle.
var portalDescriptors [128]portalDescriptor

// Supply a stack-backed NUL-terminated path to openat and unlinkat. Both
// string-taking wrappers otherwise allocate a separate path per call.
// O_EXCL and O_NOFOLLOW ensure we never open an existing directory entry.
func anonymousPortalFile(dir string) (portalDisk, error) {
	const prefix = "/vibedb-portal-"
	const hex = "0123456789abcdef"
	var buf [1024]byte
	if len(dir) > len(buf)-len(prefix)-17 || strings.IndexByte(dir, 0) >= 0 {
		return nil, nil
	}
	for i := range portalDescriptors {
		d := &portalDescriptors[i]
		if d.busy.Load() || !d.busy.CompareAndSwap(false, true) {
			continue
		}
		n := copy(buf[:], dir)
		n += copy(buf[n:], prefix)
		cwd := int(unix.AT_FDCWD)
		for tries := 0; tries < 8; tries++ {
			v := rand.Uint64()
			for k := range 16 {
				buf[n+k] = hex[v&15]
				v >>= 4
			}
			fd, _, errno := unix.Syscall6(unix.SYS_OPENAT, uintptr(cwd), uintptr(unsafe.Pointer(&buf[0])), unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0600, 0, 0)
			runtime.KeepAlive(&buf)
			if errno == unix.EEXIST || errno == unix.EINTR {
				continue
			}
			if errno != 0 {
				break
			}
			for {
				_, _, errno = unix.Syscall(unix.SYS_UNLINKAT, uintptr(cwd), uintptr(unsafe.Pointer(&buf[0])), 0)
				if errno != unix.EINTR {
					break
				}
			}
			runtime.KeepAlive(&buf)
			if errno != 0 {
				_ = unix.Close(int(fd))
				d.busy.Store(false)
				// A failed unlink must not turn a private spill into a named one.
				if err := unix.Unlink(string(buf[:n+16])); err != nil && err != unix.ENOENT {
					return nil, err
				}
				return nil, errno
			}
			d.fd = int(fd)
			return d, nil
		}
		d.busy.Store(false)
		break
	}
	return nil, nil
}

func (d *portalDescriptor) Close() error {
	err := unix.Close(d.fd)
	d.busy.Store(false)
	return err
}
func (d *portalDescriptor) Seek(off int64, whence int) (int64, error) {
	return unix.Seek(d.fd, off, whence)
}
func (d *portalDescriptor) Truncate(n int64) error { return unix.Ftruncate(d.fd, n) }
func (d *portalDescriptor) Write(p []byte) (int, error) {
	total := 0
	for total < len(p) {
		n, err := unix.Write(d.fd, p[total:])
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, io.ErrShortWrite
		}
		total += n
	}
	return total, nil
}
func (d *portalDescriptor) ReadAt(p []byte, off int64) (int, error) {
	total := 0
	for total < len(p) {
		n, err := unix.Pread(d.fd, p[total:], off+int64(total))
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, io.EOF
		}
		total += n
	}
	return total, nil
}
