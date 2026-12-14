//go:build dragonfly || freebsd || linux || netbsd || openbsd

package manifest

// fullSyncFD flushes fd to durable storage. On these platforms fsync(2)
// already flushes through the drive write cache.
func fullSyncFD(fd int) error {
	return plainFsyncRetry(fd)
}
