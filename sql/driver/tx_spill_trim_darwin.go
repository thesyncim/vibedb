package driver

import "golang.org/x/sys/unix"

// trimSpillRegion releases region's resident pages without invalidating it:
// the next read faults the bytes back in from the page cache. Darwin ignores
// MADV_DONTNEED for shared file mappings; MS_INVALIDATE drops them and keeps
// every pwrite-dirtied page (measured on APFS).
func trimSpillRegion(region []byte) {
	if len(region) != 0 {
		_ = unix.Msync(region, unix.MS_INVALIDATE)
	}
}
