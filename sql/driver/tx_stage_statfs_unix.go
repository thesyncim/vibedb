//go:build unix

package driver

import "golang.org/x/sys/unix"

// diskAvailable returns the bytes an unprivileged writer may still allocate
// on the file system holding dir.
func diskAvailable(dir string) (uint64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return 0, err
	}
	return uint64(st.Bavail) * uint64(st.Bsize), nil
}
