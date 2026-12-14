//go:build darwin || linux

package compact

import "golang.org/x/sys/unix"

// freeBytes reports the bytes available to an unprivileged writer on the
// filesystem containing dir.
func freeBytes(dir string) (free uint64, known bool, err error) {
	var st unix.Statfs_t
	for {
		err = unix.Statfs(dir, &st)
		if err != unix.EINTR {
			break
		}
	}
	if err != nil {
		return 0, false, err
	}
	return uint64(st.Bavail) * uint64(st.Bsize), true, nil
}
