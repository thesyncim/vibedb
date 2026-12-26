//go:build darwin || linux

package compact

import (
	"math"
	"math/bits"

	"golang.org/x/sys/unix"
)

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
	if int64(st.Bavail) < 0 || int64(st.Bsize) <= 0 {
		return 0, false, nil
	}
	hi, lo := bits.Mul64(uint64(st.Bavail), uint64(st.Bsize))
	if hi != 0 {
		return math.MaxUint64, true, nil
	}
	return lo, true, nil
}
