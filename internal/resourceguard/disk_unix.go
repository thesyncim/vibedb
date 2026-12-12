//go:build unix

package resourceguard

import (
	"math"
	"math/bits"

	"golang.org/x/sys/unix"
)

func statDiskSpace(path string) (DiskStat, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return DiskStat{}, err
	}
	if st.Bsize <= 0 {
		return DiskStat{}, nil
	}
	blockSize := uint64(st.Bsize)
	return DiskStat{
		TotalBytes:     mulSatUint64(uint64(st.Blocks), blockSize),
		AvailableBytes: mulSatUint64(uint64(st.Bavail), blockSize),
		FreeBytes:      mulSatUint64(uint64(st.Bfree), blockSize),
	}, nil
}

func freeDiskBytes(path string) (uint64, error) {
	stat, err := statDiskSpace(path)
	if err != nil {
		return 0, err
	}
	return stat.AvailableBytes, nil
}

func mulSatUint64(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	if hi != 0 {
		return math.MaxUint64
	}
	return lo
}
