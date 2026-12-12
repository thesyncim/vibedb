//go:build !unix

package resourceguard

func statDiskSpace(string) (DiskStat, error) {
	return DiskStat{}, ErrDiskProbeUnsupported
}

func freeDiskBytes(string) (uint64, error) {
	return 0, ErrDiskProbeUnsupported
}
