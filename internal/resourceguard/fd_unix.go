//go:build unix

package resourceguard

import (
	"os"
	"runtime"
	"syscall"
)

// fdUnlimitedFloor treats soft limits at or above 2^62 as RLIM_INFINITY
// (Linux reports ^0, Darwin and the BSDs 2^63-1).
const fdUnlimitedFloor = 1 << 62

// FDSoftLimit returns the current soft RLIMIT_NOFILE. ok is false when the
// limit cannot be read or is infinite.
func FDSoftLimit() (limit uint64, ok bool) {
	var rlimit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rlimit); err != nil {
		return 0, false
	}
	soft := uint64(rlimit.Cur)
	if soft >= fdUnlimitedFloor {
		return 0, false
	}
	return soft, true
}

// OpenFDCount returns the number of descriptors open in this process by
// listing /proc/self/fd (Linux) or /dev/fd (Darwin and the BSDs), excluding
// the descriptor used for the listing itself. It allocates and performs
// syscalls proportional to the open count: call it on metrics scrape, never
// on a request path. ok is false when the directory cannot be listed.
func OpenFDCount() (count uint64, ok bool) {
	dir := "/dev/fd"
	if runtime.GOOS == "linux" {
		dir = "/proc/self/fd"
	}
	file, err := os.Open(dir)
	if err != nil {
		return 0, false
	}
	names, err := file.Readdirnames(-1)
	_ = file.Close()
	if err != nil || len(names) == 0 {
		return 0, false
	}
	return uint64(len(names) - 1), true
}
