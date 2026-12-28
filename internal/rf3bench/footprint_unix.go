//go:build unix

package rf3bench

import (
	"io/fs"
	"syscall"
)

func allocatedFileBytes(info fs.FileInfo, fallback uint64) uint64 {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st == nil || st.Blocks < 0 {
		return fallback
	}
	// POSIX stat reports st_blocks in 512-byte units, independently of the
	// filesystem's allocation unit or du display block size.
	return uint64(st.Blocks) * 512
}
