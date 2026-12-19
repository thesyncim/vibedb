//go:build darwin

package driver

import (
	"os"

	"golang.org/x/sys/unix"
)

// punchSpill deallocates [off, off+length) of file, keeping its size. The
// range reads back as zeros. fpunchhole_t is {flags u32, reserved u32,
// offset i64, length i64}, the leading fields of fstore_t.
func punchSpill(file *os.File, off, length uint64) error {
	arg := unix.Fstore_t{Offset: int64(off), Length: int64(length)}
	return unix.FcntlFstore(file.Fd(), unix.F_PUNCHHOLE, &arg)
}
