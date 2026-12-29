package dbimage

import (
	"os"

	"golang.org/x/sys/unix"
)

func clone(src *os.File, dst string) bool {
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return false
	}
	err = unix.IoctlFileClone(int(out.Fd()), int(src.Fd()))
	return out.Close() == nil && err == nil
}
