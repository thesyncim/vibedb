package dbimage

import (
	"os"

	"golang.org/x/sys/unix"
)

func clone(src *os.File, dst string) bool {
	return unix.Clonefile(src.Name(), dst, unix.CLONE_NOFOLLOW) == nil
}
