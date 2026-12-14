//go:build unix && !(darwin || freebsd || netbsd || openbsd || dragonfly)

package lexstats

import (
	"errors"

	"golang.org/x/sys/unix"
)

func isSymlinkOpenErr(err error) bool {
	return errors.Is(err, unix.ELOOP) || errors.Is(err, unix.EMLINK)
}
