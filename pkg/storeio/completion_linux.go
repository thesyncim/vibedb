//go:build linux

package storeio

import (
	"errors"
	"syscall"
)

// completionErr converts a negative completion result to syscall.Errno.
func completionErr(c Completion) error {
	if c.Result >= 0 {
		return nil
	}
	return syscall.Errno(-c.Result)
}

func ringSetupUnavailable(err error) bool {
	return errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) ||
		errors.Is(err, syscall.ENOMEM) || errors.Is(err, syscall.ENOSYS) ||
		errors.Is(err, syscall.EOPNOTSUPP)
}
