//go:build linux

package storeio

import "syscall"

// completionErr converts a negative completion result to syscall.Errno.
func completionErr(c Completion) error {
	if c.Result >= 0 {
		return nil
	}
	return syscall.Errno(-c.Result)
}
