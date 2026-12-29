//go:build !norepl

package main

import "golang.org/x/sys/unix"

func syncVoterMember(fd int) error { return unix.Fsync(fd) }
