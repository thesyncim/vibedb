//go:build amd64 || arm64

package storeio

import "golang.org/x/sys/unix"

const markerFstatat = unix.SYS_NEWFSTATAT
