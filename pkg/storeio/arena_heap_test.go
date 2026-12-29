//go:build !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd

package storeio

func rawAllocateArena(size int) ([]byte, error) { return make([]byte, size), nil }

func rawReleaseArena([]byte) error { return nil }
