//go:build !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd

package storemem

func rawAllocate(size int) ([]byte, error) { return make([]byte, size), nil }

func rawRelease([]byte) error { return nil }
