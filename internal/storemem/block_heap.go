//go:build !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd

package storemem

import "errors"

const outsideHeap = false

func allocate(size int) ([]byte, error) {
	if size < 0 {
		return nil, errors.New("storemem: negative block size")
	}
	if size == 0 {
		return nil, nil
	}
	return make([]byte, size), nil
}

func release([]byte) error { return nil }
