//go:build !(darwin || dragonfly || freebsd || linux || netbsd || openbsd)

package storeio

import (
	"io"
	"os"
)

func mmapReadOnlyFile(f *os.File, size int) ([]byte, bool, error) {
	buf := make([]byte, size)
	if _, err := io.ReadFull(f, buf); err != nil {
		return nil, false, err
	}
	return buf, false, nil
}

func munmapReadOnly([]byte) error { return nil }
