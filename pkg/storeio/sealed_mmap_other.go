//go:build !unix && !windows

package storeio

import (
	"io"
	"os"
)

type mmapPlatformHandle struct{}

func (mmapPlatformHandle) isOSMapped() bool { return false }

func mmapFileReadOnly(f *os.File, size int) ([]byte, mmapPlatformHandle, error) {
	buf := make([]byte, size)
	if _, err := io.ReadFull(f, buf); err != nil {
		return nil, mmapPlatformHandle{}, err
	}
	return buf[:size:size], mmapPlatformHandle{}, nil
}

func munmapRegion([]byte, mmapPlatformHandle) error { return nil }
func madviseRandomRegion([]byte) error              { return nil }
func madviseSequentialRegion([]byte) error          { return nil }
func prewarmRegion([]byte) error                    { return nil }
func mlockRegion([]byte) error                      { return nil }
func syncDirPlatform(string) error                  { return nil }
