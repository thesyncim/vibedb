//go:build !unix

package storeio

import "os"

// FileSize reads the live length of an open file.
func FileSize(file *os.File) (int64, error) {
	info, err := file.Stat()
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}
