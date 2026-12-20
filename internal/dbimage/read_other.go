//go:build !linux && !darwin

package dbimage

import (
	"bytes"
	"errors"
	"io"
	"os"
)

func ReadFile(path string, max int) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > int64(max) {
		return nil, errors.Join(ErrInvalidFile, err)
	}
	raw := make([]byte, info.Size())
	_, err = io.ReadFull(file, raw)
	return raw, err
}

func sameFileBytes(path string, raw []byte) bool {
	previous, err := ReadFile(path, len(raw))
	return err == nil && bytes.Equal(previous, raw)
}
