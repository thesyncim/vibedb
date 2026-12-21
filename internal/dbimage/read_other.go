//go:build !linux && !darwin

package dbimage

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"os"
)

// ReadInto reuses dst for bounded metadata when it fits. The result
// aliases dst until the caller finishes decoding it.
func ReadInto(path string, max int, dst []byte) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > int64(max) {
		return nil, errors.Join(ErrInvalidFile, err)
	}
	raw := metadataBuffer(dst, int(info.Size()))
	_, err = io.ReadFull(file, raw)
	return raw, err
}

func sameFileBytes(path string, raw []byte) bool {
	previous, err := ReadFile(path, len(raw))
	return err == nil && bytes.Equal(previous, raw)
}

func Digest(path string, buf []byte) ([32]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return [32]byte{}, err
	}
	if !info.Mode().IsRegular() {
		return [32]byte{}, errors.New("expected a regular image file")
	}
	f, err := os.Open(path)
	if err != nil {
		return [32]byte{}, err
	}
	h := sha256.New()
	_, err = io.CopyBuffer(h, struct{ io.Reader }{f}, buf)
	return [32]byte(h.Sum(nil)), errors.Join(err, f.Close())
}

func IsRegular(path string) bool {
	info, err := os.Lstat(path)
	return err == nil && info.Mode().IsRegular()
}

// OpenRegular opens a bounded, seekable file for streaming recovery.
func OpenRegular(path string, max int) (*os.File, int, error) {
	if !IsRegular(path) {
		return nil, 0, ErrInvalidFile
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > int64(max) {
		f.Close()
		return nil, 0, errors.Join(err, ErrInvalidFile)
	}
	return f, int(info.Size()), nil
}

// Use atomic replacement where the platform lacks the checked append path.
func OpenAppend(path string, size int) (*os.File, error) { return nil, ErrInvalidFile }
