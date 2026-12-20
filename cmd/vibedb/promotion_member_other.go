//go:build !linux && !darwin

package main

import (
	"archive/tar"
	"io"
	"os"
)

func writeVoterMember(t *voterSeedWriter, path, name string, buf []byte) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return &os.PathError{Op: "seed", Path: path, Err: os.ErrInvalid}
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	actual, err := f.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(info, actual) {
		return &os.PathError{Op: "seed", Path: path, Err: os.ErrInvalid}
	}
	if err = t.WriteHeader(&tar.Header{Name: name, Mode: 0600, Size: actual.Size()}); err != nil {
		return err
	}
	n, err := io.CopyBuffer(t, struct{ io.Reader }{f}, buf)
	if err == nil && n != actual.Size() {
		return io.ErrUnexpectedEOF
	}
	return err
}

func privateVoterFile(os.FileInfo) bool { return false }
