//go:build !linux && !darwin

package main

import (
	"archive/tar"
	"errors"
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

func extractVoterFile(path string, tr *tar.Reader, buf []byte) error {
	f, e := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return e
	}
	_, e = io.CopyBuffer(struct{ io.Writer }{f}, tr, buf)
	if e == nil {
		e = f.Sync()
	}
	return errors.Join(e, f.Close())
}

func writeDevExclusive(path string, data []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, werr := file.Write(data)
	serr := file.Sync()
	cerr := file.Close()
	return errors.Join(werr, serr, cerr)
}
