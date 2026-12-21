//go:build !linux && !darwin

package dbimage

import (
	"errors"
	"os"
	"path/filepath"
)

func openSupervisor(path string) (*os.File, error) {
	if err := os.MkdirAll(path, 0o700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.Join(ErrInvalidFile, err)
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	if info, err := root.Lstat(LockName); err == nil && !info.Mode().IsRegular() || err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, errors.Join(ErrInvalidFile, err)
	}
	return root.OpenFile(LockName, os.O_CREATE|os.O_RDWR, 0o600)
}

func verifySupervisor(path string, file *os.File) error {
	held, e := file.Stat()
	named, lookupErr := os.Lstat(filepath.Join(path, LockName))
	if e != nil || lookupErr != nil || !os.SameFile(held, named) {
		return errors.Join(ErrInvalidFile, e, lookupErr)
	}
	return nil
}
