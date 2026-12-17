package dbimage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const LockName = ".supervisor.lock"

var ErrInvalidFile = errors.New("invalid image metadata")

func LockRoot(path string) (func(), error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || path == "/" {
		return nil, ErrInvalidFile
	}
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
	file, err := root.OpenFile(LockName, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := storeio.LockWriter(file); err != nil {
		return nil, errors.Join(fmt.Errorf("%w: another supervisor owns this directory", ErrInvalidFile), err, file.Close())
	}
	return func() { _ = storeio.UnlockWriter(file); _ = file.Close() }, nil
}

// A standby must observe release of the kernel lock. A lost heartbeat
// or network timeout never grants permission to replace a writer.
func Supervise(ctx context.Context, root string, wait bool, run func() error) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		unlock, err := LockRoot(root)
		if err == nil {
			defer unlock()
			return run()
		}
		if !wait || !errors.Is(err, storeio.ErrWriterLocked) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
}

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

func SyncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func Replace(path string, raw []byte) error {
	if previous, err := ReadFile(path, 4<<20); err == nil && bytes.Equal(previous, raw) {
		return nil
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".table-provision-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, writeErr := file.Write(raw)
	err = errors.Join(writeErr, file.Sync(), file.Close())
	if err != nil {
		return err
	}
	if err := os.Rename(file.Name(), path); err != nil {
		return err
	}
	return SyncDir(filepath.Dir(path))
}
