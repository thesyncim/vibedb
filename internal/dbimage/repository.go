package dbimage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const LockName = ".supervisor.lock"

var ErrInvalidFile = errors.New("invalid image metadata")

func LockRoot(path string) (func(), error) {
	return lockRoot(nil, path)
}

func lockRoot(wait context.Context, path string) (func(), error) {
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
	if wait != nil {
		if err := waitSupervisor(wait, file); err != nil {
			return nil, errors.Join(err, file.Close())
		}
		// The workspace or lock file could have been replaced while waiting.
		held, e := file.Stat()
		named, lookupErr := os.Lstat(filepath.Join(path, LockName))
		if e != nil || lookupErr != nil || !os.SameFile(held, named) {
			return nil, errors.Join(ErrInvalidFile, e, lookupErr, file.Close())
		}
		if err := wait.Err(); err != nil {
			return nil, errors.Join(err, file.Close())
		}
	}
	if err := storeio.LockWriter(file); err != nil {
		return nil, errors.Join(fmt.Errorf("%w: another supervisor owns this directory", ErrInvalidFile), err, file.Close())
	}
	return func() { _ = storeio.UnlockWriter(file); _ = file.Close() }, nil
}

// A standby must observe release of the kernel lock. A lost heartbeat
// or network timeout never grants permission to replace a writer.
func Supervise(ctx context.Context, root string, wait bool, run func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var waiter context.Context
	if wait {
		waiter = ctx
	}
	unlock, err := lockRoot(waiter, root)
	if err != nil {
		return err
	}
	defer unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	return run()
}

func SyncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func Replace(path string, raw []byte) error {
	if len(raw) > 0 && len(raw) <= 4<<20 && sameFileBytes(path, raw) {
		return nil
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".table-provision-*")
	if err != nil {
		return err
	}
	defer func() {
		if file != nil {
			_ = os.Remove(file.Name())
		}
	}()
	_, writeErr := file.Write(raw)
	err = errors.Join(writeErr, file.Sync(), file.Close())
	if err != nil {
		return err
	}
	if err := os.Rename(file.Name(), path); err != nil {
		return err
	}
	file = nil
	return SyncDir(filepath.Dir(path))
}
