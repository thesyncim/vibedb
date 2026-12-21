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
	file, err := openSupervisor(path)
	if err != nil {
		return nil, err
	}
	if wait != nil {
		if err := waitSupervisor(wait, file); err != nil {
			return nil, errors.Join(err, file.Close())
		}
		if err := wait.Err(); err != nil {
			return nil, errors.Join(err, file.Close())
		}
	}
	if err := storeio.LockWriter(file); err != nil {
		return nil, errors.Join(fmt.Errorf("%w: another supervisor owns this directory", ErrInvalidFile), err, file.Close())
	}
	release := func() { _ = storeio.UnlockWriter(file); _ = file.Close() }
	// The named workspace or lock can change while waiting. Verify after
	// acquiring the lock for both immediate and standby admission.
	if err := verifySupervisor(path, file); err != nil {
		release()
		return nil, err
	}
	return release, nil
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
	return ReplaceStream(path, func(f *os.File) error { _, err := f.Write(raw); return err })
}

// ReplaceStream publishes a complete file after the writer and file sync
// succeed. Failed writes leave the previous version reachable.
func ReplaceStream(path string, write func(*os.File) error) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".table-provision-*")
	if err != nil {
		return err
	}
	defer func() {
		if file != nil {
			_ = os.Remove(file.Name())
		}
	}()
	if err := write(file); err != nil {
		return errors.Join(err, file.Close())
	}
	err = errors.Join(file.Sync(), file.Close())
	if err != nil {
		return err
	}
	if err := os.Rename(file.Name(), path); err != nil {
		return err
	}
	file = nil
	return SyncDir(filepath.Dir(path))
}
