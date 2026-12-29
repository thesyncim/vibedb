//go:build !norepl

package main

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/dbimage"
)

const devClusterLockName = dbimage.LockName

// Keep the same lock inode across restarts. Removing it would allow a new
// supervisor to acquire a different inode while an old owner still holds it.
// The caller retains ownership through DDL shutdown and every child join.
func lockDevCluster(path string) (func(), error) {
	unlock, err := lockClusterRoot(path)
	if err != nil {
		return nil, err
	}
	if err = dbimage.RequireActive(path); err != nil {
		unlock()
		return nil, err
	}
	return unlock, nil
}

func lockClusterRoot(path string) (func(), error) {
	unlock, err := dbimage.LockRoot(path)
	if err != nil {
		return nil, errors.Join(errDevCluster, err)
	}
	return unlock, nil
}
func superviseRoot(ctx context.Context, root string, wait bool, run func() error) error {
	return dbimage.Supervise(ctx, root, wait, run)
}
