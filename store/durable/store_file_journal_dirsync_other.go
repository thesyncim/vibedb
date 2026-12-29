//go:build !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd && !windows

package durable

import (
	"errors"
	"github.com/thesyncim/vibekit/pageio"
	"os"
	"path/filepath"
)

func syncDir(dir string) error {
	directory, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := pageio.DataSync(directory)
	closeErr := directory.Close()
	return errors.Join(syncErr, closeErr)
}

func syncRecoveryJournalParent(path string) error {
	return syncDir(filepath.Dir(path))
}
