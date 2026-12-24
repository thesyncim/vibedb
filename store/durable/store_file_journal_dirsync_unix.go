//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package durable

import (
	"errors"
	"github.com/thesyncim/vibedb/internal/pageio"
	"os"
	"path/filepath"
)

// syncDir makes directory metadata changes (file creation, rename, unlink,
// subdirectory creation) durable on Unix filesystems.
func syncDir(dir string) error {
	directory, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := pageio.DataSync(directory)
	closeErr := directory.Close()
	return errors.Join(syncErr, closeErr)
}

// syncRecoveryJournalParent makes the freshly created sibling's namespace
// entry durable before the store publishes a root that requires it.
func syncRecoveryJournalParent(path string) error {
	return syncDir(filepath.Dir(path))
}
