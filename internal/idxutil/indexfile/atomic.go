// Package indexfile implements the common persistence steps for index files.
// Each index owns its on-disk encoding and validation.
package indexfile

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// Format describes one index's temporary file, buffer and error labels.
type Format struct {
	Name        string
	TempPattern string
	BufferSize  int
	FileLabel   string
	DirLabel    string
}

// Save writes in the destination directory and publishes only a flushed,
// synced and closed file. A directory sync error after rename must be
// reported even though the new file is already visible.
func (f Format) Save(path string, writeTo func(io.Writer) (int64, error)) error {
	if f.FileLabel == "" {
		f.FileLabel = "index file"
	}
	if f.DirLabel == "" {
		f.DirLabel = "directory"
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, f.TempPattern)
	if err != nil {
		return fmt.Errorf("%s: create temp file: %w", f.Name, err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("%s: chmod temp file: %w", f.Name, err)
	}

	bw := bufio.NewWriterSize(tmp, f.BufferSize)
	if _, err := writeTo(bw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := bw.Flush(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("%s: flush %s: %w", f.Name, f.FileLabel, err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("%s: fsync %s: %w", f.Name, f.FileLabel, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("%s: close temp file: %w", f.Name, err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("%s: atomic rename: %w", f.Name, err)
	}
	cleanup = false

	if err := syncDir(dir); err != nil {
		return fmt.Errorf("%s: fsync %s: %w", f.Name, f.DirLabel, err)
	}
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
