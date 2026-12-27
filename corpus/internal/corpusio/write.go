package corpusio

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// WriteAll writes the entire image, failing if the file stops making progress.
func WriteAll(f *os.File, data []byte) error {
	for len(data) > 0 {
		n, err := f.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

// SyncDir flushes a parent directory on systems supporting directory sync.
func SyncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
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

// LinkImmutable writes and syncs a private file, then publishes it without
// replacing an existing path. On success the caller must sync the directory
// and distinguish any failure there from a failure before publication.
func LinkImmutable(path, prefix, label, kind string, raw []byte) error {
	tmpPath, tmp, err := createExclusiveTemp(filepath.Dir(path), prefix, label)
	if err != nil {
		return err
	}
	tmpClosed := false
	defer func() {
		if !tmpClosed {
			_ = tmp.Close()
		}
		_ = os.Remove(tmpPath)
	}()

	if err := WriteAll(tmp, raw); err != nil {
		return fmt.Errorf("%s: write temp file %q: %w", label, tmpPath, err)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("%s: fsync temp file %q: %w", label, tmpPath, err)
	}
	tmpClosed = true
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("%s: close temp file %q: %w", label, tmpPath, err)
	}

	if err := os.Link(tmpPath, path); err != nil {
		return fmt.Errorf("%s: publish immutable %s %q: %w", label, kind, path, err)
	}
	return nil
}

func createExclusiveTemp(dir, prefix, label string) (string, *os.File, error) {
	const maxAttempts = 16
	for range maxAttempts {
		var rnd [8]byte
		if _, err := rand.Read(rnd[:]); err != nil {
			return "", nil, fmt.Errorf("%s: generate temp suffix: %w", label, err)
		}
		name := prefix + hex.EncodeToString(rnd[:])
		tmpPath := filepath.Join(dir, name)
		f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err == nil {
			return tmpPath, f, nil
		}
		if errors.Is(err, os.ErrExist) {
			continue
		}
		return "", nil, fmt.Errorf("%s: create temp file %q: %w", label, tmpPath, err)
	}
	return "", nil, fmt.Errorf("%s: create temp file in %q: exhausted unique names", label, dir)
}

// RemoveOrphanTemps removes only regular files in the caller's staging
// namespace. The writer must be idle. After a successful sweep the caller
// syncs the directory if any entries were removed.
func RemoveOrphanTemps(dir, prefix, label string) (int, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, fmt.Errorf("%s: read dir %q for orphan sweep: %w", label, dir, err)
	}
	removed := 0
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		full := filepath.Join(dir, name)
		info, lerr := os.Lstat(full)
		if lerr != nil {
			if errors.Is(lerr, os.ErrNotExist) {
				continue
			}
			return removed, fmt.Errorf("%s: lstat temp file %q: %w", label, full, lerr)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			continue
		}
		if err := os.Remove(full); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return removed, fmt.Errorf("%s: remove orphaned temp %q: %w", label, full, err)
		}
		removed++
	}
	return removed, nil
}
