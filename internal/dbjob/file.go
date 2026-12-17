package dbjob

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// FileStore is owned by the catalog writer lease. The digest covers the
// complete directory. A short write never replaces the published file.
type FileStore struct {
	Path    string
	mu      sync.Mutex
	current []byte
}

func (f *FileStore) LoadJobs(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.readLocked()
}
func (f *FileStore) readLocked() ([]byte, error) {
	if f.current != nil {
		return f.current, nil
	}
	file, err := os.Open(f.Path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, MaxBytes+sha256.Size+1))
	if err != nil {
		return nil, err
	}
	if len(raw) <= sha256.Size || len(raw) > MaxBytes+sha256.Size {
		return nil, ErrJobDirectory
	}
	sum := sha256.Sum256(raw[sha256.Size:])
	if !bytes.Equal(raw[:sha256.Size], sum[:]) {
		return nil, ErrJobDirectory
	}
	f.current = raw[sha256.Size:]
	return f.current, nil
}
func (f *FileStore) SwapJobs(ctx context.Context, old, next []byte) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	prior, err := f.readLocked()
	if err != nil || !bytes.Equal(old, prior) {
		return false, err
	}
	dir := filepath.Dir(f.Path)
	file, err := os.CreateTemp(dir, ".schema-jobs-*")
	if err != nil {
		return false, err
	}
	name := file.Name()
	defer os.Remove(name)
	sum := sha256.Sum256(next)
	_, err = file.Write(sum[:])
	if err == nil {
		_, err = file.Write(next)
	}
	if err == nil {
		err = file.Sync()
	}
	if err = errors.Join(err, file.Close()); err != nil {
		return false, err
	}
	if err = os.Rename(name, f.Path); err != nil {
		return false, err
	}
	f.current = next
	parent, err := os.Open(dir)
	if err != nil {
		return false, err
	}
	return true, errors.Join(parent.Sync(), parent.Close())
}
